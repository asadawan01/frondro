package skeleton

import (
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// L2-M4-I05 (spec §10 T1–T3): one version per Makefile build run reaches every image the stack builds. No case
// runs git (D11): STACK_VERSION short-circuits it and VERSION_GIT names a missing binary.

// makeTarget matches a rule line (`up:`, `drills: up`), not a variable assignment (`X := y`, `X ?= y`).
var makeTarget = regexp.MustCompile(`^([A-Za-z0-9_.-]+):(?:[^=]|$)`)

// makeBuildPathViolations parses Makefile text into target → recipe (continuations joined) and returns findings for:
// a `$(DOCKER) compose …` segment that builds (subcommand `build`, or `up` with `--build`) without `STACK_VERSION="$$ver"`
// in its env prefix; such a segment in a recipe with no `$(RESOLVE_STACK_VERSION)` before it; any `$(DOCKER) build` or
// `$(DOCKER) buildx` segment. It also returns the sorted set of targets holding a build segment.
func makeBuildPathViolations(makefile string) (paths []string, found []string) {
	recipes := map[string]string{}
	var order []string
	target := ""
	for _, line := range strings.Split(strings.ReplaceAll(strings.ReplaceAll(makefile, "\r", ""), "\\\n", " "), "\n") {
		switch {
		case strings.HasPrefix(line, "\t"):
			if target != "" {
				recipes[target] += line + "\n"
			}
		case strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#"):
		default:
			target = ""
			if m := makeTarget.FindStringSubmatch(line); m != nil && !strings.HasPrefix(m[1], ".") {
				target = m[1]
				order = append(order, target)
			}
		}
	}
	builds := map[string]bool{}
	for _, name := range order {
		recipe := recipes[name]
		offset := 0
		for _, seg := range strings.FieldsFunc(recipe, func(r rune) bool { return r == ';' || r == '\n' }) {
			at := strings.Index(recipe[offset:], seg) + offset
			offset = at + len(seg)
			i := strings.Index(seg, "$(DOCKER) ")
			if i < 0 {
				continue
			}
			rest := strings.Fields(seg[i+len("$(DOCKER) "):])
			if len(rest) > 0 && (rest[0] == "build" || rest[0] == "buildx") {
				found = append(found, name+": `$(DOCKER) "+rest[0]+"` bypasses compose, so no version build arg reaches it (D5)")
				builds[name] = true
				continue
			}
			isBuild := slices.Contains(rest, "build") || (slices.Contains(rest, "up") && slices.Contains(rest, "--build"))
			if len(rest) == 0 || rest[0] != "compose" || !isBuild {
				continue
			}
			builds[name] = true
			if !strings.Contains(seg[:i], `STACK_VERSION="$$ver"`) {
				found = append(found, name+`: a compose build without STACK_VERSION="$$ver" in its env prefix (D3)`)
			}
			if r := strings.Index(recipe, "$(RESOLVE_STACK_VERSION)"); r < 0 || r > at {
				found = append(found, name+": a compose build with no $(RESOLVE_STACK_VERSION) before it (D2)")
			}
		}
	}
	return slices.Sorted(maps.Keys(builds)), found
}

// T1 (AC3): the real Makefile's build paths are exactly agent-bundle, agent-upgrade-pack (L2-M4-I06 D3) and up, each
// passing the resolved version; one planted control per violation class.
func TestMakeBuildPathsPassVersion(t *testing.T) {
	makefile := readRepoFile(t, "Makefile")
	compose := `$(DOCKER) compose -f "$(STACK_COMPOSE_FILE)" --env-file "$(STACK_ENV_FILE)"`
	cases := []struct {
		name, plant, want string
	}{
		{"real_makefile", "", ""},
		{"unprefixed_compose_build", "\t@$(RESOLVE_STACK_VERSION); \\\n\t" + compose + " build agent\n", "without STACK_VERSION"},
		{"no_resolve_before_build", "\t@STACK_VERSION=\"$$ver\" " + compose + " up -d --build\n", "no $(RESOLVE_STACK_VERSION) before it"},
		{"direct_docker_build", "\t@$(DOCKER) build -f apps/agent/Dockerfile .\n", "bypasses compose"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			text := makefile
			if c.plant != "" {
				text += "\nplanted:\n" + c.plant
			}
			paths, found := makeBuildPathViolations(text)
			if c.plant == "" {
				if len(found) != 0 || !slices.Equal(paths, []string{"agent-bundle", "agent-upgrade-pack", "up"}) {
					t.Errorf("build paths %q (want [agent-bundle agent-upgrade-pack up]), findings %q", paths, found)
				}
				return
			}
			if len(found) != 1 || !strings.HasPrefix(found[0], "planted: ") || !strings.Contains(found[0], c.want) {
				t.Errorf("want one planted finding holding %q, got %q", c.want, found)
			}
		})
	}
}

// T2 (AC2): make version prints STACK_VERSION when set, dev with a warning when git gives nothing, and refuses a value
// outside D4 with exit 2. Every row names a missing git, so none can reach the real one.
func TestMakeVersion(t *testing.T) {
	requireTool(t, "make")
	cases := []struct {
		name, value, last, holds string
		ok                       bool
	}{
		{"set_value_wins", "v9.9.9-3-gabc1234-dirty", "v9.9.9-3-gabc1234-dirty", "", true},
		{"no_git_is_dev", "", "dev", "git describe gave no version", true},
		{"bad_charset_refused", "bad value", "", "is not a usable image version", false},
		{"over_64_bytes_refused", strings.Repeat("a", 65), "", "longer than 64 bytes", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, code := runCmd(t, repoRoot(t), nil, "make", "--no-print-directory", "version",
				"STACK_VERSION="+c.value, "VERSION_GIT=git-does-not-exist")
			if (code == 0) != c.ok {
				t.Fatalf("exit %d, want success %v\n%s", code, c.ok, out)
			}
			lines := strings.Split(strings.TrimSpace(strings.ReplaceAll(out, "\r", "")), "\n")
			if c.last != "" && lines[len(lines)-1] != c.last {
				t.Errorf("last line %q, want %q\n%s", lines[len(lines)-1], c.last, out)
			}
			if !strings.Contains(out, c.holds) {
				t.Errorf("output lacks %q\n%s", c.holds, out)
			}
		})
	}
}

// stampedImages is the closed table: service → build arg → Dockerfile path.
var stampedImages = []struct{ service, arg, dockerfile string }{
	{"backend", "BACKEND_VERSION", "apps/backend/Dockerfile"},
	{"agent", "AGENT_VERSION", "apps/agent/Dockerfile"},
	{"web", "WEB_VERSION", "apps/web/Dockerfile"},
	{"sre-agent", "SRE_AGENT_VERSION", "apps/sre-agent/Dockerfile"},
}

var ldflagsVersion = regexp.MustCompile(`-X main\.version=([^\s"]+)`)

// imageVersionViolations returns findings for: a rendered service with a build context that is not in stampedImages;
// a stampedImages service whose build.args[arg] != want; a Dockerfile whose final stage (after the last FROM) lacks
// `ARG <arg>=dev` or `LABEL org.opencontainers.image.version="${<arg>}"`, or holds a RUN after that ARG; a Go
// Dockerfile (agent, backend) holding a `-X main.version=` that does not read `${<arg>}`. A non-Go Dockerfile naming
// the arg before its final stage is a finding too (D8: web's arg never reaches next build).
func imageVersionViolations(services map[string]composeService, dockerfiles map[string]string, want string) []string {
	var found []string
	known := map[string]bool{}
	for _, s := range stampedImages {
		known[s.service] = true
	}
	for _, name := range slices.Sorted(maps.Keys(services)) {
		if services[name].Build.Context != "" && !known[name] {
			found = append(found, name+" builds an image outside stampedImages, so nothing stamps it")
		}
	}
	for _, s := range stampedImages {
		svc, ok := services[s.service]
		if !ok {
			found = append(found, s.service+" is not in the render")
			continue
		}
		if v := svc.Build.Args[s.arg]; v == nil || *v != want {
			got := "<absent>"
			if v != nil {
				got = *v
			}
			found = append(found, s.service+" build arg "+s.arg+" renders "+got+", want "+want)
		}
		lines := strings.Split(strings.ReplaceAll(dockerfiles[s.dockerfile], "\r", ""), "\n")
		last := -1
		for i, l := range lines {
			if strings.HasPrefix(l, "FROM ") {
				last = i
			}
		}
		if last < 0 {
			found = append(found, s.dockerfile+" has no FROM")
			continue
		}
		argAt, labelAt := -1, -1
		for i, l := range lines[last:] {
			switch strings.TrimSpace(l) {
			case "ARG " + s.arg + "=dev":
				argAt = i
			case `LABEL org.opencontainers.image.version="${` + s.arg + `}"`:
				labelAt = i
			}
			if argAt >= 0 && i > argAt && strings.HasPrefix(l, "RUN ") {
				found = append(found, s.dockerfile+": a RUN after ARG "+s.arg+" reruns on every new version")
			}
		}
		if argAt < 0 || labelAt < argAt {
			found = append(found, s.dockerfile+"'s final stage lacks ARG "+s.arg+"=dev followed by its org.opencontainers.image.version LABEL")
		}
		earlier := strings.Join(slices.DeleteFunc(slices.Clone(lines[:last]), func(l string) bool {
			return strings.HasPrefix(strings.TrimSpace(l), "#") // the header names the arg in its build command
		}), "\n")
		if !strings.Contains(dockerfiles[s.dockerfile], "FROM golang:") {
			if strings.Contains(earlier, s.arg) {
				found = append(found, s.dockerfile+" names "+s.arg+" before its final stage")
			}
			continue
		}
		refs := ldflagsVersion.FindAllStringSubmatch(earlier, -1)
		if len(refs) == 0 {
			found = append(found, s.dockerfile+" embeds no -X main.version")
		}
		for _, m := range refs {
			if m[1] != "${"+s.arg+"}" {
				found = append(found, s.dockerfile+" embeds -X main.version="+m[1]+", not ${"+s.arg+"}")
			}
		}
	}
	return found
}

// T3 (AC4): the rendered stack stamps every built image from STACK_VERSION (dev by default), and each Dockerfile's
// final stage labels it; two planted controls.
func TestStackImagesCarryVersion(t *testing.T) {
	dockerfiles := map[string]string{}
	for _, s := range stampedImages {
		dockerfiles[s.dockerfile] = readRepoFile(t, s.dockerfile)
	}
	render, _ := composeRender(t)
	t.Run("default_is_dev", func(t *testing.T) {
		if found := imageVersionViolations(render, dockerfiles, "dev"); len(found) != 0 {
			t.Errorf("findings: %q", found)
		}
	})
	t.Run("override_reaches_every_arg", func(t *testing.T) {
		over, _ := composeRender(t, "STACK_VERSION=v9.9.9-test")
		if found := imageVersionViolations(over, dockerfiles, "v9.9.9-test"); len(found) != 0 {
			t.Errorf("findings: %q", found)
		}
	})
	t.Run("label_in_build_stage_is_a_finding", func(t *testing.T) {
		moved := maps.Clone(dockerfiles)
		text := moved["apps/agent/Dockerfile"]
		stamp := "ARG AGENT_VERSION=dev\nLABEL org.opencontainers.image.version=\"${AGENT_VERSION}\"\n"
		if !strings.Contains(text, stamp) {
			t.Fatalf("apps/agent/Dockerfile no longer holds %q", stamp)
		}
		text = strings.Replace(text, stamp, "", 1)
		i := strings.LastIndex(text, "\nFROM ")
		moved["apps/agent/Dockerfile"] = text[:i+1] + stamp + text[i+1:]
		found := imageVersionViolations(render, moved, "dev")
		if len(found) != 1 || !strings.Contains(found[0], "apps/agent/Dockerfile's final stage lacks") {
			t.Errorf("want one final-stage finding for the agent, got %q", found)
		}
	})
	t.Run("unstamped_new_image_is_a_finding", func(t *testing.T) {
		extra := maps.Clone(render)
		var svc composeService
		svc.Build.Context = "apps/extra"
		extra["extra"] = svc
		found := imageVersionViolations(extra, dockerfiles, "dev")
		if len(found) != 1 || !strings.HasPrefix(found[0], "extra builds an image outside stampedImages") {
			t.Errorf("want one finding for the extra service, got %q", found)
		}
	})
}
