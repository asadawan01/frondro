package skeleton

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// L2-M4-X10 (spec §10 T1–T4): the public CI workflow, Dependabot and the changelog config. The YAML is read as lines
// (D28: no YAML library); every parser fails as vacuous when it matches nothing.

func repoLines(t *testing.T, rel string) []string {
	t.Helper()
	lines := strings.Split(readRepoFile(t, filepath.FromSlash(rel)), "\n")
	for i, l := range lines {
		lines[i] = strings.TrimRight(l, "\r")
	}
	return lines
}

// T1 (AC3): the token stays read-only, actions stay pinned, no fork-privileged trigger, no masked failure, and the
// three jobs run the make targets and the secret scan.
func TestCIWorkflowContract(t *testing.T) {
	lines := repoLines(t, ".github/workflows/ci.yml")
	text := strings.Join(lines, "\n")
	t.Run("read_only_token", func(t *testing.T) {
		var block []string
		seen := 0
		for i, l := range lines {
			if !regexp.MustCompile(`^\s*permissions:`).MatchString(l) {
				continue
			}
			seen++
			if l != "permissions:" {
				t.Errorf("ci.yml:%d %q: the only permissions key must be top-level, with its entries below it", i+1, l)
			}
			for _, b := range lines[i+1:] {
				if b != "" && !strings.HasPrefix(b, " ") {
					break
				}
				if strings.TrimSpace(b) != "" {
					block = append(block, strings.TrimSpace(b))
				}
			}
		}
		if seen != 1 || len(block) != 1 || block[0] != "contents: read" {
			t.Errorf("want exactly one permissions block holding only `contents: read`; got %d blocks, entries %q", seen, block)
		}
		for i, l := range lines {
			if regexp.MustCompile(`^\s*[\w-]+:\s*write\s*$`).MatchString(l) || strings.Contains(l, "write-all") {
				t.Errorf("ci.yml:%d grants write scope: %q", i+1, l)
			}
		}
	})
	t.Run("actions_pinned", func(t *testing.T) {
		pinned := regexp.MustCompile(`^\s*(?:-\s*)?uses:\s*[\w.-]+/[\w.-]+@[0-9a-f]{40} # v\d+\.\d+\.\d+\s*$`)
		n := 0
		for i, l := range lines {
			if !regexp.MustCompile(`^\s*(?:-\s*)?uses:`).MatchString(l) {
				continue
			}
			n++
			if !pinned.MatchString(l) {
				t.Errorf("ci.yml:%d is not pinned to a commit SHA with a `# vX.Y.Z` comment: %q", i+1, l)
			}
		}
		if n == 0 {
			t.Fatal("found no `uses:` line in ci.yml — this parser has gone vacuous")
		}
	})
	t.Run("safe_triggers", func(t *testing.T) {
		for _, bad := range []string{"pull_request_target", "workflow_run"} {
			if strings.Contains(text, bad) {
				t.Errorf("ci.yml uses the fork-privileged trigger %s", bad)
			}
		}
	})
	t.Run("runs_the_gates", func(t *testing.T) {
		for _, want := range []string{"make build", "make lint LINT_REQUIRE_GOLANGCI=1 LINT_REQUIRE_BUF=1", "make test",
			"make web-deps", "make python-deps", "make gates", "sha256sum -c", "gitleaks git", "--redact"} {
			if !strings.Contains(text, want) {
				t.Errorf("ci.yml no longer runs %q", want)
			}
		}
		for _, bad := range []string{"gates-private", "continue-on-error", "|| true", "secrets."} {
			if strings.Contains(text, bad) {
				t.Errorf("ci.yml carries %q, which masks a failure or reaches past the public tree", bad)
			}
		}
		private := regexp.MustCompile(`(?:^|[^\w./-])release/`)
		for i, l := range lines {
			if private.MatchString(l) {
				t.Errorf("ci.yml:%d names a private path: %q", i+1, l)
			}
		}
	})
	// L2-M4-I05 T5 (AC5, D10): the go job checks out every tag and proves the version rule before make build.
	t.Run("version_from_tags", func(t *testing.T) {
		start, end := -1, len(lines)
		for i, l := range lines {
			if start < 0 && l == "  go:" {
				start = i
			} else if start >= 0 && i > start && regexp.MustCompile(`^  \S`).MatchString(l) {
				end = i
				break
			}
		}
		if start < 0 {
			t.Fatal("ci.yml has no `go:` job — this parser has gone vacuous")
		}
		job := lines[start:end]
		checkout, fetchAll, version, build := -1, false, -1, -1
		for i, l := range job {
			s := strings.TrimSpace(l)
			switch {
			case strings.Contains(s, "uses: actions/checkout@"):
				checkout = i
			case checkout >= 0 && !fetchAll && regexp.MustCompile(`^fetch-depth:\s*0(\s|$)`).MatchString(s):
				fetchAll = i > checkout && !slices.ContainsFunc(job[checkout+1:i], func(b string) bool {
					return strings.HasPrefix(strings.TrimSpace(b), "- ")
				})
			case strings.Contains(s, "make --no-print-directory version") && version < 0:
				version = i
			case s == "- run: make build":
				build = i
			}
		}
		if !fetchAll {
			t.Error("the go job's checkout lacks `fetch-depth: 0`: a shallow clone has no tags to describe")
		}
		if version < 0 || build < 0 || version > build {
			t.Errorf("the go job must run `make --no-print-directory version` before `make build` (version step at %d, build at %d)", version, build)
		}
		if !strings.Contains(strings.Join(job, "\n"), `case "$v" in v*) ;;`) {
			t.Error("the go job's version step no longer fails unless the version starts with v")
		}
	})
}

// T2 (AC3): each toolchain version in the workflow's env block equals the pin the repository builds and lints with,
// so a bump on one side alone fails here instead of letting CI test a different toolchain.
func TestCIToolchainMatchesRepoPins(t *testing.T) {
	ci := readRepoFile(t, filepath.FromSlash(".github/workflows/ci.yml"))
	for _, c := range []struct {
		key   string
		files []string
		re    string
	}{
		{"GO_VERSION", []string{"apps/agent/Dockerfile", "apps/backend/Dockerfile"}, `(?m)^FROM golang:(\S+)-alpine`},
		{"NODE_VERSION", []string{"apps/web/Dockerfile"}, `(?m)^FROM node:([0-9.]+)-`},
		{"PNPM_VERSION", []string{"apps/web/Dockerfile"}, `pnpm@([0-9.]+)`},
		{"UV_VERSION", []string{"apps/sre-agent/pyproject.toml"}, `required-version = "==([0-9.]+)"`},
		{"GOLANGCI_LINT_VERSION", []string{"Makefile"}, `golangci-lint@(v[0-9.]+)`},
		{"BUF_VERSION", []string{"Makefile"}, `buf@(v[0-9.]+)`},
	} {
		t.Run(c.key, func(t *testing.T) {
			m := regexp.MustCompile(`(?m)^\s+` + c.key + `:\s*"([^"]+)"\s*$`).FindStringSubmatch(ci)
			if m == nil {
				t.Fatalf("ci.yml's env block has no %s — this parser has gone vacuous", c.key)
			}
			for _, f := range c.files {
				pin := regexp.MustCompile(c.re).FindStringSubmatch(readRepoFile(t, filepath.FromSlash(f)))
				if pin == nil {
					t.Fatalf("%s has no match for %s — this parser has gone vacuous", f, c.re)
				}
				if pin[1] != m[1] {
					t.Errorf("ci.yml %s = %q, but %s pins %q", c.key, m[1], f, pin[1])
				}
			}
		})
	}
}

// T3 (AC4): every Dependabot directory holds its ecosystem's manifest, and every image file on disk is watched.
func TestDependabotCoversTheRepository(t *testing.T) {
	type entry struct {
		eco  string
		dirs []string
	}
	var entries []entry
	inDirs := false
	ecoRe := regexp.MustCompile(`^\s*-\s*package-ecosystem:\s*(\S+)\s*$`)
	dirRe := regexp.MustCompile(`^\s+directory:\s*"([^"]+)"\s*$`)
	listRe := regexp.MustCompile(`^\s+-\s*"([^"]+)"\s*$`)
	for _, l := range repoLines(t, ".github/dependabot.yml") {
		switch m := ecoRe.FindStringSubmatch(l); {
		case m != nil:
			entries = append(entries, entry{eco: m[1]})
			inDirs = false
		case len(entries) == 0:
		case dirRe.MatchString(l):
			e := &entries[len(entries)-1]
			e.dirs = append(e.dirs, dirRe.FindStringSubmatch(l)[1])
		case regexp.MustCompile(`^\s+directories:\s*$`).MatchString(l):
			inDirs = true
		case inDirs && listRe.MatchString(l):
			e := &entries[len(entries)-1]
			e.dirs = append(e.dirs, listRe.FindStringSubmatch(l)[1])
		default:
			inDirs = false
		}
	}
	if len(entries) == 0 {
		t.Fatal("found no package-ecosystem in dependabot.yml — this parser has gone vacuous")
	}
	root := repoRoot(t)
	t.Run("listed_dirs_hold_manifests", func(t *testing.T) {
		manifests := map[string][]string{"gomod": {"go.mod"}, "npm": {"package.json", "pnpm-lock.yaml"},
			"uv": {"pyproject.toml", "uv.lock"}, "docker": {"Dockerfile"}, "docker-compose": {"docker-compose.yml"},
			"github-actions": {".github/workflows/ci.yml"}}
		for _, e := range entries {
			want, ok := manifests[e.eco]
			if !ok {
				t.Errorf("dependabot.yml names ecosystem %q, which this test does not know", e.eco)
				continue
			}
			if len(e.dirs) == 0 {
				t.Errorf("dependabot.yml's %s entry lists no directory", e.eco)
			}
			for _, d := range e.dirs {
				if e.eco == "github-actions" && d != "/" {
					t.Errorf("github-actions reads workflows from /, not %s", d)
				}
				for _, f := range want {
					if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(d, "/")), filepath.FromSlash(f))); err != nil {
						t.Errorf("dependabot.yml's %s directory %s holds no %s", e.eco, d, f)
					}
				}
			}
		}
	})
	t.Run("every_image_file_is_watched", func(t *testing.T) {
		for _, c := range []struct{ eco, glob string }{{"docker", "apps/*/Dockerfile"}, {"docker-compose", "deploy/*/docker-compose.yml"}} {
			watched := map[string]bool{}
			for _, e := range entries {
				if e.eco == c.eco {
					for _, d := range e.dirs {
						watched[d] = true
					}
				}
			}
			files, err := filepath.Glob(filepath.Join(root, filepath.FromSlash(c.glob)))
			if err != nil || len(files) == 0 {
				t.Fatalf("globbed no %s (err %v) — this parser has gone vacuous", c.glob, err)
			}
			for _, f := range files {
				rel, _ := filepath.Rel(root, filepath.Dir(f))
				if dir := "/" + filepath.ToSlash(rel); !watched[dir] {
					t.Errorf("%s is not under any %s directory in dependabot.yml", filepath.ToSlash(rel)+"/"+filepath.Base(f), c.eco)
				}
			}
		}
	})
}

// T4 (AC5): cliff.toml turns a public history into release notes: the initial commit's subject (not its body) under
// v0.1.0, Conventional commits grouped with their scopes, no trailers. The fixture is its own throwaway repository.
func TestChangelogConfigRenders(t *testing.T) {
	requireTool(t, "git")
	requireTool(t, "git-cliff")
	var env []string
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); !strings.HasPrefix(strings.ToUpper(k), "GIT_") {
			env = append(env, kv)
		}
	}
	tmp := t.TempDir()
	cfg := filepath.Join(tmp, "gitconfig")
	if err := os.WriteFile(cfg, []byte("[user]\n\tname = Dev\n\temail = dev@example.invalid\n[init]\n\tdefaultBranch = main\n"+
		"[commit]\n\tgpgsign = false\n[tag]\n\tgpgSign = false\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env = append(env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+filepath.ToSlash(cfg))
	repo := filepath.Join(tmp, "repo")
	run := func(name string, args ...string) string {
		t.Helper()
		cmd := exec.Command(name, args...) //nolint:gosec // fixed binaries; args are literals or temp paths
		cmd.Dir, cmd.Env = repo, env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("`%s %s`: %v\n%s", name, strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	if err := os.MkdirAll(repo, 0o750); err != nil {
		t.Fatal(err)
	}
	run("git", "init", "-q")
	// The text of the first public commit, written inline because its source file is not exported.
	initial := "Initial public release (v0.1.0)\n\nfrondro shows live logs. Earlier development happened in a private\nrepository; history starts here.\n"
	msg := filepath.Join(tmp, "initial.txt")
	if err := os.WriteFile(msg, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}
	run("git", "commit", "-q", "--allow-empty", "-F", msg)
	run("git", "tag", "v0.1.0")
	run("git", "commit", "-q", "--allow-empty", "-m", "feat(web): add a thing", "-m", "- a body bullet",
		"-m", "Co-Authored-By: Claude <noreply@anthropic.com>")
	run("git", "commit", "-q", "--allow-empty", "-m", "fix: repair a thing")
	run("git", "commit", "-q", "--allow-empty", "-m", "build(deps): bump x from 1 to 2")

	out := run("git-cliff", "--config", filepath.Join(repoRoot(t), "cliff.toml"), "--repository", repo)
	unreleased, released, ok := strings.Cut(out, "## [0.1.0]")
	if !ok || !strings.Contains(unreleased, "## [unreleased]") {
		t.Fatalf("want an unreleased section above a 0.1.0 section; got:\n%s", out)
	}
	for _, want := range []string{"### Features", "*(web)* Add a thing", "### Bug fixes", "Repair a thing",
		"### Dependencies", "Bump x from 1 to 2"} {
		if !strings.Contains(unreleased, want) {
			t.Errorf("the unreleased section lacks %q:\n%s", want, out)
		}
	}
	if !strings.Contains(released, "Initial public release (v0.1.0)") {
		t.Errorf("the 0.1.0 section lacks the initial release subject:\n%s", out)
	}
	for _, bad := range []string{"history starts here", "Co-Authored-By", "a body bullet"} {
		if strings.Contains(out, bad) {
			t.Errorf("the changelog leaks commit body text %q:\n%s", bad, out)
		}
	}
}
