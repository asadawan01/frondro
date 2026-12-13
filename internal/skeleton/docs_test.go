package skeleton

import (
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// MVP-M5-X09's cross-artifact doc checks (spec §10 T4-T6). Each compares a doc against another
// artifact (the protos, the Makefile, the file tree), so it fails only when one side moves. The
// subject table's own drift guard lives in packages/subjects/doc_test.go. T3 and L1-M7-X14's two
// checks read the private planning corpus, so they moved to release/corpus (L2-M4-X07 D5).

// T4 (AC3): docs/protocol.md names every top-level message and enum of every proto (globbed since
// L1-M8-I11 added archive.proto, spec D1).
func TestProtocolDocNamesEveryProtoType(t *testing.T) {
	doc := readRepoFile(t, filepath.Join("docs", "protocol.md"))
	topLevel := regexp.MustCompile(`(?m)^(?:message|enum)\s+(\w+)\s*\{`)
	protos, err := filepath.Glob(filepath.Join(repoRoot(t), "proto", "observability", "messaging", "v1", "*.proto"))
	if err != nil || len(protos) < 3 {
		t.Fatalf("globbed %d protos (err %v), want at least control, telemetry and archive — this parser has gone vacuous", len(protos), err)
	}
	for _, p := range protos {
		proto := filepath.Base(p)
		names := topLevel.FindAllStringSubmatch(readRepoFile(t, filepath.Join("proto", "observability", "messaging", "v1", proto)), -1)
		if len(names) == 0 {
			t.Fatalf("found no top-level message or enum in %s — this parser has gone vacuous", proto)
		}
		for _, n := range names {
			if !strings.Contains(doc, "`"+n[1]+"`") {
				t.Errorf("docs/protocol.md does not name %s's %s", proto, n[1])
			}
		}
	}
}

// T5 (AC5): every `make <target>` the README shows as a command, in a fenced block or an inline
// code span, is declared in the Makefile. Prose ("to make the …") is not scanned.
func TestReadmeMakeTargetsExist(t *testing.T) {
	phony := regexp.MustCompile(`(?m)^\.PHONY:[ \t]*(.+)$`).FindStringSubmatch(readRepoFile(t, "Makefile"))
	if phony == nil {
		t.Fatal("the Makefile has no .PHONY line — fix this parser, do not delete the check")
	}
	declared := map[string]bool{}
	for _, target := range strings.Fields(phony[1]) {
		declared[target] = true
	}

	readme := readRepoFile(t, "README.md")
	fence := regexp.MustCompile("(?s)```[^\n]*\n(.*?)```")
	code := fence.FindAllString(readme, -1)
	code = append(code, regexp.MustCompile("`[^`\n]+`").FindAllString(fence.ReplaceAllString(readme, ""), -1)...)
	found := 0
	for _, c := range code {
		for _, m := range regexp.MustCompile(`\bmake\s+([a-z][a-z-]*)`).FindAllStringSubmatch(c, -1) {
			found++
			if !declared[m[1]] {
				t.Errorf("README.md runs `make %s`, but the Makefile declares no such target (.PHONY: %s)", m[1], phony[1])
			}
		}
	}
	if found == 0 {
		t.Fatal("found no `make <target>` in README.md's code — this parser has gone vacuous")
	}
}

// publicDocs is every public Markdown doc (L2-M4-X09 §6.1; the community files and the PR template since
// L2-M4-X10 D10). T6 and the jargon guard read it.
var publicDocs = []string{"README.md", "docs/overview.md", "docs/operator-runbook.md", "docs/protocol.md",
	"docs/nats-subjects.md", "docs/security.md", "docs/mcp.md", "docs/sre-agent.md",
	"CONTRIBUTING.md", "SECURITY.md", "CODE_OF_CONDUCT.md", ".github/pull_request_template.md"}

// privateLinkTarget matches a repo-relative link target under a private root (a subset of the export's private-path
// guard that leaves out the root planning-file names; L2-M4-X07 D6). A private directory itself matches too: a link
// such as ](docs/issues) cleans to "docs/issues", with no trailing slash.
var privateLinkTarget = regexp.MustCompile(`^(release|tasks|specs)(/|$)|^docs/(mvp|l[0-9]|issues)(/|$)|^docs/(ARCHITECTURE|POST_MVP_LAYERS|centrifugo-proxy-findings)\.md$`)

// T6 (L2-M4-X09 AC6): every relative Markdown link and <img src> in the public docs resolves on disk, and none
// points into a private path, in the private tree and in an exported one alike.
func TestDocsRelativeLinksResolve(t *testing.T) {
	root := repoRoot(t)
	targets := []*regexp.Regexp{regexp.MustCompile(`\]\(([^)\s]+)\)`), regexp.MustCompile(`<img\b[^>]*\bsrc="([^"]+)"`)}
	checked := 0
	for _, rel := range publicDocs {
		t.Run(rel, func(t *testing.T) {
			doc := readRepoFile(t, filepath.FromSlash(rel))
			for _, re := range targets {
				for _, m := range re.FindAllStringSubmatch(doc, -1) {
					target := m[1]
					if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") ||
						strings.HasPrefix(target, "mailto:") || strings.HasPrefix(target, "#") {
						continue
					}
					target, _, _ = strings.Cut(target, "#")
					repoRel := path.Clean(path.Join(path.Dir(rel), target))
					checked++
					if privateLinkTarget.MatchString(repoRel) {
						t.Errorf("%s links to a private path %s", rel, m[1])
						continue
					}
					if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(repoRel))); err != nil {
						t.Errorf("%s links to %s, which does not resolve: %v", rel, m[1], err)
					}
				}
			}
		})
	}
	if checked == 0 {
		t.Fatal("found no relative link in any doc — this parser has gone vacuous")
	}
	t.Run("private_link_target_table", func(t *testing.T) {
		for _, c := range []struct {
			repoRel string
			want    bool
		}{
			{"tasks/BACKLOG.md", true},
			{"docs/issues", true},
			{"docs/l2/measurements.md", true},
			{"docs/ARCHITECTURE.md", true},
			{"release/x.sh", true},
			{"docs/overview.md", false},
			{"docs/operator-runbook.md", false},
			{"apps/web/app/icon.svg", false},
		} {
			if got := privateLinkTarget.MatchString(c.repoRel); got != c.want {
				t.Errorf("privateLinkTarget(%q) = %v, want %v", c.repoRel, got, c.want)
			}
		}
	})
}

// phaseJargon is what a stranger cannot follow: planning IDs, phase labels and private paths (L2-M4-X09 D6). Narrow a
// pattern only for a real public identifier, with the reason beside it; otherwise reword the doc.
var phaseJargon = []struct{ name, re, sample string }{
	{"open-decision flag", `🔶`, "ruled in 🔶15"},
	{"task ID", `\b(?:MVP|L[0-9])-M[0-9]+-[A-Z][0-9]{2}\b`, "built by L2-M4-X09"},
	{"decision ID", `\bD-[0-9]{2,3}\b`, "see D-357"},
	{"spec-local ID", `(?:^|[\s(\[])(?:D|R|H|OQ)[0-9]{1,2}\b`, "as ruled (D14)"},
	{"phase label", `\bMVP\b|\bLayer [1-3]\b|(?:^|[\s(\[])L[1-3]\b`, "since Layer 1"},
	{"milestone label", `(?:^|[\s(\[])M[1-9][0-9]?\b`, "a host that runs M6"},
	{"owner ruling", `(?i)\bowner(?:'s|’s)?\s+(?:rul|decision|question)`, "the owner ruled it"},
	{"planning vocabulary", `(?i:\bworkstream\b|\bfold-back\b)|\bspec_[A-Z]`, "owed as a fold-back"}, // spec_ stays case-sensitive: spec_version must not hit
	{"private doc", `\b(?:MVP|L[0-9])_(?:SCOPE|DESIGN|TASK_TRACKER|MILESTONE)|\bARCHITECTURE\.md\b|\bPOST_MVP_LAYERS\b|\bcentrifugo-proxy-findings\b|\bPUBLIC_RELEASE_PLAN\b|\bmeasurements\.md\b`, "read ARCHITECTURE.md"},
	{"private path", `\bdocs/(?:mvp|l[0-9]|issues)/|(?:^|[^\w./-])(?:tasks|specs|release)/`, "filed under docs/issues/x.md"},
}

// L2-M4-X09 AC7: the public docs and .env.example carry no phase jargon, so a stranger can follow every line.
func TestPublicDocsCarryNoPhaseJargon(t *testing.T) {
	res := make([]*regexp.Regexp, len(phaseJargon))
	for i, p := range phaseJargon {
		res[i] = regexp.MustCompile(p.re)
	}
	for _, rel := range append(append([]string{}, publicDocs...), ".env.example") {
		for n, line := range strings.Split(readRepoFile(t, filepath.FromSlash(rel)), "\n") {
			for i, re := range res {
				if m := re.FindString(line); m != "" {
					t.Errorf("%s:%d carries %s: %q", rel, n+1, phaseJargon[i].name, m)
				}
			}
		}
	}
	// The guard's one negative control: every pattern fires on its sample, and none on a public identifier.
	t.Run("patterns_fire", func(t *testing.T) {
		clean := []string{"docker-observability-sre-agent-1", "the `sre-agent` user", "HTTP/2", "release notes",
			"a pre-release/ folder", "METRICS_RESOLUTION=0", "runbook §10.8", "TLS 1.3", "MCP"}
		for i, p := range phaseJargon {
			if !res[i].MatchString(p.sample) {
				t.Errorf("%s does not fire on its sample %q", p.name, p.sample)
			}
			for _, c := range clean {
				if res[i].MatchString(c) {
					t.Errorf("%s fires on the clean sample %q", p.name, c)
				}
			}
		}
	})
}

// L2-M4-X09 AC8: the README and the SRE guide carry the ChatGPT plan notice exactly as the app shows it.
func TestPublicDocsCarryPlanNotice(t *testing.T) {
	m := regexp.MustCompile(`(?m)^export const PLAN_NOTICE = "([^"]+)";`).FindStringSubmatch(
		readRepoFile(t, filepath.Join("apps", "web", "src", "features", "sre", "present.ts")))
	if m == nil {
		t.Fatal("found no PLAN_NOTICE in present.ts — fix this parser, do not delete the check")
	}
	for _, rel := range []string{"README.md", "docs/sre-agent.md"} {
		if !strings.Contains(readRepoFile(t, filepath.FromSlash(rel)), m[1]) {
			t.Errorf("%s does not carry the plan notice %q", rel, m[1])
		}
	}
}
