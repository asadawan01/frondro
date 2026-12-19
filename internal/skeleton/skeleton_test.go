// Package skeleton holds the executable checks for the repository skeleton that
// MVP-M1-I01 lands: the Makefile's exit-code contract, the empty-package-set guard and the
// lint degradation guards (its .env.example x MVP_SCOPE.md §5.1 cross-artifact diff moved to
// release/corpus, L2-M4-X07 D5). It is a test-only package by design (spec D12) — it gives the module one real Go
// package so gofmt/go vet/golangci-lint are green rather than vacuous, without creating a
// source file a later task owns. MVP-M1-P01's protobuf gates live in proto_toolchain_test.go;
// MVP-M1-P02's no-proto-service guard and ErrorCode contract live in control_proto_test.go;
// MVP-M1-P03's telemetry contracts and transport-split guard live in telemetry_proto_test.go.
// MVP-M1-P04's no-subject-literals negative control is TestSubjectLiteralsGateFires, below.
// MVP-M1-I02's compose boundaries, NATS allow-list cross-check and compose-config control
// live in compose_stack_test.go; its live agent-identity cases (build tag `integration`)
// live in nats_permissions_integration_test.go. MVP-M1-I03's provisioner confinement (S5) and
// stream-definition subject cross-check (X1) extend compose_stack_test.go. MVP-M1-X01's
// no-log-content-in-logs negative control is TestLogHygieneGateFires, in log_hygiene_test.go.
// MVP-M1-A01's agent-no-listener guard and its control live in agent_surface_test.go.
// MVP-M1-A02's docker-sdk-only negative control is TestDockerSDKOnlyGateFires, in
// docker_sdk_only_test.go. MVP-M1-X03's env-documented negative control is
// TestEnvDocumentedGateFires, in env_documented_test.go; its `make gates` aggregate is proven by
// TestMakeTargetsExitZero/gates and TestGatesFailClosed, below. MVP-M2-W01 appends the three
// frontend gates (pnpm typecheck/lint/test) to that aggregate; its one negative control is the
// missing_pnpm_stops_before_the_success_line row of TestGatesFailClosed. L1-M1-X02's
// no-committed-credentials negative control is TestCommittedCredentialsGateFires, in
// committed_credentials_test.go; the gate runs first and fails closed
// (TestGatesFailClosed/not_a_work_tree_stops_at_the_first_step). L1-M1-P02's
// agent-grants-host-scoped negative control is TestAgentGrantsGateFires, in
// agent_grants_test.go (its transitional conf ⇔ permissions.json test went with the conf's
// users block in L1-M1-X04). L2-M3-I02 adds the three Python gates to the aggregate, before the
// frontend gates, with one negative control, the missing_uv_stops_before_the_frontend_gates row of
// TestGatesFailClosed; the sre-agent compose contract and its control TestSreAgentServiceViolationsFires,
// in compose_stack_test.go; and env-documented's rule P (Python reads), in TestEnvDocumentedGateFires.
// L2-M3-S01 adds sre-config-valid after python-test; its control is the pytest case
// test_validate_reports_every_error.
package skeleton

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Targets invoking `go test` are never shelled out to from here: `make test` runs these
// tests, so that would recurse without bound. `fmt`, `proto` and `pki` are excluded because
// they write files. `proto-check` hard-fails without buf by design (MVP-M1-P01 D6); its exit-0
// row is TestProtoCheckDetectsDrift. T2 reaches `test`/`test-integration` through the
// GO_LIST seam, which returns before `go test` is ever spawned. `up`/`down`/`logs` start,
// stop or tail the compose stack and may pull images, so no test runs them (MVP-M1-I02 D8).
// `gates` runs `go test` only on two anchored guard names that never shell out to `make`, so
// the recursion rule holds; a full `gates` needs git, docker, buf, golangci-lint, uv, pnpm and node,
// and its row skips without any of them (MVP-M1-X03 D1, D8; L1-M1-X02 D7; L2-M3-I02; node: L2-M3-P02 D22).
// It no longer needs a system python: task-corpus-consistent moved to make gates-private (L2-M4-X07 D3).
var exitZeroTargets = []string{
	"build", "lint", "gates",
}

// L2_DESIGN.md §5 is the layout authority, a superset of the L1 tree (L1-M1-X02 D11; re-pointed by
// L2-M3-I02, fold-back D10). The check is one-directional (D4): every directory below must exist;
// extra entries on disk are not a violation. The private and export-excluded directories are checked by
// release/corpus TestDesignTreePrivateDirsExist (L2-M4-X07 D5), so this list holds only what an exported tree carries.
var designTreeDirs = []string{
	"apps/agent/cmd/agent",
	"apps/agent/internal/docker",
	"apps/agent/internal/natsclient",
	"apps/agent/internal/stream",
	"apps/agent/internal/config",
	"apps/agent/internal/observability",
	"apps/backend/cmd/server",
	"apps/backend/internal/admission",
	"apps/backend/internal/api",
	"apps/backend/internal/auth",
	"apps/backend/internal/authz",
	"apps/backend/internal/hosts",
	"apps/backend/internal/containers",
	"apps/backend/internal/agents",
	"apps/backend/internal/demand",
	"apps/backend/internal/natsclient",
	"apps/backend/internal/jetstream",
	"apps/backend/internal/centrifugo",
	"apps/backend/internal/persistence",
	"apps/backend/internal/config",
	"apps/backend/internal/observability",
	"apps/backend/internal/mcp",
	"apps/web/app",
	"apps/web/src/lib/centrifuge",
	"apps/web/src/features/logs",
	"apps/web/src/features/stats",
	"apps/web/src/features/containers",
	"apps/web/src/types",
	"proto/observability/messaging/v1",
	"packages/generated-proto",
	"packages/subjects",
	"deploy/docker-compose",
	"deploy/nats/streams",
	"deploy/centrifugo",
	"scripts",
	"scripts/hostctl",
	"scripts/check-nats-tls",
	"deploy/agent",
	"apps/sre-agent/src/sre_agent", // L2-M3-I02
	"apps/sre-agent/tests",
	"apps/sre-agent/config",      // L2-M3-S01
	"proto/observability/sre/v1", // L2-M3-P02
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for dir := wd; ; {
		if _, statErr := os.Stat(filepath.Join(dir, "go.mod")); statErr == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod found at or above %s", wd)
		}
		dir = parent
	}
}

func readRepoFile(t *testing.T, rel string) string {
	t.Helper()
	path := filepath.Join(repoRoot(t), rel)
	b, err := os.ReadFile(path) //nolint:gosec // rel is a test-table literal resolved under the repo root
	if err != nil {
		t.Fatalf("reading %s: %v", rel, err)
	}
	return string(b)
}

// requireTool skips the calling test when name is not on PATH, so the suite stays portable.
func requireTool(t *testing.T, name string) {
	t.Helper()
	if _, err := exec.LookPath(name); err != nil {
		t.Skipf("%s is not on PATH — skipping", name)
	}
}

// runCmd runs name with args in dir, with env appended to the inherited environment, and
// returns the combined output and exit code. It skips when the binary is absent.
func runCmd(t *testing.T, dir string, env []string, name string, args ...string) (string, int) {
	t.Helper()
	requireTool(t, name)
	cmd := exec.Command(name, args...) //nolint:gosec // fixed binaries; args are test-table literals or temp paths
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("running `%s %s`: %v", name, strings.Join(args, " "), err)
	}
	return string(out), exitErr.ExitCode()
}

// runMake invokes a Makefile target from the repository root. BUF_BREAKING_REF= keeps every
// verdict independent of git state (MVP-M1-P01 D8); GOPROXY=off keeps any codegen or build
// off the network (MVP_DESIGN.md §7 item 9). `make gates` needs git at its first step (L1-M1-X02
// D7, D10), so every control that runs it skips without git instead of failing there (D-31).
func runMake(t *testing.T, args ...string) (string, int) {
	t.Helper()
	if len(args) > 0 && args[0] == "gates" {
		requireTool(t, "git")
	}
	return runCmd(t, repoRoot(t), []string{"GOPROXY=off"}, "make", append(args, "BUF_BREAKING_REF=")...)
}

// T1 — every target a clean checkout can run exits 0. This is the executable half of the
// Done-when clause: `make build` and `make lint` succeed with only the Go toolchain. The gates
// row also proves the aggregate ran every step, in order, required tools present (MVP-M1-X03 AC2).
func TestMakeTargetsExitZero(t *testing.T) {
	for _, target := range exitZeroTargets {
		t.Run(target, func(t *testing.T) {
			if target == "gates" {
				for _, tool := range []string{"git", "docker", "buf", "golangci-lint", "uv", "pnpm", "node"} {
					requireTool(t, tool)
				}
				// The frontend gates never install (MVP-M2-W01 D3); `make web-deps` does. Without
				// that tree the aggregate hard-fails by design, so skip rather than report a defect.
				if _, err := os.Stat(filepath.Join(repoRoot(t), "apps", "web", "node_modules")); err != nil {
					t.Skip("apps/web/node_modules is absent — run `make web-deps` to include the frontend gates")
				}
				// Likewise the Python gates (L2-M3-I02 D16): `make python-deps` is their only installer.
				if _, err := os.Stat(filepath.Join(repoRoot(t), "apps", "sre-agent", ".venv")); err != nil {
					t.Skip("apps/sre-agent/.venv is absent — run `make python-deps` to include the Python gates")
				}
			}
			out, code := runMake(t, target)
			if code != 0 {
				t.Errorf("`make %s` exited %d, want 0\n%s", target, code, out)
			}
			if target != "gates" {
				return
			}
			// One group per recipe step, in order. The two guards share one `go test` step and
			// print in go test's own order, so both must land inside that step's window.
			steps := [][]string{
				{"==> go run ./scripts/check-committed-credentials"},
				{"==> go run ./scripts/check-subject-literals"}, {"==> go run ./scripts/check-agent-grants"},
				{"==> go run ./scripts/check-nats-tls"},
				{"==> go run ./scripts/check-log-hygiene"},
				{"==> go run ./scripts/check-docker-sdk-only"}, {"==> go run ./scripts/check-env-documented"},
				{"==> docker compose"}, {"==> docker compose -f deploy/agent/docker-compose.yml"}, // L1-M3-I10 D5
				{"--- PASS: TestNoServiceBlockUnderProto", "--- PASS: TestAgentOpensNoListener"},
				{"==> make proto-check"}, {"is fresh"}, // X07-T1: no corpus step (L2-M4-X07 D3)
				{"==> go vet ./..."}, {"==> golangci-lint run"}, {"==> buf lint"},
				{"==> make python-lint python-typecheck python-test sre-config-valid"}, {"sync --locked --offline --check"}, // L2-M3-I02 D8
				{"--offline ruff check"}, {"--offline ruff format --check"}, {"--offline mypy --strict src tests tools"}, {"--offline pytest"},
				{"--offline sre-agent config validate --config-dir config"}, // L2-M3-S01 D16
				{"--dir apps/web run typecheck"}, {"--dir apps/web run lint"}, {"--dir apps/web run test"},
				{"make gates: all standing gates passed"},
			}
			pos := 0
			for _, step := range steps {
				end := pos
				for _, s := range step {
					i := strings.Index(out[pos:], s)
					if i < 0 {
						t.Fatalf("`make gates` output lacks %q after byte %d: a step is missing or out of order\n%s", s, pos, out)
					}
					end = max(end, pos+i+len(s))
				}
				pos = end
			}
			if strings.Contains(out, "not found on PATH") {
				t.Errorf("`make gates` reported a missing tool yet exited 0\n%s", out)
			}
		})
	}
}

// T2 — the guard that keeps the build surface green before any Go code exists. Measured
// bare exits on an empty package set are `go vet` 1, `go test` 1, `golangci-lint` 5; each
// target must swallow them, say so, and exit 0. The GO_LIST seam is what keeps this branch
// reachable now that internal/skeleton is a real package.
func TestEmptyPackageSetGuard(t *testing.T) {
	for _, target := range []string{"build", "test", "test-integration", "lint"} {
		t.Run(target, func(t *testing.T) {
			out, code := runMake(t, target, "GO_LIST=true")
			if code != 0 {
				t.Errorf("`make %s GO_LIST=true` exited %d, want 0\n%s", target, code, out)
			}
			if !strings.Contains(out, "not yet implemented") {
				t.Errorf("`make %s GO_LIST=true` did not announce the empty package set\n%s", target, out)
			}
		})
	}
}

// T3 — negative controls for the lint degrade guards (D-10, extended to buf by MVP-M1-P01
// D6): a missing optional linter is a loud named skip with exit 0, and the matching
// LINT_REQUIRE_*=1 turns it back into a failure. The buf rows also drop golangci-lint so
// that the only possible failure is the buf switch.
func TestLintDegradesWithoutGolangciLint(t *testing.T) {
	const noGolangci = "GOLANGCI_LINT=golangci-lint-does-not-exist"
	const noBuf = "BUF=buf-does-not-exist"
	cases := []struct {
		name     string
		args     []string
		wantZero bool
		wantOut  []string
	}{
		{"golangci_absent_skips_and_exits_zero", []string{noGolangci}, true, []string{"golangci-lint not found on PATH"}},
		{"golangci_require_flag_makes_the_skip_fatal", []string{noGolangci, "LINT_REQUIRE_GOLANGCI=1"}, false, nil},
		{"buf_absent_skips_and_exits_zero", []string{noGolangci, noBuf}, true, []string{"buf not found on PATH", "bufbuild/buf"}},
		{"buf_require_flag_makes_the_skip_fatal", []string{noGolangci, noBuf, "LINT_REQUIRE_BUF=1"}, false, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, code := runMake(t, append([]string{"lint"}, tc.args...)...)
			if (code == 0) != tc.wantZero {
				t.Errorf("`make lint %s` exited %d, want zero=%v\n%s", strings.Join(tc.args, " "), code, tc.wantZero, out)
			}
			for _, want := range tc.wantOut {
				if !strings.Contains(out, want) {
					t.Errorf("the skip must name the missing binary and its install command; %q absent\n%s", want, out)
				}
			}
		})
	}
}

// allowedBrowserExposedKeys is the allowlist MVP-M4-W03 D1 narrowed the former blanket
// `NEXT_PUBLIC_` substring ban down to. A key may sit under Next's browser-exposed prefix only
// when it is named here — which means a human reviewed it and it carries no credential.
// MVP_SCOPE.md §5.1 (precedence authority #1) mandates the one entry; everything else still
// fails closed, so adding a second entry is a deliberate, reviewable edit rather than the
// wholesale deletion the substring ban would have invited.
var allowedBrowserExposedKeys = []string{"NEXT_PUBLIC_ROADMAP_UI"}

// browserExposedKey matches a key written under Next's browser-exposed prefix, including the
// bare prefix on its own. Assembled from pieces so this file does not itself become the thing
// the old substring ban was looking for.
var browserExposedKey = regexp.MustCompile("(NEXT_" + "PUBLIC_[A-Z0-9_]*)")

// bannedEnvExampleKeys is the pure form of the invariant-2 guard, so it is table-testable
// against synthetic files as well as the real one (MVP-M4-W03 D1). It reports the cut
// PostgreSQL key wherever it appears, plus every browser-exposed key outside the allowlist.
func bannedEnvExampleKeys(env string) []string {
	var found []string
	if strings.Contains(env, "DATABASE_URL") {
		found = append(found, "DATABASE_URL")
	}
	for _, match := range browserExposedKey.FindAllStringSubmatch(env, -1) {
		key := match[1]
		allowed := false
		for _, candidate := range allowedBrowserExposedKeys {
			if key == candidate {
				allowed = true
				break
			}
		}
		if !allowed {
			found = append(found, key)
		}
	}
	return found
}

// A7 (MVP-M4-W03 AC4) — the negative rows for D1's narrowing. Turning a substring ban into an
// allowlist is the shape of a weakened gate (spec R2), so what matters is that everything the
// old rule caught still fails: only the one reviewed key passes, any other browser-exposed key
// is a finding whether it is live or commented, and DATABASE_URL remains an absolute ban.
func TestEnvExampleBrowserExposedKeyAllowlist(t *testing.T) {
	prefix := "NEXT_" + "PUBLIC_"
	for _, tc := range []struct {
		name string
		env  string
		want []string
	}{
		{name: "the_real_file_passes", env: readRepoFile(t, ".env.example")},
		{name: "the_allowlisted_key_alone_passes", env: "\n#" + prefix + "ROADMAP_UI=off\n"},
		{name: "the_allowlisted_key_uncommented_passes", env: "\n" + prefix + "ROADMAP_UI=on\n"},
		{name: "an_unlisted_browser_exposed_key_fails", env: "\n" + prefix + "TOKEN=abc123\n", want: []string{prefix + "TOKEN"}},
		{name: "an_unlisted_key_fails_even_commented_out", env: "\n#" + prefix + "API_KEY=x\n", want: []string{prefix + "API_KEY"}},
		{name: "the_bare_prefix_fails", env: "keys under " + prefix + " are inlined\n", want: []string{prefix}},
		{name: "the_cut_postgres_key_still_fails", env: "\nDATABASE_URL=postgres://x\n", want: []string{"DATABASE_URL"}},
		{name: "the_allowlist_does_not_excuse_a_credential_beside_it", env: "\n#" + prefix + "ROADMAP_UI=off\n" + prefix + "SECRET=s\n", want: []string{prefix + "SECRET"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := bannedEnvExampleKeys(tc.env)
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Errorf("bannedEnvExampleKeys() = %v, want %v", got, tc.want)
			}
		})
	}
}

// T5 — the text and layout contracts the skeleton must not break: no cut PostgreSQL key,
// no browser-exposed prefix in the one file that names every credential (invariant 2), no
// hard-coded NATS subject anywhere (invariant 4), and the §5 tree present on disk (D4).
func TestSkeletonTextContracts(t *testing.T) {
	// Assembled from pieces so this file is not itself a subject literal for the
	// no-subject-literals scanner MVP-M1-P04 builds.
	subjectPrefix := "obs" + "."

	t.Run("env_example_omits_cut_and_browser_exposed_keys", func(t *testing.T) {
		if found := bannedEnvExampleKeys(readRepoFile(t, ".env.example")); len(found) > 0 {
			t.Errorf(".env.example names %v: PostgreSQL is cut (MVP_SCOPE.md §4) and a key under Next's "+
				"browser-exposed prefix must be on the reviewed allowlist %v, because a credential name may "+
				"never sit under a prefix the client bundle inlines (invariant 2; MVP-M4-W03 D1)",
				found, allowedBrowserExposedKeys)
		}
	})

	t.Run("skeleton_files_hold_no_subject_literal", func(t *testing.T) {
		for _, rel := range []string{"Makefile", ".env.example", "README.md"} {
			if strings.Contains(readRepoFile(t, rel), subjectPrefix) {
				t.Errorf("%s hard-codes a %q subject literal; subjects are built from packages/subjects "+
					"(invariant 4)", rel, subjectPrefix)
			}
		}
	})

	t.Run("design_section_5_tree_exists", func(t *testing.T) {
		root := repoRoot(t)
		for _, rel := range designTreeDirs {
			info, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel)))
			if err != nil || !info.IsDir() {
				t.Errorf("L2_DESIGN.md §5 requires directory %s; it is missing on disk", rel)
			}
		}
	})
}

// T10 — the one negative control for no-subject-literals (MVP-M1-P04 D13): a planted literal
// outside packages/subjects fails `make gates`, and the same line under every exempt path is
// not reported. The literal is assembled so this file does not trip the gate itself.
func TestSubjectLiteralsGateFires(t *testing.T) {
	requireTool(t, "make")
	planted := []byte("package planted\n\nconst s = \"obs" + ".telemetry.logs.x.y\"\n")
	root := t.TempDir()
	for _, rel := range []string{
		"apps/planted/planted.go",
		"packages/subjects/planted.go", "notes/planted.md", "deploy/nats/nats-server.conf", ".claude/planted.json",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir for %s: %v", rel, err)
		}
		if err := os.WriteFile(path, planted, 0o600); err != nil {
			t.Fatalf("writing %s: %v", rel, err)
		}
	}

	out, code := runMake(t, "gates", "SUBJECT_LITERALS_ROOT="+filepath.ToSlash(root))
	if code == 0 {
		t.Errorf("`make gates` on a planted literal exited 0, want non-zero\n%s", out)
	}
	if !strings.Contains(out, "apps/planted/planted.go:3:") {
		t.Errorf("the finding apps/planted/planted.go:3: is not reported\n%s", out)
	}
	for _, line := range strings.Split(out, "\n") {
		for _, exempt := range []string{"packages/", "notes/", "deploy/", ".claude/"} {
			if strings.HasPrefix(line, exempt) {
				t.Errorf("exempt path reported as a finding: %q\n%s", line, out)
			}
		}
	}
}

// T3 — `make gates` fails closed (MVP-M1-X03 D2, D3, D7, D8): a missing golangci-lint is fatal
// even with GO_LIST=true on the command line, stale generated code stops it before lint, and a
// credential scan of a non-work-tree
// stops it at the first step (L1-M1-X02 D7, D10); a missing uv stops it before the frontend gates
// (L2-M3-I02 D9). No row may print the success line. dirs are repository paths a row needs; it skips
// without them. The missing-interpreter row moved with task-corpus-consistent to release/corpus
// TestGatesPrivateFailsClosed (X07-T2, L2-M4-X07 D3).
func TestGatesFailClosed(t *testing.T) {
	cases := []struct {
		name    string
		args    func(t *testing.T) []string
		needs   []string
		dirs    []string
		want    []string
		notWant []string
	}{
		{
			name: "lint_required_and_go_list_pinned",
			args: func(*testing.T) []string {
				return []string{"GO_LIST=true", "GOLANGCI_LINT=golangci-lint-does-not-exist"}
			},
			// proto-check runs buf.gen.yaml's generators: uv with the .venv, node with node_modules (L2-M3-P02 D22).
			needs: []string{"docker", "buf", "uv", "node"},
			dirs:  []string{"apps/sre-agent/.venv", "apps/web/node_modules"},
			// ASCII halves of the lint line: make on Windows re-encodes the recipe's em dash.
			want:    []string{"==> go vet ./...", "make lint: LINT_REQUIRE_GOLANGCI=1", "that skip is a hard failure"},
			notWant: []string{"not yet implemented"},
		},
		{
			name:    "stale_generated_code_stops_before_lint",
			args:    func(t *testing.T) []string { return []string{"PROTO_GEN_ROOT=" + generatedCopy(t, "edit")} },
			needs:   []string{"docker", "buf", "uv", "node"},
			dirs:    []string{"apps/sre-agent/.venv", "apps/web/node_modules"},
			want:    []string{"stale or hand-edited"},
			notWant: []string{"==> make lint"},
		},
		{
			// T2 (L1-M1-X02 AC3): no `git init`, so ROOT is not the top of a work tree.
			name: "not_a_work_tree_stops_at_the_first_step",
			args: func(t *testing.T) []string {
				return []string{"COMMITTED_CREDENTIALS_ROOT=" + filepath.ToSlash(t.TempDir())}
			},
			needs:   []string{"git"},
			want:    []string{"is not the top of a git work tree"},
			notWant: []string{"==> go run ./scripts/check-subject-literals"},
		},
		{
			// T10 (MVP-M2-W01 AC5) — the negative control for the frontend gates this task adds.
			// They are hard and last, so a missing pnpm must stop the aggregate loudly rather than
			// degrade to a skip the way `make lint` does for golangci-lint and buf.
			name: "missing_pnpm_stops_before_the_success_line",
			args: func(*testing.T) []string { return []string{"PNPM=pnpm-does-not-exist"} },
			// The Python gates run first and must pass to reach the pnpm check (L2-M3-I02 D8).
			needs: []string{"docker", "buf", "golangci-lint", "uv", "node"},
			dirs:  []string{"apps/sre-agent/.venv", "apps/web/node_modules"},
			want:  []string{"pnpm-does-not-exist not found on PATH"},
		},
		{
			// T8 (L2-M3-I02 AC1 leg 4, AC3) — the one negative control for the three Python gates: a
			// missing uv stops the aggregate loudly, never a skip. The uv check fires before the .venv one.
			// proto-check runs the bare uv (not the UV seam) and node, so both must be real (L2-M3-P02 D22).
			name:    "missing_uv_stops_before_the_frontend_gates",
			args:    func(*testing.T) []string { return []string{"UV=uv-does-not-exist"} },
			needs:   []string{"docker", "buf", "golangci-lint", "uv", "node"},
			dirs:    []string{"apps/sre-agent/.venv", "apps/web/node_modules"},
			want:    []string{"uv-does-not-exist not found on PATH"},
			notWant: []string{"--offline ruff check", "--dir apps/web run typecheck"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, tool := range tc.needs {
				requireTool(t, tool)
			}
			for _, dir := range tc.dirs {
				if _, err := os.Stat(filepath.Join(repoRoot(t), filepath.FromSlash(dir))); err != nil {
					t.Skipf("%s is absent — skipping", dir)
				}
			}
			out, code := runMake(t, append([]string{"gates"}, tc.args(t)...)...)
			if code == 0 {
				t.Errorf("`make gates` exited 0, want non-zero\n%s", out)
			}
			for _, s := range tc.want {
				if !strings.Contains(out, s) {
					t.Errorf("output lacks %q\n%s", s, out)
				}
			}
			for _, s := range append(tc.notWant, "make gates: all standing gates passed") {
				if strings.Contains(out, s) {
					t.Errorf("output holds %q: the failed step did not stop the aggregate\n%s", s, out)
				}
			}
		})
	}
}

// T7 (spec L2-M4-I04 AC1, D8): `make up` on the shipped .env.example moved off loopback stops at hostctl init,
// naming the four placeholder keys, before hostctl add and before any compose call; DOCKER is a missing binary so
// no container could start even if the order broke.
func TestMakeUpRefusesPlaceholdersOffLoopback(t *testing.T) {
	requireTool(t, "make")
	keys := []string{"SESSION_SIGNING_KEY", "CENTRIFUGO_API_KEY", "CENTRIFUGO_TOKEN_SECRET", "CENTRIFUGO_PROXY_SECRET"}
	tmp := t.TempDir()
	lines := strings.Split(readRepoFile(t, ".env.example"), "\n")
	var moved bool
	values := map[string]string{}
	for i, line := range lines {
		if strings.HasPrefix(line, "PUBLISH_ADDR=127.0.0.1") {
			lines[i], moved = "PUBLISH_ADDR=192.0.2.10", true
		}
		for _, key := range keys {
			if v, ok := strings.CutPrefix(line, key+"="); ok {
				v, _, _ = strings.Cut(v, " #")
				values[key] = strings.TrimSpace(v)
			}
		}
	}
	if !moved || len(values) != len(keys) {
		t.Fatalf(".env.example: PUBLISH_ADDR=127.0.0.1 found %v, placeholder keys found %d of %d", moved, len(values), len(keys))
	}
	envFile := filepath.Join(tmp, "stack.env")
	if err := os.WriteFile(envFile, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(tmp, "state")
	// up resolves its version first; a literal keeps git out of the test (L2-M4-I05 D11).
	env := []string{"GOPROXY=off", "HOSTCTL_STATE_DIR=" + filepath.ToSlash(state), "PUBLISH_ADDR=", "STACK_VERSION=v0.0.0-test"}
	for _, key := range keys {
		env = append(env, key+"=") // a developer's shell would otherwise win over the file
	}
	out, code := runCmd(t, repoRoot(t), env, "make", "up", "STACK_ENV_FILE="+filepath.ToSlash(envFile), "DOCKER=docker-does-not-exist")
	if code == 0 {
		t.Fatalf("`make up` exited 0 off loopback with the placeholders\n%s", out)
	}
	// .SHELLFLAGS -eu ends the recipe at the failed init assignment, so the refusal itself is the stop marker.
	for _, want := range append([]string{"hostctl init: PUBLISH_ADDR \"192.0.2.10\" is off loopback"}, keys...) {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q\n%s", want, out)
		}
	}
	for _, banned := range []string{"==> go run ./scripts/hostctl add", "==> docker compose"} {
		if strings.Contains(out, banned) {
			t.Errorf("output holds %q: the refusal did not stop make up before it\n%s", banned, out)
		}
	}
	for key, v := range values {
		if strings.Contains(out, v) {
			t.Errorf("output printed %s's placeholder value", key)
		}
	}
	if _, err := os.Stat(state); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a refused make up created the state directory (err %v)", err)
	}
}
