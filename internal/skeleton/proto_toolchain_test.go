package skeleton

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The three standing gates MVP-M1-P01 builds, each with its one negative control:
// buf-lint (T1), buf-breaking (T2), proto-generated-fresh (T3), plus the gen-proto.ps1
// parity check (T4). Fixtures live under t.TempDir(); no case invokes git (spec D8). L2-M3-P02
// widens proto-generated-fresh to the sre/v1 Python and TypeScript roots (D19), no second control.

const protoHeader = "syntax = \"proto3\";\n\npackage observability.messaging.v1;\n\n"

// bufModule writes a throwaway buf module at dir: the repository's own buf.yaml, so a
// weakened rule set fails here, and one .proto at the package-matching path.
func bufModule(t *testing.T, dir, protoName, body string) {
	t.Helper()
	pkgDir := filepath.Join(dir, "proto", "observability", "messaging", "v1")
	if err := os.MkdirAll(pkgDir, 0o750); err != nil {
		t.Fatalf("mkdir %s: %v", pkgDir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "buf.yaml"), []byte(readRepoFile(t, "buf.yaml")), 0o600); err != nil {
		t.Fatalf("writing buf.yaml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(pkgDir, protoName), []byte(protoHeader+body), 0o600); err != nil {
		t.Fatalf("writing %s: %v", protoName, err)
	}
}

// generatedRoots are the trees `make proto` writes and proto-check compares (L2-M3-P02 D19).
var generatedRoots = []string{"packages/generated-proto", "apps/sre-agent/src/observability", "apps/web/src/gen"}

// requireCodegen skips unless every generator buf.gen.yaml runs is present: buf, uv with the
// installed apps/sre-agent/.venv, node with apps/web's protoc-gen-es (L2-M3-P02 D22). Without
// them proto-check exits 2 by design, so `go test ./...` stays Go-only by skipping here.
func requireCodegen(t *testing.T) {
	t.Helper()
	for _, tool := range []string{"buf", "uv", "node"} {
		requireTool(t, tool)
	}
	for _, dir := range []string{"apps/sre-agent/.venv", "apps/web/node_modules/@bufbuild/protoc-gen-es"} {
		if _, err := os.Stat(filepath.Join(repoRoot(t), filepath.FromSlash(dir))); err != nil {
			t.Skipf("%s is absent — run `make python-deps` and `make web-deps` to include this row", dir)
		}
	}
}

// generatedCopy copies the generated roots into a temp root at their relative paths, plants a
// __pycache__ file the check must ignore, and applies mutation ("" none, "edit" append to a Go
// stub, "extra" a stray Go stub, "edit-py" append to the Python module, "extra-ts" a stray TS
// file). It returns a forward-slash path that make, sh and PowerShell all accept.
func generatedCopy(t *testing.T, mutation string) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "root")
	for _, r := range generatedRoots {
		if err := os.CopyFS(filepath.Join(root, filepath.FromSlash(r)), os.DirFS(filepath.Join(repoRoot(t), filepath.FromSlash(r)))); err != nil {
			t.Fatalf("copying %s: %v", r, err)
		}
	}
	write := func(rel string, appendTo bool, text string) {
		path := filepath.Join(root, filepath.FromSlash(rel))
		var b []byte
		if appendTo {
			var err error
			if b, err = os.ReadFile(path); err != nil { //nolint:gosec // path is inside t.TempDir()
				t.Fatalf("reading %s: %v", rel, err)
			}
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir for %s: %v", rel, err)
		}
		if err := os.WriteFile(path, append(b, text...), 0o600); err != nil { //nolint:gosec // path is inside t.TempDir()
			t.Fatalf("writing %s: %v", rel, err)
		}
	}
	write("apps/sre-agent/src/observability/sre/v1/__pycache__/investigator_pb2.cpython-312.pyc", false, "\x00junk")
	switch mutation {
	case "edit":
		write("packages/generated-proto/observability/messaging/v1/control.pb.go", true, "// hand-edited\n")
	case "extra":
		write("packages/generated-proto/observability/messaging/v1/stray.pb.go", false, "package messagingv1\n")
	case "edit-py":
		write("apps/sre-agent/src/observability/sre/v1/investigator_pb2.py", true, "# hand-edited\n")
	case "extra-ts":
		write("apps/web/src/gen/observability/sre/v1/stray_pb.ts", false, "export {};\n")
	}
	return filepath.ToSlash(root)
}

// T1 — buf-lint: the repository is STANDARD-clean, and a violation exits 100 naming it.
func TestBufLintGate(t *testing.T) {
	t.Run("repository_is_lint_clean", func(t *testing.T) {
		out, code := runCmd(t, repoRoot(t), nil, "buf", "lint")
		if code != 0 {
			t.Errorf("`buf lint` on the repository exited %d, want 0\n%s", code, out)
		}
	})

	t.Run("standard_violation_is_rejected", func(t *testing.T) {
		dir := t.TempDir()
		bufModule(t, dir, "bad.proto", "message bad_name {}\n")
		out, code := runCmd(t, dir, nil, "buf", "lint")
		if code != 100 || !strings.Contains(out, "bad_name") {
			t.Errorf("`buf lint` on a MESSAGE_PASCAL_CASE violation exited %d (want 100) without naming bad_name\n%s", code, out)
		}
	})
}

// T2 — buf-breaking under the repository's rule set: a field renumber is rejected (buf
// reports it as the old field's deletion), an additive field is accepted.
func TestBufBreakingRejectsFieldRenumber(t *testing.T) {
	cases := []struct {
		name      string
		candidate string
		wantCode  int
		wantOut   string
	}{
		{"field_renumber_is_rejected", "message Probe {\n  string a = 2;\n}\n", 100, `Previously present field "1"`},
		{"additive_field_is_accepted", "message Probe {\n  string a = 1;\n  string b = 2;\n}\n", 0, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			work := t.TempDir()
			bufModule(t, filepath.Join(work, "baseline"), "probe.proto", "message Probe {\n  string a = 1;\n}\n")
			bufModule(t, filepath.Join(work, "candidate"), "probe.proto", tc.candidate)
			out, code := runCmd(t, work, nil, "buf", "breaking", "candidate", "--against", "baseline")
			if code != tc.wantCode || !strings.Contains(out, tc.wantOut) {
				t.Errorf("`buf breaking` exited %d, want %d with %q in the output\n%s", code, tc.wantCode, tc.wantOut, out)
			}
		})
	}
}

// T3 — proto-generated-fresh via `make proto-check`: 0 on the committed tree and on a copy
// carrying __pycache__ (PROTO_GEN_ROOT reaches all three roots); the stale verdict on a hand-edited
// or an extra file in the Go, Python or TypeScript root (the untracked case a git diff misses); a
// hard failure, never a skip, without buf. GNU make turns every recipe failure into exit 2, so the
// script's 1 (stale) vs 2 (tooling) split is told apart here by the message each prints.
func TestProtoCheckDetectsDrift(t *testing.T) {
	cases := []struct {
		name        string
		mutation    string // "-" checks the repository tree itself
		extra       []string
		needCodegen bool
		fresh       bool // exit 0 printing wantOut; otherwise a non-zero exit printing it
		wantOut     string
	}{
		{"committed_tree_is_fresh", "-", nil, true, true, "is fresh"},
		{"pristine_copy_is_fresh", "", nil, true, true, "is fresh"}, // L2-M3-P02 T2
		{"hand_edited_stub_is_stale", "edit", nil, true, false, "stale or hand-edited"},
		{"extra_stub_is_stale", "extra", nil, true, false, "stale or hand-edited"},
		{"hand_edited_python_is_stale", "edit-py", nil, true, false, "stale or hand-edited"}, // L2-M3-P02 T3
		{"extra_typescript_is_stale", "extra-ts", nil, true, false, "stale or hand-edited"},  // L2-M3-P02 T4
		{"missing_buf_fails_hard", "-", []string{"BUF=buf-does-not-exist"}, false, false, "buf-does-not-exist not found on PATH"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.needCodegen {
				requireCodegen(t)
			}
			args := append([]string{"proto-check"}, tc.extra...)
			if tc.mutation != "-" {
				args = append(args, "PROTO_GEN_ROOT="+generatedCopy(t, tc.mutation))
			}
			out, code := runMake(t, args...)
			if (code == 0) != tc.fresh || !strings.Contains(out, tc.wantOut) {
				t.Errorf("`make %s` exited %d, want exit 0 = %v printing %q\n%s", strings.Join(args, " "), code, tc.fresh, tc.wantOut, out)
			}
		})
	}
}

// T4 — gen-proto.ps1 -Check reaches the same verdicts, with the exact script exit codes,
// as the sh script make runs (D12), on every generated root; the pristine copy carries
// __pycache__, so it also proves the PowerShell exclusion (L2-M3-P02 T5, T6).
func TestGenProtoPowerShellSibling(t *testing.T) {
	requireCodegen(t)
	shell := "powershell"
	if _, err := exec.LookPath(shell); err != nil {
		shell = "pwsh"
	}
	script := filepath.Join(repoRoot(t), "scripts", "gen-proto.ps1")
	for _, tc := range []struct {
		name     string
		mutation string
		want     int
	}{
		{"pristine_copy_is_fresh", "", 0},
		{"hand_edited_copy_is_stale", "edit", 1},
		{"hand_edited_python_copy_is_stale", "edit-py", 1}, // L2-M3-P02 T5
		{"extra_typescript_copy_is_stale", "extra-ts", 1},  // L2-M3-P02 T6
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code := runCmd(t, repoRoot(t), []string{"GOPROXY=off"}, shell,
				"-NoProfile", "-ExecutionPolicy", "Bypass", "-File", script, "-Check", "-Root", generatedCopy(t, tc.mutation))
			if code != tc.want {
				t.Errorf("gen-proto.ps1 -Check exited %d, want %d\n%s", code, tc.want, out)
			}
			if tc.want == 1 && !strings.Contains(out, "stale or hand-edited") {
				t.Errorf("the stale verdict must say `stale or hand-edited`\n%s", out)
			}
		})
	}
}
