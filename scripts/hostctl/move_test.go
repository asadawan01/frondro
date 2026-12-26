package main

import (
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/nats-io/jwt/v2"
)

// legacyLayout puts app.jwt and the rotation records back into operator/, where releases before shared/ kept
// them: an existing install, or one that rollback prepared for such a release, which keeps the signing key.
func legacyLayout(t *testing.T, state string) {
	t.Helper()
	at := func(rel string) string { return filepath.Join(state, filepath.FromSlash(rel)) }
	if err := os.Rename(at("shared/app.jwt"), at("operator/app.jwt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(at("shared/rotating"), at("operator/rotating")); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	if err := os.RemoveAll(at("shared")); err != nil {
		t.Fatal(err)
	}
}

// wantBundled adds to want the public copy of each host's .creds, which the first changing command of this
// release makes (spec L2-M5-B11 §6.4): the .creds' own JWT, and nothing else.
func wantBundled(t *testing.T, state string, want map[string]string, hosts ...string) {
	t.Helper()
	want["shared/bundled/"] = ""
	for _, hostID := range hosts {
		token, err := jwt.ParseDecoratedJWT(stateFile(t, state, "creds/agent-"+hostID+".creds"))
		if err != nil {
			t.Fatal(err)
		}
		want["shared/bundled/agent-"+hostID+".jwt"] = token + "\n"
	}
}

// bootstrapChanged is the Makefile's pattern for a line that make up answers by recreating the stack.
func bootstrapChanged(t *testing.T) *regexp.Regexp {
	t.Helper()
	m := regexp.MustCompile(`(?m)^BOOTSTRAP_CHANGED := (.+?)\r?$`).FindSubmatch(readFile(t, filepath.Join(repoRoot, "Makefile")))
	if m == nil {
		t.Fatal("the Makefile sets no BOOTSTRAP_CHANGED")
	}
	return regexp.MustCompile(string(m[1]))
}

// TestMoveExistingState (T1): init moves an existing install's app.jwt and rotation record with their bytes
// unchanged, touches no other file, prints nothing that recreates the stack, and does it once (AC1, AC2, AC7).
func TestMoveExistingState(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	twoHosts(t)
	mustRun(t, "rotate", "-env-file=", "host_02")
	legacyLayout(t, state)
	want := map[string]string{"shared/": "", "shared/.lock": ""}
	for p, content := range snapshot(t, state) {
		p = strings.Replace(p, "operator/rotating/", "shared/rotating/", 1)
		want[strings.Replace(p, "operator/app.jwt", "shared/app.jwt", 1)] = content
	}
	wantBundled(t, state, want, "host_01", "host_02")

	out := mustRun(t, initArgs(permsFile())...)
	if got := snapshot(t, state); !maps.Equal(got, want) {
		t.Errorf("paths after the move %q; want %q, each with its old bytes", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
	}
	for _, line := range []string{"hostctl init: operator/rotating/agent-host_02.jwt moved to shared/rotating/agent-host_02.jwt\n",
		"hostctl init: operator/app.jwt moved to shared/app.jwt\n"} {
		if !strings.Contains(out, line) {
			t.Errorf("stdout %q lacks %q", out, line)
		}
	}
	recreates := bootstrapChanged(t)
	for _, line := range strings.Split(out, "\n") {
		if recreates.MatchString(line) {
			t.Errorf("%q would make make up recreate the stack", line)
		}
	}
	if code, kinds := checkKinds(t); code != 1 || !slices.Equal(kinds, []string{"rotation-pending"}) {
		t.Errorf("check after the move: exit %d %v; want 1 [rotation-pending]", code, kinds)
	}
	if out := mustRun(t, initArgs(permsFile())...); strings.Contains(out, "moved") || !maps.Equal(snapshot(t, state), want) {
		t.Errorf("a second init changed the state or printed a move: %q", out)
	}
}

// TestMoveCutOff (T2): a move that stopped after any of its renames reads like the whole old state, which
// check does not change, and the next changing command ends where an uninterrupted move does (AC2).
func TestMoveCutOff(t *testing.T) {
	root := setup(t)
	old := filepath.Join(root, "old")
	t.Setenv("HOSTCTL_STATE_DIR", old)
	twoHosts(t)
	mustRun(t, "rotate", "-env-file=", "host_01")
	mustRun(t, "rotate", "-env-file=", "host_02")
	legacyLayout(t, old)
	_, wantKinds := checkKinds(t)
	if len(wantKinds) != 2 {
		t.Fatalf("check on the old state: %v; want both rotations pending", wantKinds)
	}
	copyState := func(name string) string {
		state := filepath.Join(root, name)
		if err := os.CopyFS(state, os.DirFS(old)); err != nil {
			t.Fatal(err)
		}
		t.Setenv("HOSTCTL_STATE_DIR", state)
		return state
	}
	whole := copyState("whole")
	mustRun(t, addArgs("-exist-ok", "host_01")...)
	want := snapshot(t, whole)

	steps := []string{"rotating/agent-host_01.jwt", "rotating/agent-host_02.jwt", "app.jwt"}
	for i, name := range []string{"after_first_record", "after_both_records", "after_app_jwt"} {
		t.Run(name, func(t *testing.T) {
			state := copyState(name)
			if err := os.MkdirAll(filepath.Join(state, "shared", "rotating"), 0o700); err != nil {
				t.Fatal(err)
			}
			for lock, content := range map[string]string{".lock": "", ".lock.owner": "host "} { // the killed command held it
				if err := os.WriteFile(filepath.Join(state, "shared", lock), []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			for _, rel := range steps[:i+1] {
				if err := os.Rename(filepath.Join(state, "operator", rel), filepath.Join(state, "shared", rel)); err != nil {
					t.Fatal(err)
				}
			}
			before := snapshot(t, state)
			if code, kinds := checkKinds(t); code != 1 || !slices.Equal(kinds, wantKinds) {
				t.Errorf("check: exit %d %v; want 1 %v as on the whole old state", code, kinds, wantKinds)
			}
			if !maps.Equal(before, snapshot(t, state)) {
				t.Error("check changed a half-moved state")
			}
			mustRun(t, addArgs("-exist-ok", "host_01")...)
			if got := snapshot(t, state); !maps.Equal(got, want) {
				t.Errorf("paths %q; want an uninterrupted move's %q with the same bytes", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
			}
		})
	}
}

// TestMoveTwoCopies (T3): hostctl never chooses between two app.jwt that differ, because one may lack a
// revocation; an identical old copy is only a duplicate and goes (AC2).
func TestMoveTwoCopies(t *testing.T) {
	for _, differ := range []bool{true, false} {
		name := map[bool]string{true: "differ", false: "identical"}[differ]
		t.Run(name, func(t *testing.T) {
			state := filepath.Join(setup(t), ".hostctl")
			twoHosts(t)
			if err := os.WriteFile(filepath.Join(state, "operator", "app.jwt"), stateFile(t, state, "shared/app.jwt"), 0o600); err != nil {
				t.Fatal(err)
			}
			if !differ {
				mustRun(t, initArgs(permsFile())...)
				if _, err := os.Stat(filepath.Join(state, "operator", "app.jwt")); !os.IsNotExist(err) {
					t.Errorf("the identical old copy survived init (%v)", err)
				}
				if code, kinds := checkKinds(t); code != 0 {
					t.Errorf("check: exit %d %v; want 0", code, kinds)
				}
				return
			}
			plantRevocation(t, state, false)
			before := snapshot(t, state)
			for _, args := range [][]string{initArgs(permsFile()), {"check", "-env-file="}} {
				code, _, errOut := runTool(t, args...)
				if code != 1 || !strings.Contains(errOut, "operator/app.jwt and shared/app.jwt both exist and differ") ||
					!strings.Contains(errOut, "with 0 revocations, shared/app.jwt") || !strings.Contains(errOut, "with 1)") {
					t.Errorf("%s: exit %d, stderr %q; want 1 naming both files and their revocations", args[0], code, errOut)
				}
			}
			if !maps.Equal(before, snapshot(t, state)) {
				t.Error("a refused command changed the state")
			}
		})
	}
}
