package main

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"

	"github.com/asadawan01/frondro/internal/identitystate"
)

// TestConvergeHosts (T9): hostctl keeps the public copies in shared/bundled/ in step with creds/, deletes what
// the issuer could not, and never a file that may be the last trace of a live key (spec L2-M5-B11 §6.4; AC5–AC7).
func TestConvergeHosts(t *testing.T) {
	at := func(state, rel string) string { return filepath.Join(state, filepath.FromSlash(rel)) }
	exists := func(state, rel string) bool {
		_, err := os.Stat(at(state, rel))
		return err == nil
	}
	write := func(t *testing.T, state, rel, content string) {
		t.Helper()
		if err := os.WriteFile(at(state, rel), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	token := func(t *testing.T, state, hostID string) string {
		t.Helper()
		text, err := jwt.ParseDecoratedJWT(stateFile(t, state, "creds/agent-"+hostID+".creds"))
		if err != nil {
			t.Fatal(err)
		}
		return text
	}
	key := func(t *testing.T, state, hostID string) string {
		return credsClaims(t, stateFile(t, state, "creds/agent-"+hostID+".creds")).Subject
	}
	// unregister takes hostID out of the registry, as the issuer's remove does before it deletes the records.
	unregister := func(t *testing.T, state, hostID string) {
		t.Helper()
		doc, err := identitystate.ReadRegistry(state)
		if err != nil || !doc.RemoveHost(hostID) {
			t.Fatalf("%s is not registered (%v)", hostID, err)
		}
		s, err := identitystate.Begin(context.Background(), state, identitystate.Issuer, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SaveRegistry(doc); err != nil {
			t.Error(err)
		}
		if err := s.End(); err != nil {
			t.Error(err)
		}
	}

	t.Run("upgrade", func(t *testing.T) {
		state := filepath.Join(setup(t), ".hostctl")
		twoHosts(t)
		if err := os.RemoveAll(at(state, "shared/bundled")); err != nil {
			t.Fatal(err)
		}
		want := snapshot(t, state)
		wantBundled(t, state, want, "host_01", "host_02")
		out := mustRun(t, initArgs(permsFile())...)
		if got := snapshot(t, state); !maps.Equal(got, want) {
			t.Errorf("paths %q; want %q, every old file with its bytes", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
		}
		for _, id := range []string{"host_01", "host_02"} {
			line := "hostctl init: host " + id + " public record written (shared/bundled/agent-" + id + ".jwt)\n"
			if !strings.Contains(out, line) || bootstrapChanged(t).MatchString(line) {
				t.Errorf("stdout %q; want %q, and make up must not recreate the stack for it", out, line)
			}
		}
		expectAllKept(t, state)
	})

	t.Run("retired_and_garbage", func(t *testing.T) {
		state := filepath.Join(setup(t), ".hostctl")
		twoHosts(t)
		mustRun(t, addArgs("host_03")...)
		mustRun(t, addArgs("host_04")...)
		// host_02 was rotated to its own key and host_03 removed, both by the issuer, which cannot touch creds/;
		// host_04's removal was cut off before its record was deleted, and somebody deleted its .creds.
		plantRevocation(t, state, false, key(t, state, "host_02"))
		enroll(t, state)
		for _, id := range []string{"host_03", "host_04"} {
			plantRevocation(t, state, false, key(t, state, id))
			unregister(t, state, id)
		}
		for _, rel := range []string{"shared/bundled/agent-host_02.jwt", "shared/bundled/agent-host_03.jwt", "creds/agent-host_04.creds"} {
			if err := os.Remove(at(state, rel)); err != nil {
				t.Fatal(err)
			}
		}
		spent := map[string]string{"host_02": "creds/agent-host_02.creds", "host_03": "creds/agent-host_03.creds", "host_04": "shared/bundled/agent-host_04.jwt"}
		out := mustRun(t, "check", "-env-file=")
		for id, rel := range spent {
			if line := "hostctl check: host " + id + " retired: " + rel + " holds a revoked key; the next make up, or hostctl init, add, remove or rotate, deletes it\n"; !strings.Contains(out, line) {
				t.Errorf("check printed %q; want %q", out, line)
			}
		}
		if !strings.Contains(out, "host host_02 ok: identity ") || !strings.HasSuffix(out, "2 hosts, 0 inconsistencies\n") {
			t.Errorf("check printed %q; want both registered hosts in order", out)
		}

		out = mustRun(t, "remove", "-env-file=", "-server", closedURL(t), "host_03") // cleans every host, dials nothing
		for id, rel := range spent {
			what := "retired credential"
			if strings.HasPrefix(rel, "shared/") {
				what = "leftover record"
			}
			if line := "hostctl remove: host " + id + " " + what + " deleted (" + rel + ")\n"; !strings.Contains(out, line) || exists(state, rel) {
				t.Errorf("remove printed %q, %s left %v; want it deleted and %q", out, rel, exists(state, rel), line)
			}
		}
		if !strings.HasSuffix(out, "hostctl remove: host host_03 removed\n") {
			t.Errorf("remove of the host it cleaned printed %q", out)
		}
		if code, _, errOut := runTool(t, "remove", "-env-file=", "-server", closedURL(t), "host_03"); code != 1 || !strings.Contains(errOut, "host host_03 is not known") {
			t.Errorf("a second remove: exit %d, %q; want 1, not known", code, errOut)
		}
		if out := mustRun(t, "check", "-env-file="); strings.Contains(out, " retired: ") {
			t.Errorf("check after the cleaning printed %q", out)
		}

		// A revoked .creds of a registered host with no other identity is a half-finished remove.
		plantRevocation(t, state, false, key(t, state, "host_01"))
		mustRun(t, initArgs(permsFile())...)
		if code, kinds := checkKinds(t); code != 1 || !slices.Equal(kinds, []string{"revoked-identity"}) || !exists(state, "creds/agent-host_01.creds") {
			t.Errorf("check: exit %d %v, .creds left %v; want 1 [revoked-identity] and the file kept", code, kinds, exists(state, "creds/agent-host_01.creds"))
		}

		// hostctl finishes the rotation that the issuer started: the host enrolled with its own key (AC7).
		state = filepath.Join(setup(t), ".hostctl")
		twoHosts(t)
		oldKey := key(t, state, "host_02")
		if err := os.MkdirAll(at(state, "shared/rotating"), 0o700); err != nil {
			t.Fatal(err)
		}
		write(t, state, "shared/rotating/agent-host_02.jwt", token(t, state, "host_02")+"\n")
		ownCreds := enroll(t, state)
		url, _ := operatorServer(t, state)
		mustRun(t, "rotate", "-env-file=", "-finish", "-server", url, "host_02")
		if _, ok := loadApp(t, state).Revocations[oldKey]; !ok || exists(state, "creds/agent-host_02.creds") ||
			exists(state, "shared/bundled/agent-host_02.jwt") || !exists(state, enrolledRel) {
			t.Errorf("after rotate -finish the bundled key is revoked %v; want it revoked, its two files deleted and the host's own record kept", ok)
		}
		mustDialAgent(t, url, state, ownCreds)
		if code, kinds := checkKinds(t); code != 0 {
			t.Errorf("check after it: exit %d %v; want 0", code, kinds)
		}
	})

	t.Run("cut_off_save", func(t *testing.T) {
		root := setup(t)
		base := filepath.Join(root, "base")
		t.Setenv("HOSTCTL_STATE_DIR", base)
		twoHosts(t)
		oldCreds, oldToken := string(stateFile(t, base, "creds/agent-host_02.creds")), token(t, base, "host_02")
		oldKey := key(t, base, "host_02")
		mustRun(t, "rotate", "-env-file=", "host_02")
		newToken, newKey := token(t, base, "host_02"), key(t, base, "host_02")
		for _, step := range []struct {
			name           string
			credsNew, done bool // whether the .creds and the public copy were already replaced
		}{{"after_next", false, false}, {"after_creds", true, false}, {"after_record", true, true}} {
			state := filepath.Join(root, step.name)
			if err := os.CopyFS(state, os.DirFS(base)); err != nil {
				t.Fatal(err)
			}
			t.Setenv("HOSTCTL_STATE_DIR", state)
			write(t, state, "shared/bundled/agent-host_02.next", newToken+"\n")
			if !step.credsNew {
				write(t, state, "creds/agent-host_02.creds", oldCreds)
			}
			if !step.done {
				write(t, state, "shared/bundled/agent-host_02.jwt", oldToken+"\n")
			}

			// What the issuer sees names both keys and says that hostctl is not done, so it offers nothing but
			// remove (TestOperationRefusals), and that revokes both.
			issuerView := func() (*identitystate.Operator, *identitystate.HostIdentities) {
				op, err := identitystate.LoadIssuer(state, identitystate.IssuerFiles{
					OperatorSigner: at(state, "issuer/operator-signing.nk"), AgentSigner: at(state, "operator/agent-signer.nk")})
				if err != nil {
					t.Fatalf("%s: %v", step.name, err)
				}
				ids, err := identitystate.LoadPublic(state, op, "host_02")
				if err != nil || ids.Next == nil || ids.Next.Pub != newKey || ids.Rotation == nil || ids.Rotation.Pub != oldKey {
					t.Fatalf("%s: the issuer sees %+v (%v); want .next with the new key and the rotation with the old one", step.name, ids, err)
				}
				return op, ids
			}
			issuerView()
			mustRun(t, initArgs(permsFile())...)
			if exists(state, "shared/bundled/agent-host_02.next") ||
				strings.TrimSpace(string(stateFile(t, state, "shared/bundled/agent-host_02.jwt"))) != token(t, state, "host_02") {
				t.Errorf("%s: after init the public copy is not the .creds' JWT, or .next is left", step.name)
			}

			write(t, state, "shared/bundled/agent-host_02.next", newToken+"\n")
			op, ids := issuerView()
			s, err := identitystate.Begin(context.Background(), state, identitystate.Issuer, 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := s.Revoke(op, ids.Creds, ids.Enrolled, ids.Rotation, ids.Next); err != nil {
				t.Errorf("%s: %v", step.name, err)
			}
			if err := s.End(); err != nil {
				t.Error(err)
			}
			for _, k := range []string{oldKey, newKey} {
				if _, ok := loadApp(t, state).Revocations[k]; !ok {
					t.Errorf("%s: the issuer's remove leaves the key %s live", step.name, k)
				}
			}
		}
	})
}
