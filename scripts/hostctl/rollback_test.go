package main

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
)

// earlierReleaseAccepts restates the loader of every release before shared/ (spec L2-M5-I08 D3): seven files
// in operator/, each seed the one its JWT names, and both accounts issued by operator.nk itself. It is written
// out here, without identitystate, because it stands for code that can no longer change.
func earlierReleaseAccepts(state string) error {
	files := map[string][]byte{}
	for _, name := range []string{"operator.nk", "sys.nk", "app.nk", "agent-signer.nk", "operator.jwt", "sys.jwt", "app.jwt"} {
		data, err := os.ReadFile(filepath.Join(state, "operator", name)) //nolint:gosec // G304: the test's own state directory
		if err != nil {
			return fmt.Errorf("operator/%s is missing", name)
		}
		files[name] = bytes.TrimSpace(data)
	}
	pubs := map[string]string{}
	for _, name := range []string{"operator", "sys", "app", "agent-signer"} {
		kp, err := nkeys.FromSeed(files[name+".nk"])
		if err != nil {
			return fmt.Errorf("operator/%s.nk is not a seed", name)
		}
		if pubs[name], err = kp.PublicKey(); err != nil {
			return err
		}
	}
	op, err := jwt.DecodeOperatorClaims(string(files["operator.jwt"]))
	if err != nil || op.Issuer != pubs["operator"] || op.Subject != pubs["operator"] || op.SystemAccount != pubs["sys"] {
		return errors.New("operator.jwt is not self-signed or names another system account")
	}
	for _, name := range []string{"sys", "app"} {
		c, err := jwt.DecodeAccountClaims(string(files[name+".jwt"]))
		if err != nil || c.Subject != pubs[name] || c.Issuer != pubs["operator"] {
			return fmt.Errorf("%s.jwt is not issued by operator.nk", name)
		}
	}
	return nil
}

// TestRollback (T7): rollback makes a state that the issuer has signed readable for an earlier release, with
// every revocation, pending rotation and identity kept, and can be repeated or finished after a stop (AC1, AC5).
func TestRollback(t *testing.T) {
	const record = "rotating/agent-host_03.jwt"
	// start is host_01 and host_03 with a .creds, host_03 half rotated, host_02 enrolled, and an APP signed by
	// the signing key that revokes the identity gone.
	start := func(t *testing.T) (state string, enrolled, gone []byte) {
		state = filepath.Join(setup(t), ".hostctl")
		mustRun(t, initArgs(permsFile())...)
		mustRun(t, addArgs("host_01")...)
		mustRun(t, addArgs("host_03")...)
		enrolled = enroll(t, state)
		mustRun(t, addArgs("host_02")...)
		mustRun(t, "rotate", "-env-file=", "host_03")
		gone, _ = mintedAgent(t, state, "host_04")
		plantRevocationAs(t, state, filepath.Join(state, filepath.FromSlash(signingKeyRel)), false, credsClaims(t, gone).Subject)
		mustRun(t, initArgs(permsFile())...) // the include follows
		return state, enrolled, gone
	}

	t.Run("whole", func(t *testing.T) {
		state, enrolled, gone := start(t)
		_, wantKinds := checkKinds(t)
		before := snapshot(t, state)
		if earlierReleaseAccepts(state) == nil {
			t.Fatal("the earlier release accepts the state before rollback; the test premise is broken")
		}
		out := mustRun(t, "rollback", "-env-file=")
		if err := earlierReleaseAccepts(state); err != nil {
			t.Errorf("the earlier release refuses the state: %v", err)
		}
		for _, line := range []string{"account APP re-signed with operator.nk (shared/app.jwt)", "server include written (nats/operator.conf)",
			"shared/" + record + " moved to operator/" + record, "shared/app.jwt moved to operator/app.jwt",
			"host host_02 holds its own key (" + enrolledRel + "), which an earlier release does not know.", "ready for an earlier release: "} {
			if !strings.Contains(out, "hostctl rollback: "+line) {
				t.Errorf("stdout %q lacks %q", out, line)
			}
		}
		after := snapshot(t, state)
		for p, content := range before {
			switch p {
			case "shared/app.jwt", "nats/operator.conf", "shared/rotating/":
				continue // re-signed, rendered again, removed
			}
			if at := strings.Replace(p, "shared/rotating/", "operator/rotating/", 1); after[at] != content {
				t.Errorf("%s changed", at)
			}
		}
		if exists(t, state, "shared/app.jwt") || exists(t, state, "shared/rotating") {
			t.Error("a moved file is still in shared/")
		}
		if app, err := jwt.DecodeAccountClaims(strings.TrimSpace(after["operator/app.jwt"])); err != nil || !app.IsClaimRevoked(credsClaims(t, gone)) {
			t.Errorf("the revocation was lost (%v)", err)
		}
		if out := mustRun(t, "rollback", "-env-file="); !strings.Contains(out, "account APP kept (operator/app.jwt)") || !maps.Equal(after, snapshot(t, state)) {
			t.Errorf("a second rollback changed the state or re-signed APP: %q", out)
		}

		url, _ := operatorServer(t, state)
		mustDialAgent(t, url, state, stateFile(t, state, "creds/agent-host_01.creds"))
		mustDialAgent(t, url, state, enrolled)
		expectRefused(t, url, state, gone, "the revoked identity")

		mustRun(t, initArgs(permsFile())...)
		if _, kinds := checkKinds(t); !slices.Equal(kinds, wantKinds) || !exists(t, state, "shared/app.jwt") || !exists(t, state, "shared/"+record) {
			t.Errorf("after the next init check finds %v; want %v and the files forward again", kinds, wantKinds)
		}
	})

	t.Run("cut_off", func(t *testing.T) {
		state, _, _ := start(t)
		mustRun(t, "rollback", "-env-file=")
		want := snapshot(t, state)
		// Stopped after the record moved: app.jwt and the emptied directory are still in shared/, the lock held.
		if err := errors.Join(os.Rename(filepath.Join(state, "operator", "app.jwt"), filepath.Join(state, "shared", "app.jwt")),
			os.Mkdir(filepath.Join(state, "shared", "rotating"), 0o700),
			os.WriteFile(filepath.Join(state, "shared", ".lock.owner"), []byte("host "), 0o600)); err != nil {
			t.Fatal(err)
		}
		if earlierReleaseAccepts(state) == nil {
			t.Error("the earlier release accepts a half-done rollback")
		}
		mustRun(t, "rollback", "-env-file=")
		if got := snapshot(t, state); !maps.Equal(got, want) {
			t.Errorf("paths %q; want an uninterrupted rollback's %q with the same bytes", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
		}
	})
}
