package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/internal/identitystate"
)

const enrolledRel = "shared/enrolled/agent-host_02.jwt"

// enroll gives host_02 a public record for a key made here, as a host that keeps its own key has, and
// returns the .creds only that host would hold.
func enroll(t *testing.T, state string) []byte {
	t.Helper()
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := kp.PublicKey()
	seed, _ := kp.Seed()
	s, err := identitystate.Begin(context.Background(), state, identitystate.Host, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.End(); err != nil {
			t.Error(err)
		}
	}()
	op, _, err := identitystate.Load(state)
	if err != nil {
		t.Fatal(err)
	}
	token, err := op.MintAgentToken("host_02", pub)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveEnrolled(op, "host_02", token); err != nil {
		t.Fatal(err)
	}
	creds, err := jwt.FormatUserConfig(token, seed)
	if err != nil {
		t.Fatal(err)
	}
	return creds
}

// TestEnrolledHost (T8): a host that holds its own key has a public record and no .creds. hostctl keeps it,
// never mints a second identity for it, turns it into a bundle host with rotate, and always revokes the key
// it no longer accepts (AC1, AC6, AC7; §6.5, §6.6; invariants 2, 7).
func TestEnrolledHost(t *testing.T) {
	// start is host_01 with a .creds and host_02 enrolled, registered by the add that keeps its record.
	start := func(t *testing.T) (state string, creds []byte) {
		state = filepath.Join(setup(t), ".hostctl")
		mustRun(t, initArgs(permsFile())...)
		mustRun(t, addArgs("host_01")...)
		creds = enroll(t, state)
		if out := mustRun(t, addArgs("host_02")...); !strings.Contains(out, "host host_02 registered: identity kept ("+enrolledRel+")") {
			t.Errorf("add of an enrolled host printed %q; want its identity kept", out)
		}
		return state, creds
	}
	exists := func(state, rel string) bool {
		_, err := os.Stat(filepath.Join(state, filepath.FromSlash(rel)))
		return err == nil
	}
	expectCheck := func(t *testing.T, want ...string) {
		t.Helper()
		if code, kinds := checkKinds(t); !slices.Equal(kinds, want) || (code == 0) != (len(want) == 0) {
			t.Errorf("check: exit %d %v; want %v", code, kinds, want)
		}
	}
	bundle := bundleArgs("", "host_02")

	t.Run("kept", func(t *testing.T) {
		state, creds := start(t)
		ok := "host host_02 ok: identity " + credsClaims(t, creds).Subject + " (" + enrolledRel + ")\n"
		if out := mustRun(t, "check", "-env-file="); !strings.Contains(out, ok) {
			t.Errorf("check printed %q; want %q", out, ok)
		}
		if code, _, errOut := runTool(t, addArgs("host_02")...); code != 1 || !strings.Contains(errOut, "already exists") {
			t.Errorf("add: exit %d, stderr %q; want it refused", code, errOut)
		}
		mustRun(t, addArgs("-exist-ok", "host_02")...)
		if exists(state, "creds/agent-host_02.creds") {
			t.Error("add minted a second identity for an enrolled host")
		}
		want := "hostctl bundle: host host_02 holds its own key (" + enrolledRel + "): central has no private key to put in a bundle. " +
			"To make it a bundle host, run hostctl rotate host_02 first\n"
		if code, out, errOut := runTool(t, bundle...); code != 1 || out != "" || errOut != want || exists(state, "bundles") {
			t.Errorf("bundle: exit %d, stdout %q, stderr %q; want exit 1, nothing written and %q", code, out, errOut, want)
		}
		for rel, content := range snapshot(t, state) {
			if strings.HasPrefix(rel, "shared/") && credentialPatterns["nkey-seed"].MatchString(content) {
				t.Errorf("%s holds a seed", rel)
			}
		}
	})

	t.Run("rotate_to_bundle_host", func(t *testing.T) {
		state, oldCreds := start(t)
		url, _ := operatorServer(t, state)
		oldConn := mustDialAgent(t, url, state, oldCreds)
		out := mustRun(t, "rotate", "-env-file=", "host_02")
		if exists(state, enrolledRel) || !strings.Contains(out, "host host_02 enrolled record deleted ("+enrolledRel+")") ||
			!strings.Contains(out, "host host_02 has two live identities and no longer holds its own key: ") {
			t.Errorf("rotate printed %q, record left %v; want the record deleted and said so", out, exists(state, enrolledRel))
		}
		newConn := mustDialAgent(t, url, state, stateFile(t, state, "creds/agent-host_02.creds"))
		expectCheck(t, "rotation-pending")
		begin := time.Now()
		mustRun(t, "rotate", "-env-file=", "-finish", "-server", url, "host_02")
		expectRevokedClose(t, oldConn, begin, "the host's own key")
		if err := newConn.Flush(); err != nil {
			t.Errorf("the new identity was disturbed: %v", err)
		}
		expectCheck(t)
	})

	t.Run("remove", func(t *testing.T) {
		state, creds := start(t)
		url, _ := operatorServer(t, state)
		conn := mustDialAgent(t, url, state, creds)
		begin := time.Now()
		mustRun(t, "remove", "-env-file=", "-server", url, "host_02")
		expectRevokedClose(t, conn, begin, "host_02")
		expectRefused(t, url, state, creds, "host_02")
		if hosts := decodeStrict(t, readFile(t, registryPath(state))).Hosts; len(hosts) != 1 || exists(state, enrolledRel) {
			t.Errorf("registry hosts %v, record left %v; want host_02 gone from both", hosts, exists(state, enrolledRel))
		}
		expectCheck(t)
	})

	t.Run("cut_off_rotate", func(t *testing.T) {
		state, oldCreds := start(t)
		record := stateFile(t, state, enrolledRel)
		mustRun(t, "rotate", "-env-file=", "host_02")
		if err := os.WriteFile(filepath.Join(state, filepath.FromSlash(enrolledRel)), record, 0o600); err != nil { // stopped before the delete
			t.Fatal(err)
		}
		expectCheck(t, "rotation-pending")
		url, _ := operatorServer(t, state)
		mustRun(t, "rotate", "-env-file=", "-finish", "-server", url, "host_02")
		if exists(state, enrolledRel) || !loadApp(t, state).IsClaimRevoked(credsClaims(t, oldCreds)) {
			t.Errorf("after -finish the record is left %v; want it deleted and its key revoked", exists(state, enrolledRel))
		}
		expectCheck(t)
	})

	t.Run("conflict", func(t *testing.T) {
		state, ownCreds := start(t)
		otherCreds, _ := mintedAgent(t, state, "host_02")
		if err := os.WriteFile(filepath.Join(state, "creds", "agent-host_02.creds"), otherCreds, 0o600); err != nil {
			t.Fatal(err)
		}
		expectCheck(t, "bad-identity")
		for _, args := range [][]string{addArgs("-exist-ok", "host_02"), {"rotate", "-env-file=", "host_02"}, bundle} {
			if code, _, errOut := runTool(t, args...); code != 1 || !strings.Contains(errOut, "no rotation joins them: run hostctl remove host_02") {
				t.Errorf("%s: exit %d, stderr %q; want 1 naming remove", args[0], code, errOut)
			}
		}
		url, _ := operatorServer(t, state)
		mustRun(t, "remove", "-env-file=", "-server", url, "host_02")
		for who, creds := range map[string][]byte{"the host's own key": ownCreds, "the .creds": otherCreds} {
			expectRefused(t, url, state, creds, who)
		}
		expectCheck(t)
	})
}
