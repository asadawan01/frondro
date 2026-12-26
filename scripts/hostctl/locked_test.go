package main

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/internal/identitystate"
)

// TestConcurrentRemoves (T6): two removes started together both succeed, and both hosts are revoked in
// app.jwt, in the include and on the server, whichever pushed last (AC4; invariant 7).
func TestConcurrentRemoves(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	twoHosts(t)
	mustRun(t, addArgs("host_03")...)
	url, _ := operatorServer(t, state)
	host01 := mustDialAgent(t, url, state, stateFile(t, state, "creds/agent-host_01.creds"))
	hosts := []string{"host_02", "host_03"}
	creds, conns := map[string][]byte{}, map[string]*agentConn{}
	for _, h := range hosts {
		creds[h] = stateFile(t, state, "creds/agent-"+h+".creds")
		conns[h] = mustDialAgent(t, url, state, creds[h])
	}

	type result struct {
		host, errOut string
		code         int
	}
	results := make(chan result, len(hosts))
	for _, h := range hosts {
		go func() { // no t.Fatal here: the results are judged on the test's own goroutine
			code, _, errOut := runTool(t, "remove", "-env-file=", "-server", url, h)
			results <- result{h, errOut, code}
		}()
	}
	for range hosts {
		if r := <-results; r.code != 0 {
			t.Errorf("remove %s: exit %d, stderr %q; want 0", r.host, r.code, r.errOut)
		}
	}
	app := loadApp(t, state)
	if preload := parseInclude(t, state)["resolver_preload"].(map[string]any)[app.Subject]; preload != strings.TrimSpace(string(stateFile(t, state, "shared/app.jwt"))) {
		t.Error("the include's preload APP is not app.jwt")
	}
	for _, h := range hosts {
		if !app.IsClaimRevoked(credsClaims(t, creds[h])) {
			t.Errorf("app.jwt lost the revocation of %s", h)
		}
		expectRevokedClose(t, conns[h], time.Now(), h)
		expectRefused(t, url, state, creds[h], h)
	}
	if err := host01.Flush(); err != nil || !host01.IsConnected() {
		t.Errorf("host_01 was disturbed: connected %v, flush %v", host01.IsConnected(), err)
	}
	if hosts := decodeStrict(t, readFile(t, registryPath(state))).Hosts; len(hosts) != 1 || hosts[0].HostID != "host_01" {
		t.Errorf("registry hosts %v; want [host_01]", hosts)
	}
}

// TestLockedStateGivesUp (T7): while the lock stays held, each changing command gives up, says who holds it
// and what to do, and changes nothing; the two that only read still work (AC5; invariant 5).
func TestLockedStateGivesUp(t *testing.T) {
	_, state, envFile := bundleHost(t)
	mustRun(t, addArgs("host_02")...)
	limit := lockLimit
	lockLimit = 200 * time.Millisecond
	t.Cleanup(func() { lockLimit = limit })
	changing := [][]string{initArgs(permsFile()), addArgs("host_04"), {"remove", "-env-file=", "-server", closedURL(t), "host_02"},
		{"rotate", "-env-file=", "host_02"}, {"rollback", "-env-file="}}
	owner := filepath.Join(state, "shared", ".lock.owner")
	plant := func(t *testing.T) {
		if err := os.WriteFile(owner, []byte("issuer 00000000-0000-4000-8000-000000000000"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Remove(owner) })
	}
	givesUp := func(t *testing.T, text string) {
		for _, args := range changing {
			code, out, errOut := runTool(t, args...)
			if want := "hostctl " + args[0] + ": " + text + "\n"; code != 1 || out != "" || errOut != want {
				t.Errorf("%s: exit %d, stdout %q, stderr %q; want exit 1 and %q", args[0], code, out, errOut, want)
			}
		}
	}

	t.Run("issuer_leftover", func(t *testing.T) {
		plant(t)
		before := snapshot(t, state)
		givesUp(t, "the identity state is locked by the issuer and stayed locked for 200ms; nothing was changed. "+
			"If the issuer is running, try again. If it stopped, start it again, or run make issuer-unlock: it clears its own lock")
		if !maps.Equal(before, snapshot(t, state)) {
			t.Error("a command that gave up changed the state")
		}
	})
	t.Run("running_hostctl", func(t *testing.T) {
		before := snapshot(t, state)
		s, err := identitystate.Begin(context.Background(), state, identitystate.Host, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		givesUp(t, "the identity state is locked by another hostctl command and stayed locked for 200ms; nothing was changed. "+
			"Wait for that command to end, then try again")
		if err := s.End(); err != nil { // before the snapshot, which reads .lock
			t.Fatal(err)
		}
		if !maps.Equal(before, snapshot(t, state)) {
			t.Error("a command that gave up changed the state")
		}
	})
	t.Run("readers_need_no_lock", func(t *testing.T) {
		plant(t)
		before := string(readFile(t, owner))
		mustRun(t, bundleArgs(envFile, "host_03")...)
		// The registry seed's host_01 has no identity here, so check has one finding; it must still run to its end.
		if code, out, _ := runTool(t, "check", "-env-file="); code != 1 || !strings.Contains(out, "host host_03 ok: ") || !strings.Contains(out, "1 inconsistencies") {
			t.Errorf("check beside a held lock: exit %d, stdout %q; want its full report", code, out)
		}
		if string(readFile(t, owner)) != before {
			t.Error("a reading command touched the owner file")
		}
	})
}
