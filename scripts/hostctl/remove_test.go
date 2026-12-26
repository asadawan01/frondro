package main

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/internal/natstest"
)

// TestRemoveClosesLiveConnectionAndRefusesReconnect (T1): remove revokes host_02, persists APP and
// the include, pushes, and the server closes host_02's live connection within 5 s and refuses its
// reconnect, while host_01 stays connected; the state changes only where §6.3 says, and the next
// init finds nothing to do (AC1, AC2, AC5; D6, D7, D9; invariants 2, 9).
func TestRemoveClosesLiveConnectionAndRefusesReconnect(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	twoHosts(t)
	url, _ := operatorServer(t, state)
	creds1, creds2 := stateFile(t, state, "creds/agent-host_01.creds"), stateFile(t, state, "creds/agent-host_02.creds")
	host01, host02 := mustDialAgent(t, url, state, creds1), mustDialAgent(t, url, state, creds2)
	claims2 := credsClaims(t, creds2)
	before := snapshot(t, state)

	start := time.Now()
	out := mustRun(t, "remove", "-env-file=", "-server", url, "host_02")
	t.Logf("host_02 closed %v after remove started", expectRevokedClose(t, host02, start, "host_02"))
	expectRefused(t, url, state, creds2, "host_02")
	if err := host01.Flush(); err != nil || !host01.IsConnected() {
		t.Errorf("host_01 was disturbed: connected %v, flush %v", host01.IsConnected(), err)
	}
	mustDialAgent(t, url, state, creds1).Close()

	after := snapshot(t, state)
	wantKeys := slices.DeleteFunc(slices.Sorted(maps.Keys(before)), func(k string) bool {
		return k == "creds/agent-host_02.creds" || k == "shared/bundled/agent-host_02.jwt" // its public copy goes with it: L2-M5-B11 §6.4
	})
	if got := slices.Sorted(maps.Keys(after)); !slices.Equal(got, wantKeys) {
		t.Errorf("state paths %q; want %q (only agent-host_02's .creds and its public copy gone, no pusher file)", got, wantKeys)
	}
	for k, v := range after {
		if changed := before[k] != v; changed && !slices.Contains([]string{"shared/app.jwt", "nats/operator.conf", "registry/persistence.json"}, k) {
			t.Errorf("%s changed", k)
		}
	}
	app := loadApp(t, state)
	if !app.IsClaimRevoked(claims2) || len(app.Revocations) != 1 {
		t.Errorf("app.jwt revocations %v; want exactly host_02's key %s", app.Revocations, claims2.Subject)
	}
	if preload := parseInclude(t, state)["resolver_preload"].(map[string]any)[app.Subject]; preload != strings.TrimSpace(after["shared/app.jwt"]) {
		t.Error("the include's preload APP is not app.jwt")
	}
	if hosts := decodeStrict(t, readFile(t, registryPath(state))).Hosts; len(hosts) != 1 || hosts[0].HostID != "host_01" {
		t.Errorf("registry hosts %v; want [host_01]", hosts)
	}
	if !strings.Contains(out, claims2.Subject) || !strings.Contains(out, "APP pushed to "+url+" (code 200)") {
		t.Errorf("remove stdout %q lacks the revoked key or the push", out)
	}
	if init := mustRun(t, initArgs(permsFile())...); !strings.Contains(init, "account APP kept") || !strings.Contains(init, "server include kept") {
		t.Errorf("init after remove: %q; want APP and the include kept (no recreate, D7)", init)
	}
	if code, kinds := checkKinds(t); code != 0 {
		t.Errorf("check after remove: exit %d %v; want 0", code, kinds)
	}
}

// TestRemoveRefusals (T4): each refusal exits with its code and leaves the state byte-identical:
// the last host (tracker S5), an unknown host, a non-tls:// or userinfo -server, a bad host id, a
// foreign identity, and an unreachable server (AC1, AC2, AC5; D4, D6, D8; invariant 10).
func TestRemoveRefusals(t *testing.T) {
	root := setup(t)
	closed := closedURL(t)
	closedAddr := strings.TrimPrefix(closed, "tls://") // even a regression must never reach the dev stack's 4222 (D15)
	for _, row := range []struct {
		name     string
		lastHost bool
		prepare  func(t *testing.T, state string)
		args     []string
		code     int
		inErr    string
	}{
		{"last_host", true, nil, []string{"-server", closed, "host_01"}, 1, "last registered host"},
		{"unknown_host", false, nil, []string{"-server", closed, "host_09"}, 1, "not known"},
		{"nats_scheme", false, nil, []string{"-server", "nats://" + closedAddr, "host_02"}, 2, "tls://host:port"},
		{"userinfo", false, nil, []string{"-server", "tls://u:p@" + closedAddr, "host_02"}, 2, "tls://host:port"},
		{"bad_host_id", false, nil, []string{"-server", closed, "Bad.Id"}, 2, "N3"},
		{"foreign_identity", false, func(t *testing.T, state string) {
			foreign := readFile(t, natstest.NewOperator(t).Creds(t, "agent-host_02", nil))
			if err := os.WriteFile(filepath.Join(state, "creds", "agent-host_02.creds"), foreign, 0o600); err != nil {
				t.Fatal(err)
			}
		}, []string{"-server", closed, "host_02"}, 1, "agent signing key"},
		{"unreachable_server", false, nil, []string{"-server", closed, "host_02"}, 1, closed},
	} {
		state := filepath.Join(root, row.name)
		t.Setenv("HOSTCTL_STATE_DIR", state)
		mustRun(t, initArgs(permsFile())...)
		mustRun(t, addArgs("host_01")...)
		if !row.lastHost {
			mustRun(t, addArgs("host_02")...)
		}
		mustRun(t, "pki", "-env-file=")
		if row.prepare != nil {
			row.prepare(t, state)
		}
		before := snapshot(t, state)
		code, _, errOut := runTool(t, append([]string{"remove", "-env-file="}, row.args...)...)
		if code != row.code || !strings.Contains(errOut, row.inErr) {
			t.Errorf("%s: exit %d, stderr %q; want exit %d naming %q", row.name, code, errOut, row.code, row.inErr)
		}
		if !maps.Equal(before, snapshot(t, state)) {
			t.Errorf("%s: a refused remove changed the state", row.name)
		}
	}
}

// TestRemoveCompletesHalfRemovedHost (T5): a host whose key app.jwt already revokes (a remove that
// stopped after the persist) is reported by check, refused by add -exist-ok, and completed by
// re-running remove (AC2; D5, D6, §6.3 failure table).
func TestRemoveCompletesHalfRemovedHost(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	twoHosts(t)
	url, _ := operatorServer(t, state)
	pub := credsClaims(t, stateFile(t, state, "creds/agent-host_02.creds")).Subject
	plantRevocation(t, state, false, pub)

	if code, kinds := checkKinds(t); code != 1 || !slices.Equal(kinds, []string{"revoked-identity"}) {
		t.Errorf("check: exit %d %v; want 1 [revoked-identity]", code, kinds)
	}
	if code, _, errOut := runTool(t, addArgs("-exist-ok", "host_02")...); code != 1 || !strings.Contains(errOut, "hostctl remove host_02") {
		t.Errorf("add -exist-ok of a revoked identity: exit %d, stderr %q; want 1 naming remove", code, errOut)
	}
	out := mustRun(t, "remove", "-env-file=", "-server", url, "host_02")
	if !strings.Contains(out, pub+" already revoked") || !strings.Contains(out, "(code 200)") {
		t.Errorf("remove stdout %q; want the key already revoked and the push", out)
	}
	if code, kinds := checkKinds(t); code != 0 {
		t.Errorf("check after the re-run: exit %d %v; want 0", code, kinds)
	}
}
