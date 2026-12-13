package main

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
)

func totalConnections(t *testing.T, s *server.Server) uint64 {
	t.Helper()
	v, err := s.Varz(nil)
	if err != nil {
		t.Fatal(err)
	}
	return v.TotalConnections
}

// TestRotateTwoStep (T2): plain rotate leaves APP and the include untouched, opens no connection,
// and leaves old and new identities both live (check: rotation-pending); -finish revokes only the
// old key, the old connection closes within 5 s and is refused, the new one and host_01 stay
// connected, and check passes (AC1, AC3, AC4; tracker S8, D1-D3, D16; invariants 7, 9).
func TestRotateTwoStep(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	twoHosts(t)
	url, srv := operatorServer(t, state)
	creds1, oldCreds := stateFile(t, state, "creds/agent-host_01.creds"), stateFile(t, state, "creds/agent-host_02.creds")
	host01, oldConn := mustDialAgent(t, url, state, creds1), mustDialAgent(t, url, state, oldCreds)
	oldClaims := credsClaims(t, oldCreds)
	oldToken, _ := jwt.ParseDecoratedJWT(oldCreds)
	appBefore, includeBefore := stateFile(t, state, "operator/app.jwt"), stateFile(t, state, "nats/operator.conf")
	connsBefore := totalConnections(t, srv)

	mustRun(t, "rotate", "-env-file=", "host_02")
	if !bytes.Equal(appBefore, stateFile(t, state, "operator/app.jwt")) || !bytes.Equal(includeBefore, stateFile(t, state, "nats/operator.conf")) {
		t.Error("plain rotate changed app.jwt or the include")
	}
	if n := totalConnections(t, srv); n != connsBefore {
		t.Errorf("plain rotate opened %d connection(s); want none", n-connsBefore)
	}
	if rec := strings.TrimSpace(string(stateFile(t, state, "operator/rotating/agent-host_02.jwt"))); rec != oldToken {
		t.Error("the rotation record is not the previous identity's JWT")
	}
	newCreds := stateFile(t, state, "creds/agent-host_02.creds")
	newClaims := credsClaims(t, newCreds)
	if newClaims.Subject == oldClaims.Subject || !slices.Equal([]string(newClaims.Tags), []string{"host:host_02"}) {
		t.Errorf("new identity %s tags %v; want a fresh key tagged host:host_02", newClaims.Subject, newClaims.Tags)
	}
	if err := oldConn.Flush(); err != nil {
		t.Errorf("the old identity was disturbed by plain rotate: %v", err)
	}
	newConn := mustDialAgent(t, url, state, newCreds)
	if code, kinds := checkKinds(t); code != 1 || !slices.Equal(kinds, []string{"rotation-pending"}) {
		t.Errorf("check mid-rotation: exit %d %v; want 1 [rotation-pending]", code, kinds)
	}

	start := time.Now()
	mustRun(t, "rotate", "-env-file=", "-finish", "-server", url, "host_02")
	t.Logf("the old host_02 identity closed %v after rotate -finish started", expectRevokedClose(t, oldConn, start, "old host_02"))
	expectRefused(t, url, state, oldCreds, "old host_02")
	for who, c := range map[string]*agentConn{"new host_02": newConn, "host_01": host01} {
		if err := c.Flush(); err != nil || !c.IsConnected() {
			t.Errorf("%s was disturbed by -finish: connected %v, flush %v", who, c.IsConnected(), err)
		}
	}
	if _, err := os.Stat(filepath.Join(state, "operator", "rotating", "agent-host_02.jwt")); !os.IsNotExist(err) {
		t.Errorf("the rotation record survived -finish (err %v)", err)
	}
	if app := loadApp(t, state); !slices.Equal(slices.Collect(maps.Keys(app.Revocations)), []string{oldClaims.Subject}) {
		t.Errorf("app.jwt revokes %v; want only the old key %s", app.Revocations, oldClaims.Subject)
	}
	if code, kinds := checkKinds(t); code != 0 {
		t.Errorf("check after -finish: exit %d %v; want 0", code, kinds)
	}
}

// TestRotateRefusalsAndResume (T6): rotate refuses an unregistered host, a revoked identity and a
// second pending rotation; -finish refuses with none pending and with an interrupted first step,
// which a plain rotate then resumes; every refusal leaves the state unchanged (AC3; §6.3).
func TestRotateRefusalsAndResume(t *testing.T) {
	root := setup(t)
	closed := closedURL(t)
	host02 := func(t *testing.T, state string) (string, string) {
		creds := stateFile(t, state, "creds/agent-host_02.creds")
		token, _ := jwt.ParseDecoratedJWT(creds)
		return credsClaims(t, creds).Subject, token
	}
	for _, row := range []struct {
		name    string
		prepare func(t *testing.T, state string)
		args    []string
		inErr   string
	}{
		{"unregistered", nil, []string{"host_03"}, "not registered"},
		{"revoked", func(t *testing.T, state string) {
			pub, _ := host02(t, state)
			plantRevocation(t, state, false, pub)
		}, []string{"host_02"}, "is revoked"},
		{"other_record_pending", func(t *testing.T, state string) {
			_, token := mintedAgent(t, state, "host_02")
			writeRecord(t, state, "host_02", token)
		}, []string{"host_02"}, "rotate -finish host_02"},
		{"finish_none_pending", nil, []string{"-finish", "-server", closed, "host_02"}, "no rotation of host_02 pending"},
		{"finish_first_step_incomplete", func(t *testing.T, state string) {
			_, token := host02(t, state)
			writeRecord(t, state, "host_02", token)
		}, []string{"-finish", "-server", closed, "host_02"}, "first step did not complete"},
	} {
		state := filepath.Join(root, row.name)
		t.Setenv("HOSTCTL_STATE_DIR", state)
		twoHosts(t)
		if row.prepare != nil {
			row.prepare(t, state)
		}
		before := snapshot(t, state)
		code, _, errOut := runTool(t, append([]string{"rotate", "-env-file="}, row.args...)...)
		if code != 1 || !strings.Contains(errOut, row.inErr) {
			t.Errorf("%s: exit %d, stderr %q; want 1 naming %q", row.name, code, errOut, row.inErr)
		}
		if !maps.Equal(before, snapshot(t, state)) {
			t.Errorf("%s: a refused rotate changed the state", row.name)
		}
	}

	// The last row's state is an interrupted first step (record = current identity): plain rotate
	// resumes it at the mint.
	state := filepath.Join(root, "finish_first_step_incomplete")
	t.Setenv("HOSTCTL_STATE_DIR", state)
	oldPub, _ := host02(t, state)
	mustRun(t, "rotate", "-env-file=", "host_02")
	newPub, _ := host02(t, state)
	rec, err := jwt.DecodeUserClaims(strings.TrimSpace(string(stateFile(t, state, "operator/rotating/agent-host_02.jwt"))))
	if err != nil || newPub == oldPub || rec.Subject != oldPub {
		t.Errorf("resume: new key %s, record %v (err %v); want a fresh key and the record kept at %s", newPub, rec, err, oldPub)
	}
}

// TestRemoveDuringRotation (T7): remove in the middle of a rotation revokes both identities, closes
// both connections within 5 s, and deletes the .creds, the record and the registry entry (AC2,
// AC3; §6.3 remove step 4).
func TestRemoveDuringRotation(t *testing.T) {
	root := setup(t)
	state := filepath.Join(root, ".hostctl")
	twoHosts(t)
	url, _ := operatorServer(t, state)
	oldCreds := stateFile(t, state, "creds/agent-host_02.creds")
	oldConn := mustDialAgent(t, url, state, oldCreds)
	mustRun(t, "rotate", "-env-file=", "host_02")
	newCreds := stateFile(t, state, "creds/agent-host_02.creds")
	newConn := mustDialAgent(t, url, state, newCreds)

	start := time.Now()
	mustRun(t, "remove", "-env-file=", "-server", url, "host_02")
	expectRevokedClose(t, oldConn, start, "old host_02")
	expectRevokedClose(t, newConn, start, "new host_02")
	app := loadApp(t, state)
	for _, creds := range [][]byte{oldCreds, newCreds} {
		if !app.IsClaimRevoked(credsClaims(t, creds)) {
			t.Errorf("app.jwt does not revoke %s", credsClaims(t, creds).Subject)
		}
	}
	for _, rel := range []string{"creds/agent-host_02.creds", "operator/rotating/agent-host_02.jwt"} {
		if _, err := os.Stat(filepath.Join(state, filepath.FromSlash(rel))); !os.IsNotExist(err) {
			t.Errorf("%s survived remove (err %v)", rel, err)
		}
	}
	if hosts := decodeStrict(t, readFile(t, registryPath(state))).Hosts; len(hosts) != 1 || hosts[0].HostID != "host_01" {
		t.Errorf("registry hosts %v; want [host_01]", hosts)
	}
	if code, kinds := checkKinds(t); code != 0 {
		t.Errorf("check after remove: exit %d %v; want 0", code, kinds)
	}
}
