package api

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer/server"
	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/internal/identitystate/statetest"
	"github.com/asadawan01/frondro/internal/natstest"
	"github.com/asadawan01/frondro/packages/logging"
)

const (
	hostsPath      = "/api/v1/admin/hosts"
	hostTestSecret = "ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100" //nolint:gosec // G101: made up for the tests
)

// hostLogs collects the lines of servers that run beside the test.
type hostLogs struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *hostLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *hostLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func (l *hostLogs) records(msg string) []map[string]any {
	return logRecords(bytes.NewBufferString(l.String()), msg)
}

// hostKit is the backend's two host surfaces over one issuer client, on a central server that remote hosts
// can reach; its log is at debug level.
type hostKit struct {
	t       *testing.T
	fixture *authFixture
	central *enrollment.Central
	pki     natstest.PKI // the listener's certificate and the CA
	logs    *hostLogs
	// installDir is what the enrollment listener offers for download; empty, nothing.
	installDir string
}

func newHostKit(t *testing.T, client *issuer.Client) *hostKit {
	t.Helper()
	k := &hostKit{t: t, fixture: newAuthFixture(t, authz.AllowAuthenticated()), pki: natstest.NewPKI(t), logs: &hostLogs{}}
	var err error
	k.central, err = enrollment.Load(enrollment.Options{CertFile: k.pki.CertFile, KeyFile: k.pki.KeyFile, NATSCertFile: k.pki.CertFile,
		CAFile: k.pki.CAFile, Heartbeat: 10 * time.Second, LogLevel: slog.LevelInfo})
	if err != nil {
		t.Fatal(err)
	}
	k.central.Problem = "" // the tests have only loopback; TestEnrollmentConfig covers how it is decided
	k.fixture.deps.Logger = logging.New(k.logs, slog.LevelDebug)
	k.fixture.deps.Issuer, k.fixture.deps.Enrollment = client, k.central
	return k
}

// admin sends one request with the admin session through the real route table.
func (k *hostKit) admin(method, path, body string) (int, string) {
	k.t.Helper()
	res, got := serve(NewHandler(k.fixture.deps), method, path, jsonType(body), body, sessionFor(k.t, k.fixture.sessions, "admin"))
	return res.StatusCode, strings.TrimSpace(got)
}

// mustAdmin requires status and decodes the answer.
func (k *hostKit) mustAdmin(method, path, body string, status int) map[string]any {
	k.t.Helper()
	got, text := k.admin(method, path, body)
	if got != status {
		k.t.Fatalf("%s %s: %d %s; want %d", method, path, got, text, status)
	}
	return decodeObject(k.t, text)
}

func (k *hostKit) deps() EnrollDeps {
	return EnrollDeps{Logger: k.fixture.deps.Logger, Issuer: k.fixture.deps.Issuer, Enrollment: k.central, InstallDir: k.installDir}
}

// listen serves the enrollment listener as the binary does and returns its address.
func (k *hostKit) listen() string {
	k.t.Helper()
	return k.listenWith(NewEnrollHandler(k.deps()), 0)
}

// listenWith is listen for another handler, and with another ReadTimeout when it is not 0.
func (k *hostKit) listenWith(h http.Handler, readTimeout time.Duration) string {
	k.t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		k.t.Fatal(err)
	}
	srv := NewEnrollServer(h, k.central, k.fixture.deps.Logger)
	if readTimeout != 0 {
		srv.ReadTimeout = readTimeout
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.ServeTLS(LimitConnections(ln, EnrollMaxConnections), "", "")
	}()
	k.t.Cleanup(func() { _ = srv.Close(); <-done })
	return ln.Addr().String()
}

// pinnedClient knows the listener by its pin alone, as a new host does.
func pinnedClient(pin string) *http.Client {
	return &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		InsecureSkipVerify: true, //nolint:gosec // G402: the pin replaces the check, as in the install command
		VerifyConnection: func(s tls.ConnectionState) error {
			if got := pinOfCert(s.PeerCertificates[0]); got != pin {
				return fmt.Errorf("the pin is %s; want %s", got, pin)
			}
			return nil
		},
	}}}
}

func decodeObject(t *testing.T, text string) map[string]any {
	t.Helper()
	out := map[string]any{}
	if text != "" && json.Unmarshal([]byte(text), &out) != nil {
		t.Fatalf("not a JSON object: %s", text)
	}
	return out
}

func issuerSecret(t *testing.T) issuer.Secret {
	t.Helper()
	secret, err := issuer.NewSecret(hostTestSecret)
	if err != nil {
		t.Fatal(err)
	}
	return secret
}

// clientOf is a client of an issuer that handler plays.
func clientOf(t *testing.T, handler http.Handler) *issuer.Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return clientAt(t, srv.URL)
}

func clientAt(t *testing.T, url string) *issuer.Client {
	t.Helper()
	c, err := issuer.New(url, issuerSecret(t))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// noIssuer is a client of an address where nothing listens.
func noIssuer(t *testing.T) *issuer.Client {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return clientAt(t, "http://"+ln.Addr().String())
}

// realIssuer is the issuer's own handler on a state directory with the given hosts.
func realIssuer(t *testing.T, state, natsURL, caFile string, multihost bool, logs io.Writer) *issuer.Client {
	t.Helper()
	target, err := identitystate.NewPushTarget(natsURL, caFile)
	if err != nil {
		t.Fatal(err)
	}
	seed, err := os.ReadFile(filepath.Join(state, "operator", "agent-signer.nk")) //nolint:gosec // G304: made by statetest
	if err != nil {
		t.Fatal(err)
	}
	seedFile := filepath.Join(t.TempDir(), "agent-signer.nk")
	if err := os.WriteFile(seedFile, seed, 0o600); err != nil { //nolint:gosec // G703: both paths are under t.TempDir()
		t.Fatal(err)
	}
	return clientOf(t, server.New(server.Config{StateDir: state, OperatorSigningKeyFile: filepath.Join(state, "issuer", "operator-signing.nk"),
		AgentSigningKeyFile: seedFile, SystemCredsFile: filepath.Join(state, "issuer", "system.creds"), Target: target, TokenTTL: time.Hour,
		Multihost: multihost, Secret: issuerSecret(t), Log: logging.New(logs, slog.LevelDebug)}).Handler())
}

// newKeyPair is a host's own key: its public key and its seed.
func newKeyPair(t *testing.T) (public, seed string) {
	t.Helper()
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	public, err = kp.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := kp.Seed()
	if err != nil {
		t.Fatal(err)
	}
	return public, string(raw)
}

// TestHostManagementLifecycle (T1): a host is added, enrolled over the real listener, rotated and removed
// through the two surfaces, on the real issuer and a real NATS server. No log line of either service holds a
// secret, and every action wrote one line that the request ID joins with the issuer's (AC1, AC2, AC4).
func TestHostManagementLifecycle(t *testing.T) {
	state, natsPKI := statetest.New(t, "host_01"), natstest.NewPKI(t)
	nc := statetest.Serve(t, state, statetest.Options{PKI: natsPKI})
	backendCreds, err := os.ReadFile(filepath.Join(state, "creds", "backend.creds")) //nolint:gosec // G304: made by statetest
	if err != nil {
		t.Fatal(err)
	}
	connect := func(creds []byte) error { // an APP client also loads the account, which a revocation needs
		conn, err := nats.Connect(nc.URL, nats.UserCredentialBytes(creds), nats.RootCAs(natsPKI.CAFile), nats.NoReconnect())
		if err == nil {
			t.Cleanup(conn.Close)
		}
		return err
	}
	if err := connect(backendCreds); err != nil {
		t.Fatal(err)
	}
	issuerLogs := &hostLogs{}
	k := newHostKit(t, realIssuer(t, state, nc.URL, natsPKI.CAFile, false, issuerLogs))
	addr := k.listen()
	secrets := map[string]string{"the shared secret": hostTestSecret}
	listed := func() (enrollment map[string]any, hosts string) {
		t.Helper()
		_, text := k.admin(http.MethodGet, hostsPath, "")
		for what, secret := range secrets {
			if strings.Contains(text, secret) {
				t.Errorf("the list holds %s", what)
			}
		}
		out := decodeObject(t, text)
		if out["tokenTtlSeconds"] != float64(3600) || out["version"] != float64(1) {
			t.Errorf("the list is %s; want version 1 and a TTL of 3600 s", text)
		}
		enrollment, _ = out["enrollment"].(map[string]any)
		return enrollment, text
	}

	made := k.mustAdmin(http.MethodPost, hostsPath, `{"hostId":"host_07","name":"Web 7","description":"small"}`, http.StatusCreated)
	first := fmt.Sprint(made["secret"])
	secrets["the first token"] = first
	if made["kind"] != "enroll" || made["expiresAt"] == nil || !strings.HasPrefix(first, issuer.TokenPrefix) {
		t.Errorf("create answered the fields %v; want an enroll token with its end", slices.Sorted(maps.Keys(made)))
	}
	central, hosts := listed()
	if !strings.Contains(hosts, `"hostId":"host_07","name":"Web 7","description":"small","state":"pending","holdsOwnKey":false,"protected":"","identityIssuedAt":null,"token":{"kind":"enroll"`) {
		t.Errorf("the list is %s; want host_07 pending with its token", hosts)
	}
	if want := map[string]any{"url": "https://127.0.0.1:8443", "pin": k.central.Pin, "problem": ""}; !maps.Equal(central, want) {
		t.Errorf("enrollment is %v; want %v", central, want)
	}

	caFile, err := os.ReadFile(k.pki.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	peer := pinnedClient(fmt.Sprint(central["pin"]))
	enroll := func(token string) (int, map[string]any, string) {
		t.Helper()
		public, seed := newKeyPair(t)
		secrets[fmt.Sprintf("public key %d", len(secrets))], secrets[fmt.Sprintf("seed %d", len(secrets))] = public, seed
		resp, err := peer.Post("https://"+addr+enrollPath, "application/json", strings.NewReader(fmt.Sprintf(`{"token":%q,"publicKey":%q}`, token, public)))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, decodeObject(t, string(body)), seed
	}
	mustEnroll := func(token, kind string) {
		t.Helper()
		status, got, seed := enroll(token)
		userJWT := fmt.Sprint(got["jwt"])
		secrets["the JWT of "+kind] = userJWT
		settings, _ := got["settings"].(map[string]any)
		if status != http.StatusOK || got["hostId"] != "host_07" || got["kind"] != kind || got["caCrt"] != string(caFile) || len(got) != 6 ||
			!maps.Equal(settings, map[string]any{"natsUrl": "tls://127.0.0.1:4222", "natsTlsServerName": "127.0.0.1", "agentHeartbeatInterval": "10s", "logLevel": "info"}) {
			t.Fatalf("enroll (%s): %d with the fields %v, settings %v; want §6.3's answer", kind, status, slices.Sorted(maps.Keys(got)), settings)
		}
		creds, err := jwt.FormatUserConfig(userJWT, []byte(seed))
		if err != nil {
			t.Fatal(err)
		}
		if err := connect(creds); err != nil {
			t.Errorf("enroll (%s): NATS refuses the identity: %v", kind, err)
		}
	}
	mustEnroll(first, "enroll")
	if status, got, _ := enroll(first); status != http.StatusForbidden || got["error"] != codeTokenRefused {
		t.Errorf("the used token: %d %v; want 403 %s", status, got["error"], codeTokenRefused)
	}
	host := hostsPath + "/host_07"
	k.mustAdmin(http.MethodPatch, host, `{"name":"Web seven","description":""}`, http.StatusOK)
	rotated := k.mustAdmin(http.MethodPost, host+"/token", `{"restartRotation":false}`, http.StatusCreated)
	second := fmt.Sprint(rotated["secret"])
	secrets["the second token"] = second
	if rotated["kind"] != "rotate" || rotated["hostId"] != "host_07" {
		t.Errorf("new token answered kind %v for %v; want a rotate token for host_07", rotated["kind"], rotated["hostId"])
	}
	mustEnroll(second, "rotate")
	if _, hosts := listed(); !strings.Contains(hosts, `"name":"Web seven","description":"","state":"rotation_waiting","holdsOwnKey":true`) {
		t.Errorf("the list is %s; want host_07 with a waiting rotation", hosts)
	}
	finished := k.mustAdmin(http.MethodPost, host+"/finish", "", http.StatusOK)
	if view, _ := finished["host"].(map[string]any); view["state"] != "active" || finished["retiredFile"] != "" {
		t.Errorf("finish answered %v; want an active host and no retired file", finished)
	}
	if got := k.mustAdmin(http.MethodDelete, host, "", http.StatusOK); !maps.Equal(got, map[string]any{"version": float64(1), "retiredFile": ""}) {
		t.Errorf("remove answered %v", got)
	}
	if got := k.mustAdmin(http.MethodDelete, host, "", http.StatusNotFound); got["error"] != "not_found" {
		t.Errorf("a second remove answered %v; want not_found", got)
	}

	keyPEM, err := os.ReadFile(k.pki.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	secrets["the listener's key"] = strings.Split(string(keyPEM), "\n")[1]
	for what, secret := range secrets {
		if len(secret) < 40 || strings.Contains(k.logs.String()+issuerLogs.String(), secret) {
			t.Errorf("a log line holds %s, or the test did not record it", what)
		}
	}
	admin, remote := " user_id=admin", " remote_addr=127.0.0.1"
	want := []string{"create" + admin + " host_07 ok", "redeem" + remote + " host_07 ok enroll", "redeem" + remote + " refused token_refused",
		"edit" + admin + " host_07 ok", "new_token" + admin + " host_07 ok rotate", "redeem" + remote + " host_07 ok rotate",
		"finish" + admin + " host_07 ok", "remove" + admin + " host_07 ok", "remove" + admin + " host_07 refused not_found"}
	var got, ours, theirs []string
	for _, line := range k.logs.records("host management") {
		text := fmt.Sprint(line["op"])
		for _, key := range []string{"user_id", "remote_addr"} {
			if v, ok := line[key]; ok {
				text += fmt.Sprintf(" %s=%v", key, v)
			}
		}
		for _, key := range []string{"host_id", "outcome", "code", "kind"} {
			if v, ok := line[key]; ok {
				text += fmt.Sprintf(" %v", v)
			}
		}
		got, ours = append(got, text), append(ours, fmt.Sprintf("%v %v", line["op"], line["request_id"]))
	}
	for _, line := range issuerLogs.records("host operation") {
		theirs = append(theirs, fmt.Sprintf("%v %v", line["op"], line["request_id"]))
	}
	if !slices.Equal(got, want) {
		t.Errorf("the action lines are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if !slices.Equal(ours, theirs) {
		t.Errorf("our operations and request IDs are %v, the issuer's %v; want the same", ours, theirs)
	}
}

// TestFailedPushIsRetried (spec L2-M5-W24, T1): a Finish or a Remove that the NATS server did not take is still
// offered by a new list, and the same request completes it once the server is set up again. In between, a new
// token cannot revoke the only identity that a begun Finish has left (AC1 and D33 there).
func TestFailedPushIsRetried(t *testing.T) {
	const host, id = hostsPath + "/host_07", "host_07"
	for _, op := range []struct{ name, method, path, state, actions, rotation string }{
		{"finish", http.MethodPost, host + "/finish", "rotation_waiting", `["edit","finish","remove"]`, `{"restartedAt":null,"previousRevoked":true}`},
		{"remove", http.MethodDelete, host, "removal_interrupted", `["remove"]`, `null`},
	} {
		t.Run(op.name, func(t *testing.T) {
			state, natsPKI := statetest.New(t, "host_01", id), natstest.NewPKI(t)
			nc := statetest.Serve(t, state, statetest.Options{PKI: natsPKI, WithoutSigningKey: true})
			connect := func(creds []byte) error {
				conn, err := nats.Connect(nc.URL, nats.UserCredentialBytes(creds), nats.RootCAs(natsPKI.CAFile), nats.NoReconnect())
				if err == nil {
					t.Cleanup(conn.Close)
				}
				return err
			}
			credsOf := func(name string) []byte {
				t.Helper()
				data, err := os.ReadFile(filepath.Join(state, "creds", name+".creds")) //nolint:gosec // G304: made by statetest
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			loadAccount := func() { // a revocation needs an APP client
				t.Helper()
				if err := connect(credsOf("backend")); err != nil {
					t.Fatal(err)
				}
			}
			loadAccount()
			k := newHostKit(t, realIssuer(t, state, nc.URL, natsPKI.CAFile, false, io.Discard))
			listed := func() (view map[string]any, text string) {
				t.Helper()
				hosts, _ := k.mustAdmin(http.MethodGet, hostsPath, "", http.StatusOK)["hosts"].([]any)
				for _, h := range hosts {
					if h, _ := h.(map[string]any); h["hostId"] == id {
						view = h
					}
				}
				out, err := json.Marshal(view)
				if err != nil {
					t.Fatal(err)
				}
				return view, string(out)
			}
			previous, newer := credsOf("agent-"+id), []byte(nil)
			if op.name == "finish" {
				token := fmt.Sprint(k.mustAdmin(http.MethodPost, host+"/token", `{"restartRotation":false}`, http.StatusCreated)["secret"])
				public, seed := newKeyPair(t)
				redeemed, err := k.fixture.deps.Issuer.Redeem(t.Context(), token, public)
				if err != nil {
					t.Fatal(err)
				}
				if newer, err = jwt.FormatUserConfig(redeemed.JWT, []byte(seed)); err != nil {
					t.Fatal(err)
				}
			}

			failed := k.mustAdmin(op.method, op.path, "", http.StatusServiceUnavailable)
			if failed["error"] != "not_applied" || failed["changed"] != true || !strings.Contains(fmt.Sprint(failed["message"]), "Run make down, then make up, then repeat this") {
				t.Errorf("the failed push answered %v; want not_applied, changed, with the remedy", failed)
			}
			stillOffered := func() string {
				t.Helper()
				view, text := listed()
				actions, _ := json.Marshal(view["actions"])
				var rotation any
				if err := json.Unmarshal([]byte(op.rotation), &rotation); err != nil {
					t.Fatal(err)
				}
				if view["state"] != op.state || string(actions) != op.actions || !reflect.DeepEqual(view["rotation"], rotation) {
					t.Errorf("the list has %s; want %s with %s and the rotation %s", text, op.state, op.actions, op.rotation)
				}
				return text
			}
			before := stillOffered()
			if op.name == "finish" {
				if got := k.mustAdmin(http.MethodPost, host+"/token", `{"restartRotation":true}`, http.StatusConflict); got["error"] != "not_allowed" || got["changed"] != false {
					t.Errorf("a restart of a rotation that is being finished answered %v; want not_allowed and no change", got)
				}
				if after := stillOffered(); after != before {
					t.Errorf("the refused restart changed the host from %s to %s", before, after)
				}
			}

			nc = nc.Recreate(t, state, statetest.Options{PKI: natsPKI}) // make down, make up
			loadAccount()
			k.fixture.deps.Issuer = realIssuer(t, state, nc.URL, natsPKI.CAFile, false, io.Discard)
			done := k.mustAdmin(op.method, op.path, "", http.StatusOK)
			if done["retiredFile"] != "creds/agent-host_07.creds" {
				t.Errorf("the retired file is %v; want the bundle's", done["retiredFile"])
			}
			if connect(previous) == nil {
				t.Error("NATS still accepts the revoked identity")
			}
			view, text := listed()
			if op.name == "remove" {
				if again := k.mustAdmin(op.method, op.path, "", http.StatusNotFound); view != nil || again["error"] != "not_found" {
					t.Errorf("after the removal the list has %s and a repeat answers %v", text, again)
				}
				return
			}
			if rotation, there := view["rotation"]; view["state"] != "active" || !there || rotation != nil || !reflect.DeepEqual(done["host"], view) {
				t.Errorf("finish answered %v and the list has %s; want both active, without a rotation", done["host"], text)
			}
			if err := connect(newer); err != nil {
				t.Errorf("NATS refuses the new identity: %v", err)
			}
		})
	}
}

// heartbeats plays the backend's record of one agent.
type heartbeats map[string]agents.Liveness

func (h heartbeats) Get(hostID string) (agents.Liveness, bool) {
	rec, ok := h[hostID]
	return rec, ok
}

// TestRotationSignal (spec L2-M5-W24, T2): a host has restarted only when a new session replaced another one
// after its identity was issued. Whatever else the backend saw, or missed, leaves restartedAt null (AC2, D2).
func TestRotationSignal(t *testing.T) {
	issued := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	session := func(first, last time.Duration) agents.Session { // seconds after the issue
		return agents.Session{ID: "a session", FirstReceivedAt: issued.Add(first * time.Second), LastReceivedAt: issued.Add(last * time.Second)}
	}
	seen := func(sessions ...agents.Session) AgentRecords {
		return heartbeats{"host_03": agents.Liveness{HostID: "host_03", Sessions: sessions}}
	}
	const none = `{"restartedAt":null,"previousRevoked":false}`
	for _, r := range []struct {
		name    string
		state   string // rotation_waiting when empty
		records AgentRecords
		want    string
	}{
		{"no source of records", "", nil, none},
		{"no record", "", heartbeats{}, none},
		{"one new session: the backend restarted", "", seen(session(30, 90)), none},
		{"old, then new", "", seen(session(30, 90), session(-600, 20)), `{"restartedAt":"2026-12-25T10:00:30Z","previousRevoked":false}`},
		{"both before the issue", "", seen(session(-60, 90), session(-600, -70)), none},
		{"new within the issue's second", "", seen(session(1, 90), session(-600, 0)), none},
		{"two agents at once", "", seen(session(30, 90), session(-600, 85)), none},
		{"no rotation", "active", seen(session(30, 90), session(-600, 20)), `null`},
	} {
		host := fmt.Sprintf(`{"host_id":"host_03","name":"n","description":"","state":%q,"holds_own_key":true,"protected":"","identity_issued_at":"2026-12-25T10:00:00Z","actions":["edit"],"cli_hint":"","previous_revoked":false}`,
			cmp.Or(r.state, "rotation_waiting"))
		k := newHostKit(t, clientOf(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPatch {
				_, _ = io.WriteString(w, `{"host":`+host+`}`)
				return
			}
			_, _ = io.WriteString(w, `{"hosts":[`+host+`],"token_ttl_seconds":3600}`)
		})))
		k.fixture.deps.AgentRecords = r.records
		for _, call := range []struct{ method, path, body string }{{http.MethodGet, "", ""}, {http.MethodPatch, "/host_03", `{"name":"n","description":""}`}} {
			if status, text := k.admin(call.method, hostsPath+call.path, call.body); status != http.StatusOK || !strings.Contains(text, `"rotation":`+r.want+`}`) {
				t.Errorf("%s: %s: %d %s; want the rotation %s", r.name, call.method, status, text, r.want)
			}
		}
	}
}

// buildAgent builds the agent's own binary: Go's internal rule keeps its packages out of this test, and a binary
// notices when either side changes the contract (spec L2-M5-A02 D13).
func buildAgent(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "agent")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, "./apps/agent/cmd/agent") //nolint:gosec // G204: a fixed command, writing under t.TempDir()
	cmd.Dir = filepath.Join("..", "..", "..", "..")
	cmd.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building the agent: %v\n%s", err, out)
	}
	return bin
}

// TestAgentBinaryEnrollsThroughTheListener (spec L2-M5-A02, T6): `agent enroll`, as built, enrolls and rotates a
// host through the real listener and the real issuer; NATS accepts both identities, and a used token changes
// nothing (AC5 there).
func TestAgentBinaryEnrollsThroughTheListener(t *testing.T) {
	bin := buildAgent(t)
	state, natsPKI := statetest.New(t, "host_01"), natstest.NewPKI(t)
	nc := statetest.Serve(t, state, statetest.Options{PKI: natsPKI})
	connect := func(file string) error {
		conn, err := nats.Connect(nc.URL, nats.UserCredentials(file), nats.RootCAs(natsPKI.CAFile), nats.NoReconnect())
		if err == nil {
			t.Cleanup(conn.Close)
		}
		return err
	}
	if err := connect(filepath.Join(state, "creds", "backend.creds")); err != nil { // loads the account
		t.Fatal(err)
	}
	issuerLogs := &hostLogs{}
	k := newHostKit(t, realIssuer(t, state, nc.URL, natsPKI.CAFile, false, issuerLogs))
	base, dir := "https://"+k.listen(), t.TempDir()
	var output string // of every run
	var secrets []string
	enroll := func(token string) (int, string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "enroll", "-url", base, "-pin", k.central.Pin, "-dir", dir, "-docker-gid", "999") //nolint:gosec // G204: the binary built above
		cmd.Dir, cmd.Stdin = dir, strings.NewReader(token+"\n")
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if err != nil && !errors.As(err, &exit) {
			t.Fatal(err)
		}
		output += string(out)
		return cmd.ProcessState.ExitCode(), string(out)
	}
	files := func() map[string]string {
		t.Helper()
		out := map[string]string{}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			data, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // G304: written by the command under t.TempDir()
			if err != nil {
				t.Fatal(err)
			}
			out[e.Name()] = string(data)
		}
		return out
	}
	const credsFile = "agent-host_07.creds" //nolint:gosec // G101: a file name
	accepted := func() (publicKey string) {
		t.Helper()
		data := []byte(files()[credsFile])
		kp, err := jwt.ParseDecoratedUserNKey(data)
		if err != nil {
			t.Fatal("the .creds holds no seed")
		}
		seed, _ := kp.Seed()
		userJWT, _ := jwt.ParseDecoratedJWT(data)
		secrets = append(secrets, string(seed), userJWT)
		if err := connect(filepath.Join(dir, credsFile)); err != nil {
			t.Errorf("NATS refuses the identity: %v", err)
		}
		publicKey, _ = kp.PublicKey()
		return publicKey
	}

	first := fmt.Sprint(k.mustAdmin(http.MethodPost, hostsPath, `{"hostId":"host_07","name":"Web 7","description":""}`, http.StatusCreated)["secret"])
	secrets = append(secrets, first)
	if code, out := enroll(first); code != 0 || !strings.Contains(out, "host host_07 is enrolled") {
		t.Fatalf("the first run exited %d\n%s", code, out)
	}
	firstKey, enrolled := accepted(), files()
	if len(enrolled) != 3 || !strings.Contains(enrolled["agent.env"], "\nHOST_ID=host_07\n") {
		t.Errorf("the directory holds %v; want three files, with agent.env for host_07", slices.Sorted(maps.Keys(enrolled)))
	}
	if code, out := enroll(first); code != 1 || !strings.Contains(out, "Central refused the token") || !maps.Equal(enrolled, files()) {
		t.Errorf("the used token: exit %d; want 1, a refusal and an unchanged directory\n%s", code, out)
	}
	second := fmt.Sprint(k.mustAdmin(http.MethodPost, hostsPath+"/host_07/token", `{"restartRotation":false}`, http.StatusCreated)["secret"])
	secrets = append(secrets, second)
	if code, out := enroll(second); code != 0 || !strings.Contains(out, "host host_07 has a new identity") {
		t.Fatalf("the rotation exited %d\n%s", code, out)
	}
	if accepted() == firstKey || files()["agent.env"] != enrolled["agent.env"] {
		t.Error("the rotation kept the key, or changed agent.env")
	}
	for _, secret := range secrets {
		if len(secret) < 40 || strings.Contains(output+k.logs.String()+issuerLogs.String(), secret) {
			t.Error("an output or a log line holds a token, a seed or a JWT, or the test did not record it")
		}
	}
}

// TestProtectedHostsAreRefused (T2): the API itself refuses to rotate or remove compose's own hosts and to
// remove the last host, and nothing changes (AC3).
func TestProtectedHostsAreRefused(t *testing.T) {
	files := func(state string) map[string]string {
		t.Helper()
		out := map[string]string{}
		if err := filepath.WalkDir(state, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || strings.HasPrefix(d.Name(), ".lock") {
				return err
			}
			data, err := os.ReadFile(p) //nolint:gosec // G304: made by statetest
			out[p] = string(data)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	type refusal struct{ method, path, body, code, message string }
	var both []refusal
	for _, id := range []string{"host_01", "host_02"} {
		message := "the central server's own agent"
		if id == "host_02" {
			message = "the second agent of the multihost profile"
		}
		both = append(both, refusal{http.MethodPost, id + "/token", `{"restartRotation":false}`, "protected", message},
			refusal{http.MethodPost, id + "/finish", "", "protected", message}, refusal{http.MethodDelete, id, "", "protected", message})
	}
	for _, r := range []struct {
		hosts    []string
		refusals []refusal
	}{
		{[]string{"host_01", "host_02", "host_03"}, both},
		{[]string{"host_05"}, []refusal{{http.MethodDelete, "host_05", "", "last_host", "host_05"}}},
	} {
		state := statetest.New(t, r.hosts...)
		k := newHostKit(t, realIssuer(t, state, "tls://127.0.0.1:1", natstest.NewPKI(t).CAFile, true, io.Discard))
		before := files(state)
		for _, want := range r.refusals {
			status, text := k.admin(want.method, hostsPath+"/"+want.path, want.body)
			got := decodeObject(t, text)
			if status != http.StatusConflict || got["error"] != want.code || got["changed"] != false || !strings.Contains(fmt.Sprint(got["message"]), want.message) {
				t.Errorf("%s %s: %d %s; want 409 %s with the issuer's message", want.method, want.path, status, text, want.code)
			}
			lines := k.logs.records("host management")
			if last := lines[len(lines)-1]; last["outcome"] != "refused" || last["code"] != want.code || last["level"] != "INFO" {
				t.Errorf("%s %s: the line is %v; want it refused with %s", want.method, want.path, last, want.code)
			}
		}
		if n := len(k.logs.records("host management")); n != len(r.refusals) || !maps.Equal(before, files(state)) {
			t.Errorf("hosts %v: %d lines for %d refusals, or the state changed", r.hosts, n, len(r.refusals))
		}
	}
}

// issuerAnswers plays an issuer that does whatever it is asked.
func issuerAnswers(w http.ResponseWriter, r *http.Request) {
	const host = `{"host_id":"host_03","name":"n","description":"","state":"active","holds_own_key":true,"protected":"","actions":["edit"],"cli_hint":""}`
	token := fmt.Sprintf(`"token":%q,"expires_at":"2026-12-25T10:00:00+01:00"`, issuer.NewToken().Reveal())
	status, body := http.StatusOK, ""
	switch action := strings.TrimPrefix(r.URL.Path, "/v1/hosts"); {
	case r.Method == http.MethodGet:
		body = `{"hosts":[` + host + `],"token_ttl_seconds":3600}`
	case r.Method == http.MethodPost && action == "":
		status, body = http.StatusCreated, `{"host":`+host+`,`+token+`}`
	case r.Method == http.MethodPost && strings.HasSuffix(action, "/token"):
		status, body = http.StatusCreated, `{"kind":"rotate",`+token+`}`
	case r.Method == http.MethodPatch, strings.HasSuffix(action, "/finish"):
		body = `{"host":` + host + `,"retired_file":"creds/x.creds"}`
	case r.Method == http.MethodDelete && !strings.HasSuffix(action, "/token"):
		body = `{"retired_file":""}`
	default:
		status = http.StatusNoContent
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// TestAdminHostsBeforeTheIssuer (T3): what the backend refuses itself never reaches the issuer: a token while
// remote hosts cannot reach this server, a wrong id and a wrong body. Everything else still does (AC3).
func TestAdminHostsBeforeTheIssuer(t *testing.T) {
	var reached atomic.Int32
	k := newHostKit(t, clientOf(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		issuerAnswers(w, r)
	})))
	refused := func(status int, code, message, method, path, contentType, body string) {
		t.Helper()
		before := reached.Load()
		res, text := serve(NewHandler(k.fixture.deps), method, hostsPath+path, contentType, body, sessionFor(t, k.fixture.sessions, "admin"))
		want := fmt.Sprintf(`{"version":1,"error":%q,"message":%q,"changed":false}`, code, message)
		if res.StatusCode != status || strings.TrimSpace(text) != want || reached.Load() != before {
			t.Errorf("%s %s %.80s: %d %s, %d calls of the issuer; want %d %s and none", method, path, body, res.StatusCode, text, reached.Load()-before, status, want)
		}
	}
	const jsonBody, create = "application/json", `{"hostId":"host_09","name":"n","description":""}`

	for problem, message := range map[enrollment.Problem]string{enrollment.Loopback: msgLoopback, enrollment.NotOnCertificate: msgNotOnCertificate} {
		k.central.Problem = problem
		refused(409, codeCentralNotSetUp, message, http.MethodPost, "", jsonBody, create)
		refused(409, codeCentralNotSetUp, message, http.MethodPost, "/host_03/token", jsonBody, `{"restartRotation":false}`)
		refused(409, codeCentralNotSetUp, message, http.MethodPost, "/host_03/token", jsonBody, `{"restartRotation":true}`)
		for _, r := range []struct {
			method, path, body string
			status             int
			answer             string
		}{
			{http.MethodGet, "", "", 200, fmt.Sprintf(`"problem":%q`, problem)},
			{http.MethodPatch, "/Host_03", `{"name":"n","description":""}`, 200, `"hostId":"host_03"`}, // an older host's id
			{http.MethodDelete, "/host_03/token", "", 204, ""},
			{http.MethodPost, "/host_03/cancel", "", 204, ""},
			{http.MethodPost, "/host_03/finish", "", 200, `"retiredFile":"creds/x.creds"`},
			{http.MethodDelete, "/host_03", "", 200, `"retiredFile":""`},
		} {
			before := reached.Load()
			if status, text := k.admin(r.method, hostsPath+r.path, r.body); status != r.status || !strings.Contains(text, r.answer) || reached.Load() != before+1 {
				t.Errorf("%s: %s %s: %d %s; want %d with %s from the issuer", problem, r.method, r.path, status, text, r.status, r.answer)
			}
		}
	}

	k.central.Problem = ""
	refused(400, codeInvalidHostID, msgInvalidNewHostID, http.MethodPost, "", jsonBody, `{"hostId":"Host_09","name":"n","description":""}`)
	refused(400, codeInvalidHostID, msgInvalidHostID, http.MethodPost, "/host.03/finish", "", "")
	for _, body := range []string{`{"hostId":"host_09","name":"n"}`, `{"hostId":"host_09","name":null,"description":""}`,
		`{"hostId":"host_09","name":"n","description":"","ttl":1}`, create + `{}`, `[]`, "",
		`{"hostId":"host_09","name":"` + strings.Repeat("n", MaxHostBodyBytes) + `","description":""}`} {
		refused(400, codeBadRequest, msgBadRequest, http.MethodPost, "", jsonBody, body)
	}
	refused(415, codeUnsupportedMediaType, msgMediaType, http.MethodPost, "", "text/plain", create)
	for _, line := range k.logs.records("host management") {
		if line["code"] == codeBadRequest || line["code"] == codeInvalidHostID && line["host_id"] != nil {
			t.Errorf("the line %v; want none for a bad body, and no refused id", line)
		}
	}
}

// TestIssuerTrouble (T4): with the issuer off, away or slow, the host routes say what is known and no more,
// and everything else works (AC4).
func TestIssuerTrouble(t *testing.T) {
	t.Run("off", func(t *testing.T) {
		rf := newResourceFixture(t) // its Deps name no issuer
		want := fmt.Sprintf(`{"version":1,"error":"host_management_off","message":%q,"changed":false}`, msgHostManagementOff)
		for _, route := range protectedRoutes(rf.deps) {
			method, path := requestFor(route.pattern, "host_03")
			if !strings.HasPrefix(path, hostsPath) || strings.Contains(path, "/containers/") {
				continue
			}
			if res, text := serve(newHandler(rf.deps, protectedRoutes(rf.deps)), method, path, "", "", rf.cookie); res.StatusCode != http.StatusServiceUnavailable || strings.TrimSpace(text) != want {
				t.Errorf("%s %s: %d %s; want 503 %s", method, path, res.StatusCode, text, want)
			}
		}
		for _, path := range []string{"/api/v1/hosts", "/api/v1/me"} {
			if res, text := rf.get(rf.deps, path); res.StatusCode != http.StatusOK {
				t.Errorf("%s: %d %s; want 200", path, res.StatusCode, text)
			}
		}
	})

	t.Run("no_answer", func(t *testing.T) {
		closes := clientOf(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			panic(http.ErrAbortHandler)
		}))
		says := func(code issuer.Code, message string) *issuer.Client {
			return clientOf(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(code.Status())
				_ = json.NewEncoder(w).Encode(issuer.ErrorBody{Error: issuer.Error{Code: code, Message: message, Changed: true}})
			}))
		}
		for _, r := range []struct {
			name          string
			client        *issuer.Client
			method, path  string
			code, message string
			changed       bool
			outcome       string
			cause         bool // the line says why
		}{
			{"nothing listens", noIssuer(t), http.MethodDelete, "/host_03", codeIssuerUnavailable, msgIssuerUnavailable, false, "failed", true},
			{"it closes", closes, http.MethodDelete, "/host_03", codeOutcomeUnknown, msgOutcomeUnknown, false, "unknown", true},
			{"it closes on a list", closes, http.MethodGet, "", codeIssuerUnavailable, msgIssuerUnavailable, false, "failed", true},
			{"unconfirmed", says(issuer.CodeUnconfirmed, "not read back"), http.MethodDelete, "/host_03", "unconfirmed", "not read back", true, "unknown", false},
			{"not applied", says(issuer.CodeNotApplied, "run make up"), http.MethodDelete, "/host_03", "not_applied", "run make up", true, "failed", false},
		} {
			k := newHostKit(t, r.client)
			status, text := k.admin(r.method, hostsPath+r.path, "")
			if want := fmt.Sprintf(`{"version":1,"error":%q,"message":%q,"changed":%v}`, r.code, r.message, r.changed); status != http.StatusServiceUnavailable || text != want {
				t.Errorf("%s: %d %s; want 503 %s", r.name, status, text, want)
			}
			lines := k.logs.records("host management")
			if len(lines) != 1 || lines[0]["outcome"] != r.outcome || lines[0]["code"] != r.code || lines[0]["level"] != "WARN" ||
				(lines[0]["changed"] == true) != r.changed || (lines[0]["error"] != nil) != r.cause || strings.Contains(k.logs.String(), hostTestSecret) {
				t.Errorf("%s: the lines are %v; want one, %s with %s", r.name, lines, r.outcome, r.code)
			}
		}
	})

	t.Run("slow", func(t *testing.T) {
		arrived := make(chan struct{}, 2)
		k := newHostKit(t, clientOf(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			arrived <- struct{}{}
			time.Sleep(2 * time.Second)
			issuerAnswers(w, r)
		})))
		srv := httptest.NewUnstartedServer(NewHandler(k.fixture.deps))
		srv.Config.WriteTimeout = time.Second
		srv.Start()
		t.Cleanup(srv.Close)
		finish := func(ctx context.Context, hostID string) (int, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+hostsPath+"/"+hostID+"/finish", nil)
			if err != nil {
				return 0, err
			}
			req.AddCookie(sessionFor(t, k.fixture.sessions, "admin"))
			resp, err := srv.Client().Do(req)
			if err != nil {
				return 0, err
			}
			defer func() { _ = resp.Body.Close() }()
			_, err = io.ReadAll(resp.Body)
			return resp.StatusCode, err
		}
		if status, err := finish(t.Context(), "host_03"); status != http.StatusOK || err != nil {
			t.Errorf("a 2 s operation on a 1 s WriteTimeout: %d, %v; want its answer", status, err)
		}
		<-arrived
		ctx, leave := context.WithCancel(t.Context())
		go func() { <-arrived; leave() }()
		if _, err := finish(ctx, "host_04"); !errors.Is(err, context.Canceled) {
			t.Errorf("the client that leaves: %v; want it gone before the answer", err)
		}
		var lines []map[string]any
		for deadline := time.Now().Add(10 * time.Second); len(lines) < 2 && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			lines = k.logs.records("host management")
		}
		if len(lines) != 2 || lines[1]["host_id"] != "host_04" || lines[1]["outcome"] != "ok" {
			t.Errorf("the lines are %v; want an ok line for host_04 too", lines)
		}
	})
}
