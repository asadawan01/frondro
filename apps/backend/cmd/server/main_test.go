package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/api"
	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/config"
	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/internal/installfiles"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Cases run an in-process JetStream nats-server as production runs it — TLS required, operator
// mode (spec L1-M1-X04 D3, D8) — holding the backend's grants from deploy/nats/permissions.json
// users.backend, and an httptest Centrifugo; no test starts the compose stack.
//
//nolint:gosec // G101: test fixtures, not credentials
const (
	apiKey      = "b01-centrifugo-api-key" // gitleaks:allow (L2-M4-X08 D1)
	signingKey  = "b01-session-signing-key-0123456789abcdef"
	tokenSecret = "b08-centrifugo-token-secret-0123456789abcdef"
	proxySecret = "b10-centrifugo-proxy-secret-0123456789abcdef"
	loginPass   = "b03-login-password"
)

// fixtureHash is generated once per package: a cost-10 bcrypt costs tens of ms (spec MVP-M1-B03 G1).
var fixtureHash = sync.OnceValue(func() string {
	h, err := bcrypt.GenerateFromPassword([]byte(loginPass), persistence.MinBcryptCost)
	if err != nil {
		panic(err)
	}
	return string(h)
})

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// lines decodes the JSON log lines written so far.
func (s *syncBuffer) lines(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(s.String()), "\n") {
		var m map[string]any
		if line != "" && json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

// testNATS is a running in-process server, the operator and CA it trusts, and the run-time
// .creds of the backend and an unrestricted admin. A restart reuses all of them, so the
// binary's .creds and CA stay valid across it (spec L1-M1-X04 G7).
type testNATS struct {
	*server.Server
	op                       *natstest.Operator
	pki                      natstest.PKI
	backendCreds, adminCreds string
}

// url is the server's tls:// client URL.
func (n *testNATS) url() string { return natstest.URL(n.Server, "tls") }

// admin connects the unrestricted admin over verified TLS.
func (n *testNATS) admin() (*nats.Conn, error) {
	return nats.Connect(n.url(), nats.UserCredentials(n.adminCreds), nats.RootCAs(n.pki.CAFile))
}

// startNATS runs nats-server on 127.0.0.1:port (-1 = random) with JetStream in storeDir,
// retrying a same-port rebind for up to 5 s (Windows). Shutdown waits before TempDir removal
// (G3). prev nil mints a fresh operator, CA and .creds; a restart passes the server it replaces.
func startNATS(t *testing.T, prev *testNATS, port int, storeDir string) *testNATS {
	t.Helper()
	grants := []string{"$JS.API.INFO", "obs" + "." + "agent.*.rpc.>"} // users.backend's request grant (D-21), assembled (G6)
	for _, tg := range jetstream.DefaultTargets() {
		// The durable create, pull and ack grants mirror users.backend in
		// deploy/nats/permissions.json, so the binary runs its logs consumer under exactly the
		// committed surface (spec MVP-M2-B05 D5).
		grants = append(grants, "$JS.API.STREAM.INFO."+tg.Stream,
			"$JS.API.CONSUMER.INFO."+tg.Stream+"."+tg.Consumer,
			"$JS.API.CONSUMER.CREATE."+tg.Stream+"."+tg.Consumer,
			"$JS.API.CONSUMER.MSG.NEXT."+tg.Stream+"."+tg.Consumer,
			"$JS.ACK."+tg.Stream+"."+tg.Consumer+".>")
	}
	n := prev
	if n == nil {
		op := natstest.NewOperator(t)
		n = &testNATS{op: op, pki: natstest.NewPKI(t), adminCreds: op.Creds(t, "admin", nil),
			backendCreds: op.Creds(t, "backend", &natsgrants.Grants{
				Publish: grants, Subscribe: []string{subjects.TelemetryStatsAll, subjects.AgentHeartbeatAll, natsclient.InboxPrefix + ".>"},
			})}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		o := &server.Options{Host: "127.0.0.1", Port: port, NoLog: true, NoSigs: true, JetStream: true, StoreDir: storeDir}
		n.op.Configure(o)
		natstest.RequireTLS(t, o, n.pki)
		s, err := server.NewServer(o)
		if err != nil {
			t.Fatalf("nats-server options: %v", err)
		}
		go s.Start()
		if s.ReadyForConnections(5 * time.Second) {
			t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
			return &testNATS{Server: s, op: n.op, pki: n.pki, backendCreds: n.backendCreds, adminCreds: n.adminCreds}
		}
		s.Shutdown()
		s.WaitForShutdown()
		if time.Now().After(deadline) {
			t.Fatalf("nats-server did not start on port %d", port)
		}
	}
}

func createStreams(t *testing.T, s *testNATS) {
	t.Helper()
	nc, err := s.admin()
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	defer nc.Close()
	js, err := natsjs.New(nc)
	if err != nil {
		t.Fatalf("admin jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for name, filters := range map[string][]string{
		jetstream.StreamLogs:   {subjects.TelemetryLogsAll},
		jetstream.StreamEvents: {subjects.TelemetryEventsAll, subjects.TelemetryStreamStatusAll},
	} {
		if _, err := js.CreateStream(ctx, natsjs.StreamConfig{Name: name, Subjects: filters, MaxBytes: 1 << 20}); err != nil {
			t.Fatalf("creating stream %s: %v", name, err)
		}
	}
}

// centrifugoRecorder stands in for the Centrifugo server API: it answers /api/info for the
// readiness probe and records every /api/publish so a test can see which browser channel the
// binary reached and with what payload.
type centrifugoRecorder struct {
	*httptest.Server
	mu        sync.Mutex
	published map[string][]json.RawMessage
}

func (c *centrifugoRecorder) payloads(channel string) []json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.published[channel]
}

func fakeCentrifugo(t *testing.T) *centrifugoRecorder {
	t.Helper()
	rec := &centrifugoRecorder{published: map[string][]json.RawMessage{}}
	rec.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("X-API-Key") != apiKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/info":
			_, _ = io.WriteString(w, `{"result":{"nodes":[]}}`)
		case "/api/publish":
			var body struct {
				Channel string          `json:"channel"`
				Data    json.RawMessage `json:"data"`
			}
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &body)
			rec.mu.Lock()
			rec.published[body.Channel] = append(rec.published[body.Channel], body.Data)
			rec.mu.Unlock()
			_, _ = io.WriteString(w, `{"result":{}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(rec.Close)
	return rec
}

// credsSecrets returns the JWT and the seed held in the .creds at path, for asserting that
// neither reaches the output; neither is ever printed.
func credsSecrets(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: a .creds this test minted under t.TempDir()
	if err != nil {
		t.Fatalf("reading the minted .creds: %v", err)
	}
	userJWT, err := jwt.ParseDecoratedJWT(data)
	if err != nil {
		t.Fatalf("parsing the minted .creds JWT: %v", err)
	}
	kp, err := jwt.ParseDecoratedUserNKey(data)
	if err != nil {
		t.Fatalf("parsing the minted .creds seed: %v", err)
	}
	seed, err := kp.Seed()
	if err != nil {
		t.Fatalf("reading the minted .creds seed: %v", err)
	}
	return []string{userJWT, string(seed)}
}

// validEnv is a production-shaped env for n — tls://, its CA and the backend's .creds — and
// also writes a persistence file holding admin/loginPass and host_01. Its MCP token store is a
// missing file in a fresh directory: an empty store (spec L1-M7-B21 D3). The log store's and the
// metric stores' password and delete key files exist; no store is reached at start, so the
// lifecycle tests prove a start with every store unreachable (spec L1-M9-B26 D14; L1-M9-B28 D5;
// L2-M2-B05 E3).
func validEnv(t *testing.T, n *testNATS, centrifugoURL string) map[string]string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "persistence.json")
	doc := fmt.Sprintf(`{"users":[{"username":"admin","password_hash":%q}],"hosts":[{"host_id":"host_01","name":"Local","description":""}]}`, fixtureHash())
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatalf("writing the persistence fixture: %v", err)
	}
	storePassword := filepath.Join(t.TempDir(), "logstore_password")
	if err := os.WriteFile(storePassword, []byte("test-store-password\n"), 0o600); err != nil {
		t.Fatalf("writing the log store password fixture: %v", err)
	}
	deleteKey := filepath.Join(t.TempDir(), "logstore_delete_key")
	if err := os.WriteFile(deleteKey, []byte("test-store-delete-key\n"), 0o600); err != nil {
		t.Fatalf("writing the log store delete key fixture: %v", err)
	}
	metricsPassword := filepath.Join(t.TempDir(), "metricstore_password")
	if err := os.WriteFile(metricsPassword, []byte("test-metrics-password\n"), 0o600); err != nil {
		t.Fatalf("writing the metric store password fixture: %v", err)
	}
	metricsKey := filepath.Join(t.TempDir(), "metricstore_delete_key")
	if err := os.WriteFile(metricsKey, []byte("test-metrics-delete-key\n"), 0o600); err != nil {
		t.Fatalf("writing the metric store delete key fixture: %v", err)
	}
	return map[string]string{
		config.EnvHTTPAddr: "127.0.0.1:0", config.EnvNATSURL: n.url(), config.EnvNATSTLSCA: n.pki.CAFile,
		config.EnvNATSCredsFile: n.backendCreds, config.EnvCentrifugoAPIURL: centrifugoURL + "/api",
		config.EnvCentrifugoAPIKey: apiKey, config.EnvSessionSigningKey: signingKey, logging.LevelEnv: "debug",
		config.EnvCentrifugoTokenSecret: tokenSecret, config.EnvCentrifugoProxySecret: proxySecret,
		config.EnvPersistenceFile: path, config.EnvMCPTokenFile: filepath.Join(t.TempDir(), "mcp-tokens.json"),
		logstore.EnvPasswordFile: storePassword, logstore.EnvDeleteKeyFile: deleteKey,
		metricstore.EnvPasswordFile: metricsPassword, metricstore.EnvDeleteKeyFile: metricsKey,
	}
}

// loginThroughBinary posts the fixture credentials and returns the session token. With no agent
// running, T7 checks the resource routes through the binary: /api/v1/hosts is 401 without the
// session and 200 with it, /me 200, host_01's containers the degraded 503 within 2 s
// (no-responders), and host.01 400 without a request (spec MVP-M1-B04 AC1, AC5; D10). With no
// heartbeat yet, host_01 lists as unknown with null record fields (spec L1-M2-B06 D6).
func loginThroughBinary(t *testing.T, base string, logs *syncBuffer) string {
	t.Helper()
	token := login(t, base)
	if code := get(base + "/api/v1/hosts"); code != http.StatusUnauthorized {
		t.Errorf("/api/v1/hosts without a session = %d, want 401", code)
	}
	for _, r := range []struct {
		path   string
		status int
		body   string
	}{
		{"/api/v1/hosts", http.StatusOK, `{"version":1,"hosts":[{"hostId":"host_01","name":"Local","description":"","status":"unknown","reasons":[],"lastSeenAt":null,"agentId":null,"agentVersion":null,"clockOffsetMs":null}]}`},
		{"/api/v1/me", http.StatusOK, `{"version":1,"user":{"username":"admin","role":"viewer"},"centralVersion":"dev"}`},
		{"/api/v1/hosts/host_01/containers", http.StatusServiceUnavailable, `{"version":1,"error":"host_unavailable","hostId":"host_01","hostStatus":"degraded"}`},
		{"/api/v1/hosts/host.01/containers", http.StatusBadRequest, `{"version":1,"error":"invalid_host_id"}`},
	} {
		start := time.Now()
		code, body := getSession(t, base+r.path, token)
		if elapsed := time.Since(start); code != r.status || strings.TrimSpace(body) != r.body || elapsed > 2*time.Second {
			t.Errorf("%s with the session = %d %s after %v, want %d %s within 2s", r.path, code, body, elapsed, r.status, r.body)
		}
	}
	// Two, not one: the 503 above is one no-responder. The other is the inventory reconcile's
	// startup sweep, which runs in the background once the listener has bound (spec L1-M2-B08 D9)
	// and asks the one registered host for its containers with no agent running (MVP-M3-B13 D8);
	// it is awaited here so the count is exact. The 5m default interval means exactly one sweep
	// for the life of this test. L1-M2-X06 T7: both land on host_01's series, its rejection series
	// exist at 0 from startup (AC3, AC5; D4). With no agent, the host status tracker's startup pass
	// leaves host_01 unknown in all four host_status series and nothing fresh (spec L1-M2-B05 D2, D14).
	awaitFirstSweep(t, logs)
	got := scrape(t, base)
	want := map[string]uint64{metrics.NATSNoResponderTotal + `{host_id="host_01"}`: 2, metrics.ActiveAgentHeartbeats: 0}
	for _, r := range admission.Reasons() {
		want[rejectedSeries("host_01", r)] = 0
	}
	for _, s := range agents.Statuses() {
		want[statusSeries("host_01", s)] = 0
	}
	want[statusSeries("host_01", agents.StatusUnknown)] = 1
	for key, w := range want {
		if n, ok := got[key]; !ok || n != w {
			t.Errorf("/metrics %s = %d (present: %t), want %d", key, n, ok, w)
		}
	}
	return token
}

// login posts the fixture credentials and returns the session token.
func login(t *testing.T, base string) string {
	t.Helper()
	resp, err := http.Post(base+"/api/v1/auth/login", "application/json", //nolint:gosec // G107: a loopback test URL
		strings.NewReader(`{"username":"admin","password":"`+loginPass+`"}`))
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	_ = resp.Body.Close()
	var token string
	for _, c := range resp.Cookies() {
		if c.Name == api.SessionCookieName && c.HttpOnly {
			token = c.Value
		}
	}
	if resp.StatusCode != http.StatusOK || token == "" {
		t.Fatalf("login = %d with session %q, want 200 and an HttpOnly %s cookie", resp.StatusCode, token, api.SessionCookieName)
	}
	return token
}

// scrape GETs /metrics and maps each sample line's name and label block to its value; a line it
// cannot parse fails the test (spec L1-M2-X06 §10).
func scrape(t *testing.T, base string) map[string]uint64 {
	t.Helper()
	code, body := getSession(t, base+"/metrics", "")
	if code != http.StatusOK {
		t.Fatalf("/metrics = %d, want 200", code)
	}
	out := map[string]uint64{}
	for _, line := range strings.Split(strings.TrimSuffix(body, "\n"), "\n") {
		if strings.HasPrefix(line, "# ") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		n, err := strconv.ParseUint(line[i+1:], 10, 64)
		if i <= 0 || err != nil {
			t.Fatalf("/metrics line %q is not `name[{labels}] value`", line)
		}
		out[line[:i]] = n
	}
	return out
}

// statusSeries is the scrape key of host_status{host_id, status}.
func statusSeries(hostID string, s agents.Status) string {
	return metrics.HostStatus + `{host_id="` + hostID + `",status="` + string(s) + `"}`
}

// rejectedSeries is the scrape key of telemetry_rejected_total{host_id, reason}.
func rejectedSeries(hostID string, r admission.Reason) string {
	return metrics.TelemetryRejectedTotal + `{host_id="` + hostID + `",reason="` + string(r) + `"}`
}

// onlyRejected fails unless key is host_02's one rejection series, host_01's seven stayed 0 and
// nothing landed on host_id="" (spec L1-M2-X06 T8, T9).
func onlyRejected(t *testing.T, got map[string]uint64, key string) {
	t.Helper()
	for _, r := range admission.Reasons() {
		if n, ok := got[rejectedSeries("host_01", r)]; !ok || n != 0 {
			t.Errorf("host_01's %s series = %d (present: %t), want 0: host_02's traffic moved it", r, n, ok)
		}
	}
	for k, n := range got {
		if strings.HasPrefix(k, metrics.TelemetryRejectedTotal+`{host_id="host_02",`) && k != key ||
			strings.HasPrefix(k, metrics.TelemetryRejectedTotal+`{host_id="",`) {
			t.Errorf("/metrics %s = %d; want only %s and host_01's zeros", k, n, key)
		}
	}
}

// getSession GETs url with the session cookie when token is set, returning the status and body.
func getSession(t *testing.T, url, token string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if token != "" {
		req.AddCookie(&http.Cookie{Name: api.SessionCookieName, Value: token}) //nolint:gosec // G124: a request cookie; attributes are not sent
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("GET %s: reading the body: %v", url, err)
	}
	return resp.StatusCode, string(b)
}

func getenv(env map[string]string) func(string) string {
	return func(k string) string { return env[k] }
}

func get(url string) int {
	resp, err := http.Get(url) //nolint:gosec // G107: a loopback test URL
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func eventually(t *testing.T, within time.Duration, what string, logs *syncBuffer, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(within); !cond(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not true within %v\n%s", what, within, logs)
		}
	}
}

// awaitFirstSweep waits for the inventory reconcile's background startup sweep to finish, so a
// count that includes its requests is exact (spec L1-M2-B08 D9).
func awaitFirstSweep(t *testing.T, logs *syncBuffer) {
	t.Helper()
	eventually(t, 15*time.Second, "the first inventory sweep finished", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "inventory sweep finished" {
				return true
			}
		}
		return false
	})
}

// T6.1 — the Done-when clause through the binary: live 200 while running, ready 200 with the
// stack up and non-200 with NATS stopped (the process stays up and recovers), one requester_id
// logged at startup and on every line, no secret in any log, and a cancel exits 0 (spec AC1,
// AC3, AC4; D10, D11, D16).
func TestRunLifecycle(t *testing.T) {
	storeDir := t.TempDir()
	s := startNATS(t, nil, -1, storeDir)
	port := s.Addr().(*net.TCPAddr).Port
	createStreams(t, s)

	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	env := getenv(validEnv(t, s, fakeCentrifugo(t).URL))
	go func() { codes <- run(ctx, nil, env, logs) }()

	var base string
	eventually(t, 5*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				base = fmt.Sprintf("http://%v", l["addr"])
				return true
			}
		}
		return false
	})
	if code := get(base + "/health/live"); code != http.StatusOK {
		t.Errorf("live = %d, want 200", code)
	}
	eventually(t, 3*time.Second, "ready 200 with the stack up", logs, func() bool { return get(base+"/health/ready") == http.StatusOK })
	// T12.1 — the fixture user logs in through the binary; its session opens /api/ (spec MVP-M1-B03 AC1, AC5).
	session := loginThroughBinary(t, base, logs)
	// M1 (spec L1-M2-B08 AC1, AC5) — startup binds the listener before the first sweep finishes:
	// `http listening` precedes host_01's first failed reconcile and the first finished sweep. The
	// synchronous startup sweep this replaced logged both first.
	at := map[string]int{}
	for i, l := range logs.lines(t) {
		msg, _ := l["msg"].(string)
		if _, seen := at[msg]; !seen && (msg == "http listening" || msg == "inventory sweep finished" ||
			msg == "inventory reconcile failed for host" && l["host_id"] == "host_01") {
			at[msg] = i
		}
	}
	listening, ok1 := at["http listening"]
	failed, ok2 := at["inventory reconcile failed for host"]
	finished, ok3 := at["inventory sweep finished"]
	if !ok1 || !ok2 || !ok3 || listening > failed || listening > finished {
		t.Errorf("log order %v, want http listening before host_01's first failed reconcile and the first finished sweep\n%s", at, logs)
	}

	s.Shutdown()
	s.WaitForShutdown()
	eventually(t, 3*time.Second, "ready non-200 with NATS stopped", logs, func() bool {
		code := get(base + "/health/ready")
		return code != http.StatusOK && code != 0
	})
	if code := get(base + "/health/live"); code != http.StatusOK {
		t.Errorf("live = %d with NATS stopped, want 200", code)
	}
	select {
	case code := <-codes:
		t.Fatalf("run exited %d with NATS stopped, want it to stay up\n%s", code, logs)
	default:
	}
	startNATS(t, s, port, storeDir)
	eventually(t, 10*time.Second, "ready 200 after NATS restart", logs, func() bool { return get(base+"/health/ready") == http.StatusOK })

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("run did not return within 15s of cancel\n%s", logs)
	}

	text := logs.String()
	for _, secret := range []string{apiKey, signingKey, loginPass, fixtureHash(), session} {
		if strings.Contains(text, secret) {
			t.Errorf("logs contain the secret %.16q…", secret)
		}
	}
	for _, secret := range credsSecrets(t, s.backendCreds) {
		if strings.Contains(text, secret) {
			t.Error("logs contain the backend .creds JWT or seed") // never print it (G3)
		}
	}
	var starting, loaded, lanesWired int
	ids := map[any]bool{}
	for _, l := range logs.lines(t) {
		if id, ok := l[logging.KeyRequesterID]; ok {
			ids[id] = true
		}
		// M1 (spec L1-M2-B09 AC8) — both durables get the three keys' defaults: 8 lanes of
		// 512/8 = 64, MaxDeliver 20 and a 2s delay. The seven rejection series per host are
		// loginThroughBinary's Reasons() loop.
		if msg := l["msg"]; (msg == "jetstream logs consumer started" || msg == "jetstream events consumer started") &&
			l["host_lanes"] == float64(8) && l["lane_depth"] == float64(64) && l["max_deliver"] == float64(20) &&
			l["nak_delay"] == "2s" {
			lanesWired++
		}
		if l["msg"] == "persistence loaded" && l["hosts"] == float64(1) {
			loaded++
		}
		if l["msg"] == "backend starting" {
			starting++
			cfg, _ := l["config"].(map[string]any)
			if !regexp.MustCompile(`^backend-[0-9a-f]{32}$`).MatchString(fmt.Sprint(l[logging.KeyRequesterID])) ||
				cfg["nats_creds_file"] != s.backendCreds || cfg["centrifugo_api_key"] != logging.Redacted ||
				cfg["session_signing_key"] != logging.Redacted || cfg["nats_request_timeout"] != "5s" {
				t.Errorf("backend starting line %v, want a D11 requester_id, the .creds path, two masked secrets and the 5s request timeout", l)
			}
		}
	}
	if lanesWired != 2 {
		t.Errorf("%d consumer started lines carry host_lanes 8, lane_depth 64, max_deliver 20 and nak_delay 2s, want both durables'", lanesWired)
	}
	if strings.Contains(text, "enrollment listening") {
		t.Error("the enrollment listener started without ISSUER_URL")
	}
	if starting != 1 || loaded != 1 || len(ids) != 1 || !strings.Contains(text, `"msg":"backend stopped"`) {
		t.Errorf("%d backend starting and %d `persistence loaded` hosts=1 lines, requester ids %v; want exactly one of each and backend stopped\n%s",
			starting, loaded, ids, text)
	}
}

// T6.2 — exit codes: configuration and usage errors exit 2 without leaking a secret, runtime
// failures (bound port, permanent NATS close) exit 1, and healthcheck mode maps live to 0, not
// live to 1 and a bad address to 2 (spec AC3, AC4, AC5; D2, D16).
func TestRunExitCodes(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s) // the logs consumer is fatal without OBS_LOGS (spec MVP-M2-B05 D13)
	// A well-formed .creds from another operator: this server does not trust it.
	foreign := natstest.NewOperator(t).Creds(t, "backend", nil)
	centrifugoURL := fakeCentrifugo(t).URL
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = bound.Close() }()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	closedAddr := closed.Addr().String()
	_ = closed.Close()
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health/live" {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer live.Close()
	// A no-auth TLS server: the handshake fails before CONNECT, so no identity is needed (G4).
	pki, tlsOpts := natstest.NewPKI(t), natstest.Options(t)
	natstest.RequireTLS(t, tlsOpts, pki)
	tlsSrv := natstest.Start(t, tlsOpts)
	// Three token stores the binary must refuse with MCP_ENABLED unset (spec L1-M7-B21 AC4, D3, D23).
	tokenFile := func(content string) string {
		path := filepath.Join(t.TempDir(), "mcp-tokens.json")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("writing the token store fixture: %v", err)
		}
		return path
	}
	notADir := tokenFile("")
	_, badSum := auth.NewMCPToken()
	badHex := hex.EncodeToString(badSum[:])
	badRecord := tokenFile(`{"version":1,"tokens":[{"id":"x","label":"l","owner":"admin","created_at":"2026-11-01T12:00:00Z",` +
		`"expires_at":"2026-12-01T12:00:00Z","sha256":"` + badHex + `"}]}`)

	enrollInUse := enrollmentEnv(t, natstest.NewPKI(t))
	enrollInUse[config.EnvEnrollmentAddr] = bound.Addr().String()

	rows := []struct {
		name      string
		args      []string
		env       map[string]string
		want      int
		within    time.Duration
		mustName  string
		mustntSay []string
	}{
		// The secret sits in a tls:// URL's userinfo: refused, and never echoed (X04 re-key).
		{"config_error", nil, map[string]string{config.EnvCentrifugoAPIKey: "", config.EnvNATSURL: "tls://backend:p4ss-secret@127.0.0.1:4222"}, //nolint:gosec // G101: fake userinfo the row proves is never echoed
			2, 2 * time.Second, config.EnvCentrifugoAPIKey, []string{"p4ss-secret"}},
		{"http_addr_in_use", nil, map[string]string{config.EnvHTTPAddr: bound.Addr().String()}, 1, 10 * time.Second, "http listen failed", nil},
		// X04 T3 — a .creds the server rejects (another operator's) still exits 1 without echoing
		// its JWT or seed. Since MVP-M2-B05 D13 the durable create is the first startup dependency
		// to notice an unusable connection, so it — not the later permanent NATS close — is what exits.
		{"foreign_creds", nil, map[string]string{config.EnvNATSCredsFile: foreign}, 1, 10 * time.Second,
			"jetstream logs consumer start failed", credsSecrets(t, foreign)},
		// L1-M1-B01 T8 — a server failing verification never connects (AC3, D5). Had main dropped
		// TLSRequired or TLSServerName, the client would verify 127.0.0.1 and connect.
		{"tls_wrong_server_name", nil, map[string]string{config.EnvNATSURL: natstest.URL(tlsSrv, "tls"),
			config.EnvNATSTLSCA: pki.CAFile, config.EnvNATSTLSServerName: "wrong.invalid"},
			1, 10 * time.Second, "jetstream logs consumer start failed", []string{`"msg":"nats connected"`}},
		{"healthcheck_live", []string{"healthcheck"}, map[string]string{config.EnvHTTPAddr: strings.TrimPrefix(live.URL, "http://")}, 0, 3 * time.Second, "", nil},
		{"healthcheck_not_live", []string{"healthcheck"}, map[string]string{config.EnvHTTPAddr: closedAddr}, 1, 3 * time.Second, "", nil},
		{"healthcheck_bad_addr", []string{"healthcheck"}, map[string]string{config.EnvHTTPAddr: "nohost"}, 2, 3 * time.Second, config.EnvHTTPAddr, nil},
		{"unknown_argument", []string{"bogus"}, nil, 2, time.Second, "usage", nil},
		// T12.2 — a missing persistence file is a bootstrap error (spec MVP-M1-B03 AC5, D16).
		{"persistence_file_invalid", nil, map[string]string{config.EnvPersistenceFile: filepath.Join(t.TempDir(), "missing.json")},
			2, 2 * time.Second, "invalid persistence file", nil},
		{"mcp_token_store_corrupt", nil, map[string]string{config.EnvMCPTokenFile: tokenFile("{")},
			2, 2 * time.Second, "invalid mcp token store", nil},
		{"mcp_token_store_unwritable", nil, map[string]string{config.EnvMCPTokenFile: filepath.Join(notADir, "mcp-tokens.json")},
			2, 2 * time.Second, "invalid mcp token store", nil},
		{"mcp_token_store_bad_record", nil, map[string]string{config.EnvMCPTokenFile: badRecord},
			2, 2 * time.Second, "invalid mcp token store", []string{badHex}},
		// L1-M9-B26 D14 — the store's password file is read at start: a missing one is a
		// configuration error, as the persistence file is.
		{"logstore_password_file_missing", nil, map[string]string{logstore.EnvPasswordFile: filepath.Join(t.TempDir(), "missing")},
			2, 2 * time.Second, logstore.EnvPasswordFile, nil},
		// M1 (L1-M9-B28 D5) — the delete key file is read at start too, by the backend alone.
		{"logstore_delete_key_file_missing", nil, map[string]string{logstore.EnvDeleteKeyFile: filepath.Join(t.TempDir(), "missing")},
			2, 2 * time.Second, logstore.EnvDeleteKeyFile, nil},
		// E3 (L2-M2-B05 AC7, §6.14) — the metric stores' secret files and the writer keys are read at
		// start as the log store's are: a fault exits 2 naming the key, never its value.
		{"metricstore_password_file_missing", nil, map[string]string{metricstore.EnvPasswordFile: filepath.Join(t.TempDir(), "missing")},
			2, 2 * time.Second, metricstore.EnvPasswordFile, nil},
		{"metricstore_delete_key_file_missing", nil, map[string]string{metricstore.EnvDeleteKeyFile: filepath.Join(t.TempDir(), "missing")},
			2, 2 * time.Second, metricstore.EnvDeleteKeyFile, nil},
		{"metricstore_raw_retention_invalid", nil, map[string]string{metricstore.EnvRawRetention: "12h"},
			2, 2 * time.Second, metricstore.EnvRawRetention, []string{"12h"}},
		// L2-M5-B12 T13 (D11, D28) — a listener that cannot be bound stops the start.
		{"enrollment_addr_in_use", nil, enrollInUse, 1, 2 * time.Second, "enrollment listen failed", []string{enrollSecret}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := validEnv(t, s, centrifugoURL)
			for k, v := range r.env {
				env[k] = v
			}
			out := &syncBuffer{}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			start := time.Now()
			code := run(ctx, r.args, getenv(env), out)
			if code != r.want || time.Since(start) > r.within {
				t.Errorf("run exited %d after %v, want %d within %v\n%s", code, time.Since(start), r.want, r.within, out)
			}
			if !strings.Contains(out.String(), r.mustName) {
				t.Errorf("output must contain %q\n%s", r.mustName, out)
			}
			for i, s := range r.mustntSay {
				if strings.Contains(out.String(), s) {
					t.Errorf("output contains forbidden string #%d (a secret is never printed)", i)
				}
			}
		})
	}
}

// enrollSecret is the shared secret of a backend whose issuer is away.
const enrollSecret = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90" //nolint:gosec // G101: made up for the tests

// enrollmentEnv turns host management on, with p as the listener's certificate, an issuer that is not there, and
// a published address that remote hosts could reach: it is on the certificate this writes for the NATS server.
func enrollmentEnv(t *testing.T, p natstest.PKI) map[string]string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	secretFile := filepath.Join(t.TempDir(), "issuer_shared_secret")
	if err := os.WriteFile(secretFile, []byte(enrollSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.IPv4(192, 0, 2, 10)}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	natsCert := filepath.Join(t.TempDir(), "server.crt")
	if err := os.WriteFile(natsCert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return map[string]string{enrollment.EnvPublishAddr: "192.0.2.10", config.EnvIssuerURL: "http://" + ln.Addr().String(), config.EnvIssuerSecretFile: secretFile,
		config.EnvEnrollmentAddr: "127.0.0.1:0", enrollment.EnvTLSCertFile: p.CertFile, enrollment.EnvTLSKeyFile: p.KeyFile, enrollment.EnvNATSCertFile: natsCert}
}

// installFilesDir holds one set of install files, whose unit is the text "the unit".
func installFilesDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	file := func(text string) installfiles.File {
		sum := sha256.Sum256([]byte(text))
		return installfiles.File{SHA256: hex.EncodeToString(sum[:]), Bytes: int64(len(text))}
	}
	set := installfiles.Set{Version: 1, AgentVersion: "v1", ImageID: "sha256:" + strings.Repeat("0", 64), Image: file("the image"), Unit: file("the unit")}
	manifest, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{set.ImageName(): "the image", set.UnitName(): "the unit", installfiles.Manifest: string(manifest)} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// TestRunServesEnrollment (spec L2-M5-B12 T12): with the issuer away the backend starts, is live, and answers on
// the enrollment listener with the pin it logged; it stops cleanly, and no line holds a secret (AC1, AC4).
func TestRunServesEnrollment(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	env := validEnv(t, s, fakeCentrifugo(t).URL)
	for k, v := range enrollmentEnv(t, s.pki) {
		env[k] = v
	}
	env[config.EnvEnrollmentInstallDir] = installFilesDir(t)
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, nil, getenv(env), logs) }()
	logged := func(msg string) map[string]any {
		for _, l := range logs.lines(t) {
			if l["msg"] == msg {
				return l
			}
		}
		return nil
	}
	eventually(t, 15*time.Second, "both listeners logged", logs, func() bool {
		return logged("http listening") != nil && logged("enrollment listening") != nil
	})
	if code := get(fmt.Sprintf("http://%v/health/live", logged("http listening")["addr"])); code != http.StatusOK {
		t.Errorf("live = %d, want 200", code)
	}
	central, _ := logged("host management")["enrollment"].(map[string]any)
	if central["url"] != "https://192.0.2.10:8443" || central["problem"] != "" || central["not_after"] == nil {
		t.Errorf("the start line shows %v; want the published address, no problem and the certificate's end", central)
	}

	addr := fmt.Sprint(logged("enrollment listening")["addr"])
	peer := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true, //nolint:gosec // G402: the pin replaces the check
		VerifyConnection: func(c tls.ConnectionState) error {
			sum := sha256.Sum256(c.PeerCertificates[0].RawSubjectPublicKeyInfo)
			if pin := "sha256//" + base64.StdEncoding.EncodeToString(sum[:]); pin != central["pin"] {
				return fmt.Errorf("the pin is %s; want the logged %v", pin, central["pin"])
			}
			return nil
		}}}}
	token := issuer.NewToken().Reveal()
	resp, err := peer.Post("https://"+addr+"/api/v1/agents/enroll", "application/json", strings.NewReader(fmt.Sprintf(`{"token":%q,"publicKey":"UABC"}`, token)))
	if err != nil {
		t.Fatalf("enroll: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if want := `{"version":1,"error":"issuer_unavailable","tokenUnused":true}`; resp.StatusCode != http.StatusServiceUnavailable || strings.TrimSpace(string(body)) != want {
		t.Errorf("enroll: %d %s; want 503 %s", resp.StatusCode, body, want)
	}
	if resp, err = peer.Get("https://" + addr + "/install/docker-compose.yml"); err != nil {
		t.Fatalf("the agent unit: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "the unit" {
		t.Errorf("the agent unit: %d %s; want the file in %s", resp.StatusCode, body, config.EnvEnrollmentInstallDir)
	}

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}
	keyPEM, err := os.ReadFile(s.pki.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	for i, secret := range []string{token, enrollSecret, strings.Split(string(keyPEM), "\n")[1]} {
		if strings.Contains(logs.String(), secret) {
			t.Errorf("a log line holds secret #%d", i)
		}
	}
}

// postHook posts one Centrifugo subscribe-proxy body to the running binary, with the shared
// secret header when secret is not empty, and returns the status and body.
func postHook(t *testing.T, base, secret, channel string) (int, string) {
	t.Helper()
	return postHookTo(t, base+"/centrifugo/subscribe", secret, channel)
}

// postHookTo is postHook for either hook's URL.
func postHookTo(t *testing.T, url, secret, channel string) (int, string) {
	t.Helper()
	body := fmt.Sprintf(`{"client":"c-1","transport":"websocket","protocol":"json","encoding":"json","user":"admin","channel":%q}`, channel)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if secret != "" {
		req.Header.Set(api.HeaderProxySecret, secret)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading the body: %v", err)
	}
	return resp.StatusCode, string(b)
}

// T19 — the demand manager is wired in the binary: the three lease keys are read and logged at
// their configured values, the manager is constructed on the request client and started, and the
// shutdown order closes it cleanly before the process ends (spec MVP-M3-B09 AC7, AC8; §5).
// T34 — and MVP-M3-B10's two collaborators reach api.Deps through the same wiring: the hook
// answers an expiring allow for events:<host> with the shared secret, 401 without it, and — with
// no agent running — 503 for a logs: channel whose Acquire reached the real request client, which
// is what proves Demand is the manager and not a stand-in (spec MVP-M3-B10 AC7, plan step 9).
func TestRunWiresTheDemandManager(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	env := validEnv(t, s, fakeCentrifugo(t).URL)
	env[config.EnvStreamRenewInterval] = "15s"
	env[config.EnvStreamLeaseDefault] = "50s"
	env[config.EnvDemandEntryTTL] = "200s"

	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, nil, getenv(env), logs) }()
	var base string
	eventually(t, 10*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				base = fmt.Sprintf("http://%v", l["addr"])
				return true
			}
		}
		return false
	})

	if code, body := postHook(t, base, proxySecret, "events:host_01"); code != http.StatusOK ||
		!regexp.MustCompile(`^\{"result":\{"expire_at":\d{10}\}\}$`).MatchString(strings.TrimSpace(body)) {
		t.Errorf("events hook = %d %s, want 200 with an expire_at result", code, body)
	}
	if code, body := postHook(t, base, "", "events:host_01"); code != http.StatusUnauthorized || body != "" {
		t.Errorf("hook without the secret = %d %q, want 401 and an empty body", code, body)
	}
	cid := strings.Repeat("0123456789abcdef", 4)
	if code, body := postHook(t, base, proxySecret, "logs:host_01:"+cid); code != http.StatusServiceUnavailable || body != "" {
		t.Errorf("logs hook with no agent = %d %q, want 503 and an empty body", code, body)
	}

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Fatalf("run exited %d, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}

	var closedAt, stoppedAt = -1, -1
	allowed, unavailable := 0, 0
	for i, l := range logs.lines(t) {
		switch l["msg"] {
		case "centrifugo subscribe allowed":
			allowed++
		case "centrifugo subscribe unavailable":
			unavailable++
			if !strings.Contains(fmt.Sprint(l["error"]), "natsclient") {
				t.Errorf("unavailable line %v, want an error from the wired request client", l)
			}
		case "backend starting":
			cfg, _ := l["config"].(map[string]any)
			if cfg["stream_renew_interval"] != "15s" || cfg["stream_lease_default"] != "50s" ||
				cfg["demand_entry_ttl"] != "3m20s" {
				t.Errorf("backend starting config %v, want the three configured lease values", cfg)
			}
		case "demand manager closed":
			closedAt = i
		case "backend stopped":
			stoppedAt = i
		}
	}
	if allowed != 1 || unavailable != 1 {
		t.Errorf("%d allowed and %d unavailable subscribe lines, want exactly one of each\n%s", allowed, unavailable, logs)
	}
	if strings.Contains(logs.String(), proxySecret) {
		t.Errorf("the logs carry CENTRIFUGO_PROXY_SECRET")
	}
	if closedAt < 0 || stoppedAt < 0 || closedAt > stoppedAt {
		t.Errorf("`demand manager closed` at %d and `backend stopped` at %d; want the manager joined before the process ends\n%s",
			closedAt, stoppedAt, logs)
	}
}

// T-J — the stats path is wired in the binary (spec MVP-M3-B12 AC1, D4, D9, D12). A
// ContainerStats published on the agent's Core NATS subject is POSTed to Centrifugo on
// stats:<host>:<container> as the §40 envelope — proving the queue subscription, the converter,
// the stats-dedicated publish client and the channel builder are joined in run() — and the
// subscription is stopped before the process ends. The sample is republished each poll because
// Core NATS retains nothing: that is the agent's 1 s cadence, not a retry.
func TestRunWiresTheStatsSubscription(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	cf := fakeCentrifugo(t)
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, nil, getenv(validEnv(t, s, cf.URL)), logs) }()
	eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				return true
			}
		}
		return false
	})

	agent, err := s.admin()
	if err != nil {
		t.Fatalf("agent connect: %v", err)
	}
	defer agent.Close()
	cid := strings.Repeat("0123456789abcdef", 4)
	subject, err := subjects.TelemetryStats("host_01", cid)
	if err != nil {
		t.Fatalf("stats subject: %v", err)
	}
	sample, err := proto.Marshal(&messagingv1.ContainerStats{
		SchemaVersion: 1, HostId: "host_01", ContainerId: cid,
		TimestampUnixNano: time.Date(2026, 9, 7, 6, 50, 19, 0, time.UTC).UnixNano(),
		MemoryUsedBytes:   59653365, MemoryLimitBytes: 4080218931,
		NetworkRxBytesTotal: 81920, MemoryPercent: 1.46, OnlineCpus: 8,
	})
	if err != nil {
		t.Fatalf("marshalling the sample: %v", err)
	}
	channel := centrifugo.StatsChannel("host_01", cid)
	eventually(t, 15*time.Second, "a stats sample reaches the browser channel", logs, func() bool {
		if err := agent.Publish(subject, sample); err != nil {
			t.Fatalf("publish: %v", err)
		}
		_ = agent.FlushTimeout(2 * time.Second)
		return len(cf.payloads(channel)) > 0
	})

	// The payload is the §40 envelope, with the underivable rates as null rather than zero.
	got := cf.payloads(channel)[0]
	var env map[string]any
	if err := json.Unmarshal(got, &env); err != nil {
		t.Fatalf("decoding the published envelope %s: %v", got, err)
	}
	if env["version"] != float64(1) || env["type"] != "stats" || env["containerId"] != cid ||
		env["memoryUsedBytes"] != float64(59653365) {
		t.Errorf("envelope %s, want the §40 stats shape for %s", got, cid)
	}
	for _, key := range []string{"cpuPercent", "networkRxBytesPerSecond", "networkTxBytesPerSecond"} {
		v, present := env[key]
		if !present || v != nil {
			t.Errorf("%s = %v (present %v), want null: an underivable rate is never 0", key, v, present)
		}
	}
	if len(env) != 10 {
		t.Errorf("%d envelope keys, want §40's 10: %s", len(env), got)
	}

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Fatalf("run exited %d, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}
	var startedAt, stoppedAt, endedAt = -1, -1, -1
	for i, l := range logs.lines(t) {
		switch l["msg"] {
		case "stats subscription started":
			startedAt = i
			if l["queue_group"] != "backend-realtime-stats" {
				t.Errorf("stats subscription started on queue group %v, want backend-realtime-stats", l["queue_group"])
			}
			// M1 (spec L1-M2-B10 AC4) — the binary passes BACKEND_HOST_LANES's default: 8 lanes of
			// 8, and a shared buffer of 8 × 8 sized from them (D5).
			if l["host_lanes"] != float64(8) || l["lane_depth"] != float64(8) || l["pending_msgs"] != float64(64) {
				t.Errorf("stats subscription started with host_lanes %v, lane_depth %v, pending_msgs %v; want 8, 8 and 64",
					l["host_lanes"], l["lane_depth"], l["pending_msgs"])
			}
		case "stats subscription stopped":
			stoppedAt = i
		case "backend stopped":
			endedAt = i
		}
	}
	if startedAt < 0 || stoppedAt < startedAt || endedAt < stoppedAt {
		t.Errorf("stats started at %d, stopped at %d, process ended at %d; want that order\n%s",
			startedAt, stoppedAt, endedAt, logs)
	}
}

// T12 (spec L1-M2-B04) — the heartbeat consumer is wired in run() with the shared host
// registry: a heartbeat on registered host_01's subject is recorded and logged as first seen
// with its agent_session_id, the backend's committed subscribe grant covers the subscription
// (no permissions violation, D13), and the subscription stops after stats and before the
// process ends (§5). Republished each poll: Core NATS retains nothing (AC5).
func TestRunWiresTheHeartbeatConsumer(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	cf := fakeCentrifugo(t)
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, nil, getenv(validEnv(t, s, cf.URL)), logs) }()
	eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				return true
			}
		}
		return false
	})

	agent, err := s.admin()
	if err != nil {
		t.Fatalf("agent connect: %v", err)
	}
	defer agent.Close()
	subject, err := subjects.AgentHeartbeat("host_01")
	if err != nil {
		t.Fatalf("heartbeat subject: %v", err)
	}
	hb, err := proto.Marshal(&messagingv1.AgentHeartbeat{SchemaVersion: 1, HostId: "host_01", AgentId: "agent-host_01",
		AgentVersion: "1.4.0", SessionId: "b04-session", SentAtUnixNano: time.Now().UnixNano()})
	if err != nil {
		t.Fatalf("marshalling the heartbeat: %v", err)
	}
	eventually(t, 15*time.Second, "agent heartbeat first seen", logs, func() bool {
		if err := agent.Publish(subject, hb); err != nil {
			t.Fatalf("publish: %v", err)
		}
		_ = agent.FlushTimeout(2 * time.Second)
		for _, l := range logs.lines(t) {
			if l["msg"] == "agent heartbeat first seen" && l["host_id"] == "host_01" && l["agent_session_id"] == "b04-session" {
				return true
			}
		}
		return false
	})

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Fatalf("run exited %d, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}
	order := map[string]int{}
	for i, l := range logs.lines(t) {
		switch msg := l["msg"].(string); msg {
		case "nats permissions violation":
			t.Errorf("permissions violation logged: %v", l)
		case "heartbeat subscription started", "stats subscription stopped", "heartbeat subscription stopped",
			"jetstream events consumer stopped", "backend stopped":
			if _, seen := order[msg]; !seen {
				order[msg] = i
			}
		}
	}
	seq := []string{"heartbeat subscription started", "stats subscription stopped", "heartbeat subscription stopped",
		"jetstream events consumer stopped", "backend stopped"}
	prev := -1
	for _, msg := range seq {
		at, ok := order[msg]
		if !ok || at <= prev {
			t.Errorf("log order %v, want %v in that order\n%s", order, seq, logs)
			break
		}
		prev = at
	}
}

// T10 (spec L1-M2-B05) — the host status tracker is wired in run(): a healthy host_01 heartbeat
// reaches it through OnAccepted, /metrics shows host_01 online in exactly one of its four
// host_status series and one fresh host, the transition is logged, and on cancel the tracker
// stops after the heartbeat subscription and before the process ends (AC3, AC4; §5.5).
// T7 (spec L1-M2-B06 AC5, AC1) — REST shows host_01 unknown before the first heartbeat and online
// after; unknown → online publishes exactly one nine-key host_status on events:host_01; later
// heartbeats that change nothing publish nothing (a docker-down heartbeat is the in-order barrier
// that proves it without a sleep); and the publisher stops right after the tracker.
func TestRunWiresHostStatus(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	cf := fakeCentrifugo(t)
	go func() { codes <- run(ctx, nil, getenv(validEnv(t, s, cf.URL)), logs) }()
	var base string
	eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				base = fmt.Sprintf("http://%v", l["addr"])
				return true
			}
		}
		return false
	})

	token := loginThroughBinary(t, base, logs) // before any heartbeat: host_01 unknown, record fields null

	agent, err := s.admin()
	if err != nil {
		t.Fatalf("agent connect: %v", err)
	}
	defer agent.Close()
	subject, err := subjects.AgentHeartbeat("host_01")
	if err != nil {
		t.Fatalf("heartbeat subject: %v", err)
	}
	beat := func(docker messagingv1.DockerConnectivity) {
		hb, err := proto.Marshal(&messagingv1.AgentHeartbeat{SchemaVersion: 1, HostId: "host_01", AgentId: "agent-host_01",
			AgentVersion: "1.4.0", SessionId: "b05-session", SentAtUnixNano: time.Now().UnixNano(), DockerConnectivity: docker})
		if err != nil {
			t.Fatalf("marshalling the heartbeat: %v", err)
		}
		if err := agent.Publish(subject, hb); err != nil {
			t.Fatalf("publish: %v", err)
		}
		_ = agent.FlushTimeout(2 * time.Second)
	}
	want := map[string]uint64{metrics.ActiveAgentHeartbeats: 1}
	for _, st := range agents.Statuses() {
		want[statusSeries("host_01", st)] = 0
	}
	want[statusSeries("host_01", agents.StatusOnline)] = 1
	eventually(t, 15*time.Second, "host_01 online on /metrics", logs, func() bool {
		beat(messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED)
		got := scrape(t, base)
		for key, w := range want {
			if got[key] != w {
				return false
			}
		}
		return true
	})
	var changed bool
	for _, l := range logs.lines(t) {
		if l["msg"] == "host status changed" && l["host_id"] == "host_01" && l["from"] == "unknown" && l["to"] == "online" &&
			l["agent_session_id"] == "b05-session" {
			changed = true
		}
	}
	if !changed {
		t.Errorf("no host status changed line for host_01 unknown → online\n%s", logs)
	}

	eventsCh := centrifugo.EventsChannel("host_01")
	eventually(t, 5*time.Second, "host_status on events:host_01", logs, func() bool { return len(cf.payloads(eventsCh)) > 0 })
	var env map[string]any
	if err := json.Unmarshal(cf.payloads(eventsCh)[0], &env); err != nil {
		t.Fatalf("decoding %s: %v", cf.payloads(eventsCh)[0], err)
	}
	lastSeen, _ := env["lastSeenAt"].(string)
	_, offsetIsNumber := env["clockOffsetMs"].(float64)
	if len(env) != 9 || env["version"] != float64(1) || env["type"] != "host_status" || env["hostId"] != "host_01" ||
		env["status"] != "online" || fmt.Sprint(env["reasons"]) != "[]" || env["agentId"] != "agent-host_01" ||
		env["agentVersion"] != "1.4.0" || !offsetIsNumber || !regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$`).MatchString(lastSeen) {
		t.Errorf("host_status = %s, want the nine keys: online, [], agent-host_01, 1.4.0, a millisecond UTC lastSeenAt and a numeric clockOffsetMs",
			cf.payloads(eventsCh)[0])
	}
	beat(messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED)
	beat(messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED)
	if code, body := getSession(t, base+"/api/v1/hosts", token); code != http.StatusOK ||
		!strings.Contains(body, `"status":"online"`) || !strings.Contains(body, `"agentId":"agent-host_01"`) {
		t.Errorf("/api/v1/hosts after heartbeats = %d %s, want host_01 online with agentId agent-host_01", code, body)
	}
	beat(messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNAVAILABLE) // online → degraded: the barrier
	eventually(t, 5*time.Second, "the degraded host_status", logs, func() bool { return len(cf.payloads(eventsCh)) >= 2 })
	if got := cf.payloads(eventsCh); len(got) != 2 || !strings.Contains(string(got[1]), `"status":"degraded","reasons":["docker_unreachable"]`) {
		t.Errorf("events:host_01 holds %s, want exactly the online then the degraded envelope: a heartbeat that changes nothing publishes nothing", got)
	}

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Fatalf("run exited %d, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}
	seq := []string{"host status tracker started", "host status publisher started", "heartbeat subscription stopped",
		"host status tracker stopped", "host status publisher stopped", "backend stopped"}
	order := map[string]int{}
	for i, l := range logs.lines(t) {
		if msg, _ := l["msg"].(string); slices.Contains(seq, msg) {
			if _, seen := order[msg]; !seen {
				order[msg] = i
			}
		}
	}
	prev := -1
	for _, msg := range seq {
		at, ok := order[msg]
		if !ok || at <= prev {
			t.Errorf("log order %v, want %v in that order\n%s", order, seq, logs)
			break
		}
		prev = at
	}
}

// T6 (spec L1-M2-B07 AC1, AC3; D9, D10) — through run(), with every agent stopped: host_01, heard
// once and then offline, gets the exact offline 503 in under 1 s on six rapid GETs, which send one
// rpc.host_info probe between them; host_02, never heard (unknown), is still asked and gets the
// degraded 503; readiness stays 200.
func TestRunFailsFastForOfflineHostsAndStaysReady(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	env := validEnv(t, s, fakeCentrifugo(t).URL)
	path := filepath.Join(t.TempDir(), "persistence.json")
	doc := fmt.Sprintf(`{"users":[{"username":"admin","password_hash":%q}],"hosts":[{"host_id":"host_01","name":"One","description":""},`+
		`{"host_id":"host_02","name":"Two","description":""}]}`, fixtureHash())
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatalf("writing the persistence fixture: %v", err)
	}
	env[config.EnvPersistenceFile] = path
	env[config.EnvAgentHeartbeatInterval], env[config.EnvHostStaleAfter], env[config.EnvHostOfflineAfter] = "1s", "1500ms", "2s"
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, nil, getenv(env), logs) }()
	var base string
	eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				base = fmt.Sprintf("http://%v", l["addr"])
				return true
			}
		}
		return false
	})
	// The startup sweep asks both hosts in the background (spec L1-M2-B08 D9); its no-responders
	// must land before the deltas below are measured.
	awaitFirstSweep(t, logs)

	agent, err := s.admin()
	if err != nil {
		t.Fatalf("agent connect: %v", err)
	}
	subject, err := subjects.AgentHeartbeat("host_01")
	if err != nil {
		t.Fatalf("heartbeat subject: %v", err)
	}
	eventually(t, 10*time.Second, "host_01 heard", logs, func() bool {
		hb, err := proto.Marshal(&messagingv1.AgentHeartbeat{SchemaVersion: 1, HostId: "host_01", AgentId: "agent-host_01",
			AgentVersion: "1.4.0", SessionId: "b07-session", SentAtUnixNano: time.Now().UnixNano(),
			DockerConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED})
		if err != nil {
			t.Fatalf("marshalling the heartbeat: %v", err)
		}
		_ = agent.Publish(subject, hb)
		_ = agent.FlushTimeout(2 * time.Second)
		return scrape(t, base)[statusSeries("host_01", agents.StatusOnline)] == 1
	})
	agent.Close() // every agent stopped from here on
	eventually(t, 10*time.Second, "host_01 offline", logs, func() bool {
		return scrape(t, base)[statusSeries("host_01", agents.StatusOffline)] == 1
	})
	eventually(t, 5*time.Second, "ready 200 with every agent stopped", logs, func() bool {
		code, body := getSession(t, base+"/health/ready", "")
		return code == http.StatusOK && strings.Contains(body, `"status":"ready"`)
	})

	token := login(t, base)
	noResponders := func(hostID string) uint64 {
		return scrape(t, base)[metrics.NATSNoResponderTotal+`{host_id="`+hostID+`"}`]
	}
	before := noResponders("host_01")
	const offline = `{"version":1,"error":"host_unavailable","hostId":"host_01","hostStatus":"offline"}`
	for i := range 6 {
		start := time.Now()
		code, body := getSession(t, base+"/api/v1/hosts/host_01", token)
		if elapsed := time.Since(start); code != http.StatusServiceUnavailable || strings.TrimSpace(body) != offline || elapsed >= time.Second {
			t.Errorf("GET %d of host_01 = %d %s after %v, want 503 %s in under 1s", i, code, body, elapsed, offline)
		}
	}
	// The probe is detached, so its no-responder lands when it lands; nothing else asks host_01.
	eventually(t, 5*time.Second, "host_01's probe sent", logs, func() bool { return noResponders("host_01") > before })
	if n := noResponders("host_01") - before; n != 1 {
		t.Errorf("host_01's no-responder series rose by %d over six GETs, want exactly 1 (the probe)", n)
	}

	before = noResponders("host_02")
	const degraded = `{"version":1,"error":"host_unavailable","hostId":"host_02","hostStatus":"degraded"}`
	if code, body := getSession(t, base+"/api/v1/hosts/host_02/containers", token); code != http.StatusServiceUnavailable ||
		strings.TrimSpace(body) != degraded || noResponders("host_02") != before+1 {
		t.Errorf("host_02 (unknown) containers = %d %s with no-responders %d → %d, want 503 %s after one asked request",
			code, body, before, noResponders("host_02"), degraded)
	}

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Fatalf("run exited %d, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}
}

// T20–T21 (spec L1-M6-B18) — the binary mounts POST /mcp only when MCP_ENABLED is true: disabled,
// the path is ServeMux's 404; enabled, a missing bearer is 401 (AC2, AC1; D17). Since L1-M7-B21 the
// enabled leg loads a token store another store instance wrote: its token lists both registered
// hosts, a well-formed token never stored is 401, and no log line carries the token or its digest
// (spec L1-M7-B21 AC1, D13, D16).
func TestRunMountsMCPOnlyWhenEnabled(t *testing.T) {
	start := func(t *testing.T, env map[string]string) (string, *syncBuffer) {
		t.Helper()
		logs := &syncBuffer{}
		ctx, cancel := context.WithCancel(context.Background())
		codes := make(chan int, 1)
		go func() { codes <- run(ctx, nil, getenv(env), logs) }()
		t.Cleanup(func() {
			cancel()
			select {
			case code := <-codes:
				if code != 0 {
					t.Errorf("run exited %d, want 0\n%s", code, logs)
				}
			case <-time.After(20 * time.Second):
				t.Errorf("run did not return within 20s of cancel\n%s", logs)
			}
		})
		var base string
		eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
			for _, l := range logs.lines(t) {
				if l["msg"] == "http listening" {
					base = fmt.Sprintf("http://%v", l["addr"])
					return true
				}
			}
			return false
		})
		return base, logs
	}
	listHosts := func(t *testing.T, base, bearer string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/mcp",
			strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_hosts","arguments":{}}}`))
		if err != nil {
			t.Fatalf("request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Mcp-Protocol-Version", "2025-11-25")
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /mcp: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	t.Run("disabled", func(t *testing.T) {
		s := startNATS(t, nil, -1, t.TempDir())
		createStreams(t, s)
		base, _ := start(t, validEnv(t, s, fakeCentrifugo(t).URL))
		if code, body := listHosts(t, base, ""); code != http.StatusNotFound {
			t.Errorf("POST /mcp with MCP disabled = %d %s, want 404", code, body)
		}
	})

	t.Run("enabled", func(t *testing.T) {
		s := startNATS(t, nil, -1, t.TempDir())
		createStreams(t, s)
		env := validEnv(t, s, fakeCentrifugo(t).URL)
		path := filepath.Join(t.TempDir(), "persistence.json")
		doc := fmt.Sprintf(`{"users":[{"username":"admin","password_hash":%q}],"hosts":[{"host_id":"host_01","name":"One","description":""},`+
			`{"host_id":"host_02","name":"Two","description":""}]}`, fixtureHash())
		if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
			t.Fatalf("writing the persistence fixture: %v", err)
		}
		// Another store instance writes the file before start, so the binary proves it loads what a
		// store persisted (D13); the token is minted at run time (D-78).
		writer, err := persistence.OpenMCPTokens(env[config.EnvMCPTokenFile], nil)
		if err != nil {
			t.Fatalf("OpenMCPTokens: %v", err)
		}
		token, sum := auth.NewMCPToken()
		if _, err := writer.CreateMCPToken(t.Context(), persistence.MCPTokenInput{Label: "main test", Owner: "admin",
			ExpiresAt: time.Now().Add(24 * time.Hour), SHA256: sum}); err != nil {
			t.Fatalf("CreateMCPToken: %v", err)
		}
		env[config.EnvPersistenceFile], env[config.EnvMCPEnabled] = path, "true"
		base, logs := start(t, env)
		if !slices.ContainsFunc(logs.lines(t), func(l map[string]any) bool { return l["msg"] == "mcp endpoint enabled" }) {
			t.Errorf("no \"mcp endpoint enabled\" line\n%s", logs)
		}
		if code, body := listHosts(t, base, ""); code != http.StatusUnauthorized {
			t.Errorf("POST /mcp without a bearer = %d %s, want 401", code, body)
		}
		if code, body := listHosts(t, base, token); code != http.StatusOK ||
			!strings.Contains(body, `"hostId":"host_01"`) || !strings.Contains(body, `"hostId":"host_02"`) {
			t.Errorf("list_hosts with a stored token = %d %s, want 200 listing host_01 and host_02", code, body)
		}
		unknown, _ := auth.NewMCPToken()
		if code, body := listHosts(t, base, unknown); code != http.StatusUnauthorized {
			t.Errorf("list_hosts with a token never stored = %d %s, want 401", code, body)
		}
		if logged := logs.String(); strings.Contains(logged, token) || strings.Contains(logged, hex.EncodeToString(sum[:])) {
			t.Error("a log line carries the MCP token or its digest")
		}
	})
}

// T7 (spec L1-M1-B02) — invariant 8 through the binary. host_02's subjects carry a log batch, an
// event, a stream status and stats samples that all name host_01, each followed by legitimate
// host_01 traffic. Only the legitimate messages reach Centrifugo, all on host_01's channels; the
// legitimate batch reusing the spoof's batch_id still publishes, so no guard recorded the spoof
// (D1); and the rejections, across three consumers, log one line (AC1-AC4; D10, D11, H3).
// L1-M2-X06 T8: every spoof counts on host_02's host_mismatch series, never on host_01's (AC4).
func TestRunRejectsSpoofedTelemetry(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	cf := fakeCentrifugo(t)
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, nil, getenv(validEnv(t, s, cf.URL)), logs) }()
	var base string
	eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				base = fmt.Sprintf("http://%v", l["addr"])
				return true
			}
		}
		return false
	})

	nc, err := s.admin()
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	defer nc.Close()
	js, err := natsjs.New(nc)
	if err != nil {
		t.Fatalf("admin jetstream: %v", err)
	}
	const host1, host2 = "host_01", "host_02"
	c1, c2 := strings.Repeat("0123456789abcdef", 4), strings.Repeat("2", 64)
	subject := func(s string, err error) string {
		if err != nil {
			t.Fatalf("building a subject: %v", err)
		}
		return s
	}
	marshal := func(m proto.Message) []byte {
		data, err := proto.Marshal(m)
		if err != nil {
			t.Fatalf("marshalling: %v", err)
		}
		return data
	}
	// No Nats-Msg-Id: the stream-wide broker dedupe would swallow the reused batch_id (§7 gotcha 2).
	publish := func(subj string, m proto.Message) {
		pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
		defer pcancel()
		if _, err := js.Publish(pctx, subj, marshal(m)); err != nil {
			t.Fatalf("publishing to %s: %v", subj, err)
		}
	}
	batch := func(line string) *messagingv1.LogBatch {
		return &messagingv1.LogBatch{SchemaVersion: 1, BatchId: "b-spoof", HostId: host1, ContainerId: c1,
			StreamGeneration: "gen-01", Entries: []*messagingv1.LogEntry{
				{ContainerId: c1, Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte(line)}}}
	}
	event := func(id string) *messagingv1.DockerEvent {
		return &messagingv1.DockerEvent{SchemaVersion: 1, EventId: id, HostId: host1, ContainerId: c1, Action: "die"}
	}
	sample := func(memory uint64) []byte {
		return marshal(&messagingv1.ContainerStats{SchemaVersion: 1, HostId: host1, ContainerId: c1, MemoryUsedBytes: memory})
	}

	publish(subject(subjects.TelemetryLogs(host2, c2)), batch("spoofed line"))
	publish(subject(subjects.TelemetryLogs(host1, c1)), batch("legitimate line"))
	publish(subject(subjects.TelemetryEvents(host2)), event("evt-spoof"))
	publish(subject(subjects.TelemetryStreamStatus(host2, c2)), &messagingv1.StreamStatus{
		SchemaVersion: 1, StatusId: "st-spoof", HostId: host1, ContainerId: c1, StreamType: "logs",
		StreamGeneration: "gen-01", Kind: &messagingv1.StreamStatus_State{State: messagingv1.StreamState_STREAM_STATE_ENDED}})
	publish(subject(subjects.TelemetryEvents(host1)), event("evt-legit"))
	spoofStats, legitStats := subject(subjects.TelemetryStats(host2, c2)), subject(subjects.TelemetryStats(host1, c1))
	logsCh, eventsCh, statsCh := centrifugo.LogsChannel(host1, c1), centrifugo.EventsChannel(host1), centrifugo.StatsChannel(host1, c1)
	// Each durable is serial, so a legitimate message published after a spoof arrives after the
	// spoof was settled. Core NATS retains nothing, so the stats pair repeats until it lands.
	eventually(t, 15*time.Second, "the legitimate batch, event and sample reach host_01's channels", logs, func() bool {
		if err := nc.Publish(spoofStats, sample(666)); err != nil {
			t.Fatalf("publish: %v", err)
		}
		if err := nc.Publish(legitStats, sample(59653365)); err != nil {
			t.Fatalf("publish: %v", err)
		}
		_ = nc.FlushTimeout(2 * time.Second)
		return len(cf.payloads(logsCh)) > 0 && len(cf.payloads(eventsCh)) > 0 && len(cf.payloads(statsCh)) > 0
	})

	cf.mu.Lock()
	for channel, payloads := range cf.published {
		text := fmt.Sprint(payloads)
		switch {
		case channel == logsCh && (len(payloads) != 1 || !strings.Contains(text, "legitimate line")):
			t.Errorf("%s holds %s, want exactly the legitimate batch: the guard must not have recorded the spoof's batch_id", channel, text)
		case channel == eventsCh && (len(payloads) != 1 || strings.Contains(text, "evt-spoof")):
			t.Errorf("%s holds %s, want exactly the legitimate event", channel, text)
		case channel == statsCh && strings.Contains(text, `"memoryUsedBytes":666`):
			t.Errorf("%s holds the spoofed sample: %s", channel, text)
		case channel != logsCh && channel != eventsCh && channel != statsCh:
			t.Errorf("a publish on %s: %s; want host_01's three channels only", channel, text)
		}
	}
	cf.mu.Unlock()

	var lines []map[string]any
	for _, l := range logs.lines(t) {
		if l["msg"] == "telemetry rejected" {
			lines = append(lines, l)
		}
	}
	if len(lines) != 1 || lines[0][logging.KeyHostID] != host2 || lines[0]["reason"] != "host_mismatch" {
		t.Errorf("telemetry rejected lines %v, want exactly one with host_id %s and reason host_mismatch", lines, host2)
	}
	// Logs, events and stream status, plus at least one stats spoof; the payloads all named host_01.
	spoofed := rejectedSeries(host2, admission.ReasonHostMismatch)
	var got map[string]uint64
	eventually(t, 15*time.Second, spoofed+" >= 4", logs, func() bool { got = scrape(t, base); return got[spoofed] >= 4 })
	onlyRejected(t, got, spoofed)

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Fatalf("run exited %d, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}
}

// T8 (spec L1-M1-B03) — registry membership through the binary, against the one registry main.go
// loads ({host_01}). A subscribe to host_02's logs channel is refused with the 403 body: a 503
// would mean the hook reached Acquire or a nil registry. A consistent host_02 batch, event and
// sample never reach Centrifugo while host_01's counterparts do, and the three consumers log one
// unregistered_host line under host_02 (AC1, AC5; D3).
func TestRunRefusesAndAcksUnregisteredHost(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	cf := fakeCentrifugo(t)
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, nil, getenv(validEnv(t, s, cf.URL)), logs) }()
	var base string
	eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				base = fmt.Sprintf("http://%v", l["addr"])
				return true
			}
		}
		return false
	})

	const host1, host2 = "host_01", "host_02"
	c1, c2 := strings.Repeat("0123456789abcdef", 4), strings.Repeat("2", 64)
	if code, body := postHook(t, base, proxySecret, centrifugo.LogsChannel(host2, c2)); code != http.StatusOK ||
		strings.TrimSpace(body) != `{"error":{"code":403,"message":"forbidden"}}` {
		t.Errorf("subscribe to host_02's logs = %d %s, want 200 and the refusal", code, body)
	}

	nc, err := s.admin()
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	defer nc.Close()
	js, err := natsjs.New(nc)
	if err != nil {
		t.Fatalf("admin jetstream: %v", err)
	}
	subject := func(s string, err error) string {
		if err != nil {
			t.Fatalf("building a subject: %v", err)
		}
		return s
	}
	marshal := func(m proto.Message) []byte {
		data, err := proto.Marshal(m)
		if err != nil {
			t.Fatalf("marshalling: %v", err)
		}
		return data
	}
	publish := func(subj string, m proto.Message) { // no Nats-Msg-Id (§7 gotcha 4)
		pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
		defer pcancel()
		if _, err := js.Publish(pctx, subj, marshal(m)); err != nil {
			t.Fatalf("publishing to %s: %v", subj, err)
		}
	}
	batch := func(host, cid, line string) *messagingv1.LogBatch {
		return &messagingv1.LogBatch{SchemaVersion: 1, BatchId: "b-" + host, HostId: host, ContainerId: cid,
			StreamGeneration: "gen-01", Entries: []*messagingv1.LogEntry{
				{ContainerId: cid, Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte(line)}}}
	}
	event := func(host, cid, id string) *messagingv1.DockerEvent {
		return &messagingv1.DockerEvent{SchemaVersion: 1, EventId: id, HostId: host, ContainerId: cid, Action: "die"}
	}
	sample := func(host, cid string, memory uint64) []byte {
		return marshal(&messagingv1.ContainerStats{SchemaVersion: 1, HostId: host, ContainerId: cid, MemoryUsedBytes: memory})
	}

	publish(subject(subjects.TelemetryLogs(host2, c2)), batch(host2, c2, "unregistered line"))
	publish(subject(subjects.TelemetryLogs(host1, c1)), batch(host1, c1, "legitimate line"))
	publish(subject(subjects.TelemetryEvents(host2)), event(host2, c2, "evt-unregistered"))
	publish(subject(subjects.TelemetryEvents(host1)), event(host1, c1, "evt-legit"))
	unregStats, legitStats := subject(subjects.TelemetryStats(host2, c2)), subject(subjects.TelemetryStats(host1, c1))
	logsCh, eventsCh, statsCh := centrifugo.LogsChannel(host1, c1), centrifugo.EventsChannel(host1), centrifugo.StatsChannel(host1, c1)
	// Each durable is serial, so host_01's message arrives after host_02's was settled. Core NATS
	// retains nothing, so the stats pair repeats until it lands.
	eventually(t, 15*time.Second, "host_01's batch, event and sample reach its channels", logs, func() bool {
		if err := nc.Publish(unregStats, sample(host2, c2, 666)); err != nil {
			t.Fatalf("publish: %v", err)
		}
		if err := nc.Publish(legitStats, sample(host1, c1, 59653365)); err != nil {
			t.Fatalf("publish: %v", err)
		}
		_ = nc.FlushTimeout(2 * time.Second)
		return len(cf.payloads(logsCh)) > 0 && len(cf.payloads(eventsCh)) > 0 && len(cf.payloads(statsCh)) > 0
	})

	cf.mu.Lock()
	for channel, payloads := range cf.published {
		text := fmt.Sprint(payloads)
		switch {
		case channel == logsCh && (len(payloads) != 1 || !strings.Contains(text, "legitimate line")):
			t.Errorf("%s holds %s, want exactly host_01's batch", channel, text)
		case channel == eventsCh && (len(payloads) != 1 || strings.Contains(text, "evt-unregistered")):
			t.Errorf("%s holds %s, want exactly host_01's event", channel, text)
		case channel == statsCh && strings.Contains(text, `"memoryUsedBytes":666`):
			t.Errorf("%s holds host_02's sample: %s", channel, text)
		case channel != logsCh && channel != eventsCh && channel != statsCh:
			t.Errorf("a publish on %s: %s; want host_01's three channels only", channel, text)
		}
	}
	cf.mu.Unlock()

	var lines []map[string]any
	for _, l := range logs.lines(t) {
		if l["msg"] == "telemetry rejected" {
			lines = append(lines, l)
		}
	}
	if len(lines) != 1 || lines[0][logging.KeyHostID] != host2 || lines[0]["reason"] != "unregistered_host" {
		t.Errorf("telemetry rejected lines %v, want exactly one with host_id %s and reason unregistered_host", lines, host2)
	}
	// L1-M2-X06 T9: logs and events plus at least one stats sample, under the subject's
	// unregistered host as-is, never folded into "" (AC4; D2).
	unregistered := rejectedSeries(host2, admission.ReasonUnregisteredHost)
	var got map[string]uint64
	eventually(t, 15*time.Second, unregistered+" >= 3", logs, func() bool { got = scrape(t, base); return got[unregistered] >= 3 })
	onlyRejected(t, got, unregistered)

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Fatalf("run exited %d, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}
}

// writeRegistryLikeHostctl replaces path the way hostctl does: a temp sibling, written and closed,
// then renamed over it (scripts/hostctl/main.go). A rename that loses to the backend's
// open-read-close on Windows is retried, as an operator would re-run hostctl (spec L1-M3-B14 R2).
func writeRegistryLikeHostctl(t *testing.T, path string, data []byte) {
	t.Helper()
	tmp, err := os.CreateTemp(filepath.Dir(path), ".persistence.json.tmp-*")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	if _, err := tmp.Write(data); err != nil {
		t.Fatalf("writing %s: %v", tmp.Name(), err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatalf("closing %s: %v", tmp.Name(), err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		err := os.Rename(tmp.Name(), path)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("renaming over %s: %v", path, err)
		}
		t.Logf("rename over the registry retried (R2): %v", err)
	}
}

// L1-M3-B14 T12 — the Done-when clause through run(), with no restart: a host added to the registry
// file by rename appears unknown with null record fields and its counter series at 0, then online
// on a heartbeat; removed, it is 404, gone from the list, its refresh expires, its series leave
// /metrics, and its later heartbeat is refused (invariant 8); a malformed file is rejected once and
// changes nothing; re-added, it reads unknown again; the reloader stops before the demand manager
// (spec L1-M3-B14 AC1, AC2, AC3, AC4, AC5, AC7).
func TestRunReloadsTheHostRegistry(t *testing.T) {
	s := startNATS(t, nil, -1, t.TempDir())
	createStreams(t, s)
	env := validEnv(t, s, fakeCentrifugo(t).URL)
	env[config.EnvRegistryReloadInterval] = "1s"
	path := env[config.EnvPersistenceFile]
	registryDoc := func(hostIDs ...string) []byte {
		hs := make([]string, 0, len(hostIDs))
		for _, id := range hostIDs {
			hs = append(hs, fmt.Sprintf(`{"host_id":%q,"name":%q,"description":""}`, id, id))
		}
		return fmt.Appendf(nil, `{"users":[{"username":"admin","password_hash":%q}],"hosts":[%s]}`, fixtureHash(), strings.Join(hs, ","))
	}
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, nil, getenv(env), logs) }()
	var base string
	eventually(t, 15*time.Second, "http listening logged", logs, func() bool {
		for _, l := range logs.lines(t) {
			if l["msg"] == "http listening" {
				base = fmt.Sprintf("http://%v", l["addr"])
				return true
			}
		}
		return false
	})
	token := loginThroughBinary(t, base, logs)

	// The agents, as far as GET /api/v1/hosts/{id} and liveness need them.
	agent, err := s.admin()
	if err != nil {
		t.Fatalf("agent connect: %v", err)
	}
	defer agent.Close()
	for _, h := range []string{"host_01", "host_02"} {
		subject, err := subjects.AgentRPCHostInfo(h)
		if err != nil {
			t.Fatalf("host_info subject: %v", err)
		}
		if _, err := agent.Subscribe(subject, func(m *nats.Msg) {
			b, _ := proto.Marshal(&messagingv1.HostInfo{DockerVersion: "27.3.1"})
			_ = m.Respond(b)
		}); err != nil {
			t.Fatalf("subscribe %s: %v", subject, err)
		}
	}
	_ = agent.FlushTimeout(2 * time.Second)
	beat := func() {
		subject, _ := subjects.AgentHeartbeat("host_02")
		hb, _ := proto.Marshal(&messagingv1.AgentHeartbeat{SchemaVersion: 1, HostId: "host_02", AgentId: "agent-host_02",
			AgentVersion: "1.4.0", SessionId: "b14-session", SentAtUnixNano: time.Now().UnixNano(),
			DockerConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED})
		if err := agent.Publish(subject, hb); err != nil {
			t.Fatalf("publish: %v", err)
		}
		_ = agent.FlushTimeout(2 * time.Second)
	}
	host := func(id string) (int, string) { return getSession(t, base+"/api/v1/hosts/"+id, token) }
	unknownWithNullRecord := func() bool {
		code, body := host("host_02")
		return code == http.StatusOK && strings.Contains(body, `"status":"unknown"`) && strings.Contains(body, `"lastSeenAt":null`) &&
			strings.Contains(body, `"agentId":null`)
	}
	host02Series := func() []string {
		var out []string
		for k := range scrape(t, base) {
			if strings.Contains(k, `host_id="host_02"`) {
				out = append(out, k)
			}
		}
		slices.Sort(out)
		return out
	}

	// Added: visible within the interval, unknown with null record fields, its 1+7 series at 0.
	writeRegistryLikeHostctl(t, path, registryDoc("host_01", "host_02"))
	eventually(t, 10*time.Second, "host_02 visible and unknown", logs, unknownWithNullRecord)
	if _, list := getSession(t, base+"/api/v1/hosts", token); strings.Index(list, `"host_01"`) > strings.Index(list, `"host_02"`) {
		t.Errorf("/api/v1/hosts = %s, want host_01 then host_02, in file order", list)
	}
	got := scrape(t, base)
	if n, ok := got[metrics.NATSNoResponderTotal+`{host_id="host_02"}`]; !ok || n != 0 {
		t.Errorf("host_02 no-responder series = %d (present %t), want 0", n, ok)
	}
	for _, r := range admission.Reasons() {
		if n, ok := got[rejectedSeries("host_02", r)]; !ok || n != 0 {
			t.Errorf("host_02 %s series = %d (present %t), want 0", r, n, ok)
		}
	}
	eventually(t, 10*time.Second, "host_02 online on a heartbeat", logs, func() bool {
		beat()
		_, body := host("host_02")
		return strings.Contains(body, `"status":"online"`)
	})

	// Removed: 404, gone from the list, its refresh expires, its series retired.
	writeRegistryLikeHostctl(t, path, registryDoc("host_01"))
	eventually(t, 10*time.Second, "host_02 404", logs, func() bool {
		code, body := host("host_02")
		return code == http.StatusNotFound && strings.Contains(body, `"host_not_found"`)
	})
	if code, list := getSession(t, base+"/api/v1/hosts", token); code != http.StatusOK || strings.Contains(list, "host_02") || !strings.Contains(list, "host_01") {
		t.Errorf("/api/v1/hosts = %d %s, want host_01 only", code, list)
	}
	cid := strings.Repeat("0123456789abcdef", 4)
	if code, body := postHookTo(t, base+"/centrifugo/sub_refresh", proxySecret, "logs:host_02:"+cid); code != http.StatusOK ||
		strings.TrimSpace(body) != `{"result":{"expired":true}}` {
		t.Errorf("sub_refresh for a removed host = %d %s, want the expire reply", code, body)
	}
	if code, _ := host("host_01"); code != http.StatusOK {
		t.Errorf("host_01 = %d after host_02's removal, want 200", code)
	}
	eventually(t, 10*time.Second, "host_02's series gone from /metrics", logs, func() bool { return len(host02Series()) == 0 })
	beat() // admitted by nothing: the subject names a host the registry no longer holds
	unregistered := rejectedSeries("host_02", admission.ReasonUnregisteredHost)
	eventually(t, 10*time.Second, "host_02's late heartbeat counted unregistered", logs, func() bool { return scrape(t, base)[unregistered] >= 1 })
	if code, _ := host("host_02"); code != http.StatusNotFound || !slices.Equal(host02Series(), []string{unregistered}) {
		t.Errorf("after a late heartbeat host_02 = %d with series %v, want 404 and only %s", code, host02Series(), unregistered)
	}

	// Malformed: rejected once, nothing changes.
	writeRegistryLikeHostctl(t, path, []byte(`{"users":[`))
	rejected := func() (n int) {
		for _, l := range logs.lines(t) {
			if l["msg"] == "host registry rejected, keeping the previous registry" {
				n++
			}
		}
		return n
	}
	eventually(t, 10*time.Second, "the malformed file rejected", logs, func() bool { return rejected() == 1 })
	time.Sleep(2 * time.Second) // two more ticks over the same bytes
	if code, _ := host("host_01"); code != http.StatusOK || rejected() != 1 {
		t.Errorf("host_01 = %d with %d rejected lines after two more ticks, want 200 and exactly one", code, rejected())
	}

	// Re-added: unknown again, not its old online.
	writeRegistryLikeHostctl(t, path, registryDoc("host_01", "host_02"))
	eventually(t, 10*time.Second, "re-added host_02 unknown with null record fields", logs, unknownWithNullRecord)

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Fatalf("run exited %d, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of cancel\n%s", logs)
	}
	stoppedAt, closedAt, removals := -1, -1, 0
	for i, l := range logs.lines(t) {
		switch l["msg"] {
		case "backend starting":
			if cfg, _ := l["config"].(map[string]any); cfg["registry_reload_interval"] != "1s" {
				t.Errorf("backend starting config %v, want registry_reload_interval 1s", cfg)
			}
		case "host registry reloaded":
			if fmt.Sprint(l["removed"]) == "[host_02]" && l["users"] == "not reloaded" {
				removals++
			}
		case "host registry reload stopped":
			stoppedAt = i
		case "demand manager closed":
			closedAt = i
		}
	}
	if removals != 1 || stoppedAt < 0 || closedAt < 0 || stoppedAt > closedAt {
		t.Errorf("%d reloaded lines removing host_02; `host registry reload stopped` at %d, `demand manager closed` at %d; "+
			"want one, and the reloader stopped first\n%s", removals, stoppedAt, closedAt, logs)
	}
	if strings.Contains(logs.String(), fixtureHash()) {
		t.Error("a log line carries the registry's password hash")
	}
}
