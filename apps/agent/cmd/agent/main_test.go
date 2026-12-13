package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/config"
	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/natsclient"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// syncBuffer is a mutex-guarded log sink: nats callbacks may log after run returns.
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

// assertOneHostID fails unless every line run wrote is a JSON object whose top level carries
// host_id exactly once, as want. It walks tokens because json.Unmarshal into a map hides a
// duplicate; a nested host_id (agent starting's config group) is a separate object (spec
// MVP-M6-A16 D7). mustSee stops the sweep passing on output that never reached those lines.
func assertOneHostID(t *testing.T, out, want string, mustSee ...string) {
	t.Helper()
	seen := map[string]bool{}
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(line))
		if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
			t.Fatalf("a log line is not a JSON object: %s", line)
		}
		var msg string
		var hosts []string
		for dec.More() {
			tok, err := dec.Token()
			key, isKey := tok.(string)
			var value json.RawMessage
			if err != nil || !isKey || dec.Decode(&value) != nil {
				t.Fatalf("a log line does not decode as a JSON object: %s", line)
			}
			var s string
			_ = json.Unmarshal(value, &s)
			switch key {
			case "msg":
				msg = s
			case logging.KeyHostID:
				hosts = append(hosts, s)
			}
		}
		if len(hosts) != 1 || hosts[0] != want {
			t.Errorf("%q carries top-level host_id %q, want exactly one %q\n%s", msg, hosts, want, line)
		}
		seen[msg] = true
	}
	for _, m := range mustSee {
		if !seen[m] {
			t.Errorf("no %q line reached the sweep\n%s", m, out)
		}
	}
}

// validEnv is a production-shaped agent env: a tls:// URL, the CA that verifies it and the
// agent's .creds (spec L1-M1-X04 D3, D7).
func validEnv(url, ca, creds string) map[string]string {
	return map[string]string{
		config.EnvHostID: "host_01", config.EnvNATSURL: url, config.EnvNATSTLSCA: ca,
		config.EnvNATSCredsFile: creds, config.EnvHeartbeatInterval: "100ms",
		// The sampler is off unless a case turns it on: at the Go default every agent here would
		// open a second events subscription and a stream per running Fake container (spec
		// L1-M5-A04 R4).
		config.EnvStatsWindowMaxContainers: "0",
		// The archive collector likewise, on spec R4 of L1-M5-A04's precedent: at the Go default
		// every agent here would read its state key and every Fake container's log (spec L1-M8-A07
		// §6.6).
		config.EnvLogArchiveMaxContainers: "0",
		// The metrics publisher likewise, on the same precedent, though it is off with the sampler
		// anyway (spec L2-M1-A01 G4, D7).
		config.EnvMetricsResolution: "0",
	}
}

// testNATS is an in-process server run as production runs it — TLS required, operator mode
// (spec L1-M1-X04 D3, D8) — with the run-time .creds of the agent and an unrestricted observer.
type testNATS struct {
	*server.Server
	pki                       natstest.PKI
	agentCreds, observerCreds string
}

// startNATS starts the server, with JetStream when jetStream, trusting the agent with grants g.
func startNATS(t *testing.T, jetStream bool, g natsgrants.Grants) *testNATS {
	t.Helper()
	pki, op, o := natstest.NewPKI(t), natstest.NewOperator(t), natstest.Options(t)
	o.JetStream = jetStream
	op.Configure(o)
	natstest.RequireTLS(t, o, pki)
	return &testNATS{
		Server: natstest.Start(t, o), pki: pki,
		agentCreds: op.Creds(t, "agent-host_01", &g), observerCreds: op.Creds(t, "observer", nil),
	}
}

// env is validEnv for this server.
func (n *testNATS) env() map[string]string {
	return validEnv(natstest.URL(n.Server, "tls"), n.pki.CAFile, n.agentCreds)
}

// observer connects the unrestricted observer over verified TLS.
func (n *testNATS) observer() (*nats.Conn, error) {
	return nats.Connect(natstest.URL(n.Server, "tls"), nats.UserCredentials(n.observerCreds), nats.RootCAs(n.pki.CAFile))
}

// credsSecrets returns the JWT and the seed held in the .creds at path, for asserting that
// neither reaches a log line; neither is ever printed.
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

func getenv(env map[string]string) func(string) string {
	return func(k string) string { return env[k] }
}

func fakeOpener(eng docker.Engine, err error) dockerOpener {
	return func(context.Context, func(string) string) (docker.Engine, error) { return eng, err }
}

// T2 — a bad HOST_ID or LOG_LEVEL exits 2 fast and loudly, before anything dials NATS (AC1, AC2).
// A02 T7 adds Docker to the same ordering: a malformed DOCKER_HOST exits 2 and an unreachable
// daemon exits 1, both before NATS (MVP-M1-A02 AC3, D4).
func TestRunExitsTwoBeforeDialing(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	unavailable := fakeOpener(nil, fmt.Errorf("%w at tcp://127.0.0.1:1: refused", docker.ErrUnavailable))
	creds := filepath.Join(t.TempDir(), "agent.creds")
	if err := os.WriteFile(creds, []byte("never read: run fails before it dials\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ca := natstest.NewPKI(t).CAFile
	rows := []struct {
		name, key, value string
		open             dockerOpener
		wantCode         int
		wantInLine       string
		jsonError        bool
	}{
		{"invalid_host_id", config.EnvHostID, "host.example.com", fakeOpener(&docker.Fake{}, nil), 2, config.EnvHostID, true},
		{"invalid_log_level", logging.LevelEnv, "loud", fakeOpener(&docker.Fake{}, nil), 2, logging.LevelEnv, false},
		{"invalid_docker_host", docker.EnvHost, "not-a-url", openDocker, 2, docker.EnvHost, true},
		{"docker_unavailable", "", "", unavailable, 1, "docker unavailable", true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			env := validEnv("tls://"+ln.Addr().String(), ca, creds)
			if r.key != "" {
				env[r.key] = r.value
			}
			out := &syncBuffer{}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			start := time.Now()
			if code := run(ctx, getenv(env), out, r.open); code != r.wantCode || time.Since(start) > 2*time.Second {
				t.Errorf("run exited %d after %v, want %d within 2s\n%s", code, time.Since(start), r.wantCode, out)
			}
			named := false
			for _, line := range strings.Split(out.String(), "\n") {
				if strings.Contains(line, r.wantInLine) && (!r.jsonError || strings.Contains(line, `"level":"ERROR"`)) {
					named = true
				}
			}
			if !named {
				t.Errorf("no error line contains %s\n%s", r.wantInLine, out)
			}
			if strings.Contains(out.String(), `"msg":"nats connected"`) {
				t.Errorf("run connected to NATS before failing\n%s", out)
			}
			_ = ln.(*net.TCPListener).SetDeadline(time.Now().Add(100 * time.Millisecond))
			if conn, err := ln.Accept(); err == nil {
				_ = conn.Close()
				t.Error("run dialled NATS before rejecting its configuration")
			}
		})
	}
}

// L1-M1-A01 T15 — a production-shaped env (tls://, CA, the agent's own .creds, no password)
// naming the wrong server exits 1 on the TLS refusal, never connecting. It also proves main
// wires TLSRequired and TLSServerName: dropped, the client verifies 127.0.0.1 and connects
// (spec L1-M1-A01 AC1, AC4, D5).
func TestRunExitsOneOnTLSRefusal(t *testing.T) {
	pki, op, o := natstest.NewPKI(t), natstest.NewOperator(t), natstest.Options(t)
	op.Configure(o)
	natstest.RequireTLS(t, o, pki)
	s := natstest.Start(t, o)
	f, err := natsgrants.Load("../../../../" + natsgrants.Path)
	if err != nil {
		t.Fatalf("loading the committed grants: %v", err)
	}
	g, err := f.RenderAgent("host_01")
	if err != nil {
		t.Fatalf("rendering the agent grants: %v", err)
	}
	env := map[string]string{
		config.EnvHostID: "host_01", config.EnvNATSURL: natstest.URL(s, "tls"),
		config.EnvNATSCredsFile: op.Creds(t, "agent-host_01", &g), config.EnvNATSTLSCA: pki.CAFile,
		config.EnvNATSTLSServerName: "wrong.invalid", config.EnvHeartbeatInterval: "100ms",
	}
	out := &syncBuffer{}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if code := run(ctx, getenv(env), out, fakeOpener(&docker.Fake{}, nil)); code != 1 || ctx.Err() != nil {
		t.Errorf("run exited %d (ctx %v), want 1 before the context ends\n%s", code, ctx.Err(), out)
	}
	if text := out.String(); strings.Contains(text, `"msg":"nats connected"`) ||
		!strings.Contains(text, `"level":"ERROR","msg":"nats tls refused"`) {
		t.Errorf("want an Error \"nats tls refused\" line and never \"nats connected\"\n%s", text)
	}
}

// L1-M3-A02 T4 — run hands natsclient every connection field config loaded, the three WAN
// settings included, and leaves the reconnect and drain fields to natsclient's defaults; a field
// dropped from natsOptions fails here (AC2, D10).
func TestNATSOptionsCarriesConfig(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	urls := []string{"tls://a.example:4222", "tls://b.example:4222"}
	cfg := config.Config{
		HostID: "host_07", AgentID: "host_07", NATSURLs: urls, CredsFile: "agent.creds",
		TLSCert: "cert.pem", TLSKey: "key.pem", TLSCA: "ca.pem", TLSServerName: "nats.example", TLSRequired: true,
		NATSConnectTimeout: 7 * time.Second, NATSPingInterval: 9 * time.Second, NATSMaxPingsOut: 4,
	}
	want := natsclient.Options{
		URLs: urls, CredsFile: "agent.creds", TLSCert: "cert.pem", TLSKey: "key.pem", TLSCA: "ca.pem",
		TLSRequired: true, TLSServerName: "nats.example", HostID: "host_07", Logger: log,
		ConnectTimeout: 7 * time.Second, PingInterval: 9 * time.Second, MaxPingsOut: 4,
	}
	if got := natsOptions(cfg, log); !reflect.DeepEqual(got, want) {
		t.Errorf("natsOptions =\n%+v\nwant\n%+v", got, want)
	}
}

// T9 — the binary heartbeats with its version, and a cancel stops the heartbeat, drains and
// closes the connection and exits 0; no .creds content reaches a log line (AC1, AC2, AC4;
// spec L1-M1-X04 AC4).
// A02 T8: docker_connectivity comes from the engine's probe (MVP-M1-A02 AC4).
// A03 T5: run registers the RPC handlers, so host_info answers UNSPECIFIED (MVP-M1-A03 AC5).
func TestRunHeartbeatsAndShutsDownGracefully(t *testing.T) {
	subject, err := subjects.AgentHeartbeat("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	hostInfo, err := subjects.AgentRPCHostInfo("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	inbox, err := subjects.InboxPrefix("host_01")
	if err != nil {
		t.Fatalf("inbox prefix: %v", err)
	}
	s := startNATS(t, false, natsgrants.Grants{
		Publish:   []string{subject},
		Subscribe: []string{inbox + ".>", strings.TrimSuffix(hostInfo, "host_info") + ">"},
		Responses: &natsgrants.Responses{Max: 1, TTL: 2 * time.Minute},
	})
	obs, err := s.observer()
	if err != nil {
		t.Fatalf("observer connect: %v", err)
	}
	defer obs.Close()
	ch := make(chan *nats.Msg, 64)
	if _, err := obs.ChanSubscribe(subject, ch); err != nil {
		t.Fatalf("observer subscribe: %v", err)
	}
	if err := obs.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("observer flush: %v", err)
	}

	env := s.env()
	env[logging.LevelEnv] = "debug"
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	eng := &docker.Fake{Info: &messagingv1.HostInfo{DockerVersion: "test"}}
	go func() { codes <- run(ctx, getenv(env), logs, fakeOpener(eng, nil)) }()

	decode := func(m *nats.Msg) *messagingv1.AgentHeartbeat {
		var hb messagingv1.AgentHeartbeat
		if err := proto.Unmarshal(m.Data, &hb); err != nil {
			t.Fatalf("heartbeat does not decode: %v", err)
		}
		return &hb
	}
	for i := 0; i < 2; i++ {
		select {
		case m := <-ch:
			if hb := decode(m); hb.GetAgentVersion() != "dev" || hb.GetHostId() != "host_01" ||
				hb.GetDockerConnectivity() != messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED {
				t.Errorf("heartbeat %d: agent_version %q host_id %q docker_connectivity %v, want dev, host_01 and CONNECTED",
					i, hb.GetAgentVersion(), hb.GetHostId(), hb.GetDockerConnectivity())
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("heartbeat %d not received\n%s", i, logs)
		}
	}

	// The SUB may not have reached the server yet, so retry no-responders for up to 3 s (G2).
	var info messagingv1.HostInfo
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		m, err := obs.Request(hostInfo, nil, 2*time.Second)
		if errors.Is(err, nats.ErrNoResponders) && time.Now().Before(deadline) {
			continue
		}
		if err != nil {
			t.Fatalf("host_info request: %v\n%s", err, logs)
		}
		if err := proto.Unmarshal(m.Data, &info); err != nil {
			t.Fatalf("host_info reply does not decode: %v", err)
		}
		break
	}
	if info.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED || info.GetDockerVersion() != "test" {
		t.Errorf("host_info reply %v, want UNSPECIFIED with the engine's docker_version", &info)
	}

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
		}
	case <-time.After(7 * time.Second):
		t.Fatalf("run did not return within 7s of cancel\n%s", logs)
	}
	stoppedAt := time.Now().UnixNano()
	for deadline := time.Now().Add(2 * time.Second); s.NumClients() != 1; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("server still has %d clients, want only the observer", s.NumClients())
		}
	}
	for quiet := time.After(300 * time.Millisecond); ; {
		select {
		case m := <-ch:
			if hb := decode(m); hb.GetSentAtUnixNano() > stoppedAt {
				t.Error("a heartbeat was sent after run returned")
			}
			continue
		case <-quiet:
		}
		break
	}

	text := logs.String()
	var starting bool
	secrets := credsSecrets(t, s.agentCreds)
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, `"msg":"agent starting"`) && strings.Contains(line, `"nats_creds_file":"`) &&
			!strings.Contains(line, `"nats_creds_file":""`) {
			starting = true
		}
		for _, secret := range secrets {
			if strings.Contains(line, secret) {
				t.Error("a log line contains the agent's .creds JWT or seed") // never print the line: it holds the secret
			}
		}
	}
	if !starting || !strings.Contains(text, `"msg":"agent stopped"`) {
		t.Errorf("logs lack an agent starting line naming the .creds path, or agent stopped\n%s", text)
	}
	// A16 T5: client.go, heartbeat.go and D7's nested config host_id (MVP-M6-A16 AC2).
	assertOneHostID(t, text, "host_01", "agent starting", "nats connected", "heartbeat published")
}

// slowListEngine is the Fake with ListContainers held for a second, ctx-bounded: long enough for
// a 300 ms responses grant to expire before the agent replies (spec L1-M2-A03 G6).
type slowListEngine struct{ *docker.Fake }

func (e slowListEngine) ListContainers(ctx context.Context) (*messagingv1.ListContainersResponse, error) {
	select {
	case <-time.After(time.Second):
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: %v", docker.ErrUnavailable, ctx.Err())
	}
	return e.Fake.ListContainers(ctx)
}

// L1-M2-A03 T2 — through run(): a reply refused after its responses TTL is dropped while the
// agent keeps running to a clean exit 0, and a violation on a subject the identity was never
// granted (HOST_ID host_02 on host_01's .creds, invariant 7) still exits 1 (AC1, AC2; D1, D5).
func TestRunPermissionViolations(t *testing.T) {
	heartbeat, err := subjects.AgentHeartbeat("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	hostInfo, err := subjects.AgentRPCHostInfo("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	list, err := subjects.AgentRPCContainersList("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	inbox, err := subjects.InboxPrefix("host_01")
	if err != nil {
		t.Fatalf("inbox prefix: %v", err)
	}
	hasLine := func(text, msg, fragment string) bool {
		for _, line := range strings.Split(text, "\n") {
			if strings.Contains(line, `"msg":"`+msg+`"`) && strings.Contains(line, fragment) {
				return true
			}
		}
		return false
	}
	rows := []struct {
		name, hostID string
		ttl          time.Duration
		want         int
	}{
		{"late_reply_keeps_running", "host_01", 300 * time.Millisecond, 0},
		{"other_host_subject_exits_one", "host_02", 2 * time.Minute, 1},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			s := startNATS(t, false, natsgrants.Grants{ // TestRunHeartbeatsAndShutsDownGracefully's shape, rendered for host_01
				Publish:   []string{heartbeat},
				Subscribe: []string{inbox + ".>", strings.TrimSuffix(hostInfo, "host_info") + ">"},
				Responses: &natsgrants.Responses{Max: 1, TTL: r.ttl},
			})
			env := s.env()
			env[config.EnvHostID] = r.hostID
			logs := &syncBuffer{}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			codes := make(chan int, 1)
			go func() { codes <- run(ctx, getenv(env), logs, fakeOpener(slowListEngine{&docker.Fake{}}, nil)) }()

			if r.want == 0 {
				obs, err := s.observer()
				if err != nil {
					t.Fatalf("observer connect: %v", err)
				}
				defer obs.Close()
				// No-responders until the SUB reaches the server (G2); after that the held reply is refused.
				for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(50 * time.Millisecond) {
					_, err = obs.Request(list, nil, 2*time.Second)
					if !errors.Is(err, nats.ErrNoResponders) || time.Now().After(deadline) {
						break
					}
				}
				if !errors.Is(err, nats.ErrTimeout) {
					t.Fatalf("containers.list request: %v, want nats.ErrTimeout (the late reply is dropped)\n%s", err, logs)
				}
				for deadline := time.Now().Add(2 * time.Second); !hasLine(logs.String(), "nats late reply dropped", `"dropped":1`); time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("no drop line with dropped 1 within 2s\n%s", logs)
					}
				}
				select {
				case code := <-codes:
					t.Fatalf("run exited %d after a late reply, want it still running\n%s", code, logs)
				default:
				}
				cancel()
			}
			select {
			case code := <-codes:
				if code != r.want || (r.want == 1 && ctx.Err() != nil) {
					t.Errorf("run exited %d (ctx %v), want %d\n%s", code, ctx.Err(), r.want, logs)
				}
			case <-time.After(15 * time.Second):
				t.Fatalf("run did not return\n%s", logs)
			}
			const stop = "agent stopping on fatal nats error"
			if text := logs.String(); r.want == 1 && !hasLine(text, stop, "permissions violation") || r.want == 0 && hasLine(text, stop, "") {
				t.Errorf("want a %q line naming a permissions violation exactly when run exits 1\n%s", stop, text)
			}
		})
	}
}

// A07 fixtures: a 64-hex container id and one multiplexed stdout frame per line, exactly as
// the daemon writes them, so the real demultiplexer and batcher run in this test.
const logContainer = "b1c2d3e4f5a60718293a4b5c6d7e8f90b1c2d3e4f5a60718293a4b5c6d7e8f90"

func framedBytes(lines ...string) []byte {
	var buf bytes.Buffer
	for _, line := range lines {
		payload := []byte("2026-09-16T10:00:00.000000001Z " + line + "\n")
		header := make([]byte, 8)
		header[0] = 1                                                // stdout
		binary.BigEndian.PutUint32(header[4:], uint32(len(payload))) //nolint:gosec // G115: test fixtures are small
		buf.Write(header)
		buf.Write(payload)
	}
	return buf.Bytes()
}

// holdingBody serves its frames and then stays open until it is closed, so a test can observe
// a stream while it is still running rather than one that has already reached EOF. Close
// announces itself on closing and then waits on hold before releasing the reader, which is
// what lets T18 inspect the agent while the registry's teardown is mid-flight.
type holdingBody struct {
	data    []byte
	off     int
	release chan struct{}
	closing chan<- struct{}
	hold    <-chan struct{}
	once    sync.Once
}

func (b *holdingBody) Read(p []byte) (int, error) {
	if b.off < len(b.data) {
		n := copy(p, b.data[b.off:])
		b.off += n
		return n, nil
	}
	<-b.release
	return 0, io.EOF
}

func (b *holdingBody) Close() error {
	b.once.Do(func() {
		if b.closing != nil {
			b.closing <- struct{}{}
		}
		if b.hold != nil {
			<-b.hold
		}
		close(b.release)
	})
	return nil
}

// endingBody serves its frames, then holds the stream open until eof is closed — the
// container's own exit — and only then reports EOF, as the daemon's follow body does on a
// natural exit. Close releases the reader too, so a shutdown never waits on the test.
type endingBody struct {
	data   []byte
	off    int
	eof    <-chan struct{}
	closed chan struct{}
	once   sync.Once
}

func (b *endingBody) Read(p []byte) (int, error) {
	if b.off < len(b.data) {
		n := copy(p, b.data[b.off:])
		b.off += n
		return n, nil
	}
	select {
	case <-b.eof:
	case <-b.closed:
	}
	return 0, io.EOF
}

func (b *endingBody) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}

func holdingLogSource(closing chan<- struct{}, hold <-chan struct{}, lines ...string) func() io.ReadCloser {
	data := framedBytes(lines...)
	return func() io.ReadCloser {
		return &holdingBody{data: data, release: make(chan struct{}), closing: closing, hold: hold}
	}
}

// startLogJetStream runs an in-process JetStream server carrying the agent grants
// (deploy/nats/permissions.json agent_template), and provisions OBS_LOGS as `make up` does.
// Since MVP-M3-A13 the agent also publishes on the two OBS_EVENTS subjects, so the grants
// carry them too; createAgentEventsStream provisions that stream for the case that needs it.
func startLogJetStream(t *testing.T) (*testNATS, jetstream.Stream) {
	t.Helper()
	logSubject, err := subjects.TelemetryLogs("host_01", logContainer)
	if err != nil {
		t.Fatalf("logs subject: %v", err)
	}
	eventsSubject, err := subjects.TelemetryEvents("host_01")
	if err != nil {
		t.Fatalf("events subject: %v", err)
	}
	statusSubject, err := subjects.TelemetryStreamStatus("host_01", logContainer)
	if err != nil {
		t.Fatalf("stream status subject: %v", err)
	}
	hostInfo, err := subjects.AgentRPCHostInfo("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	heartbeat, err := subjects.AgentHeartbeat("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	inbox, err := subjects.InboxPrefix("host_01")
	if err != nil {
		t.Fatalf("inbox prefix: %v", err)
	}
	s := startNATS(t, true, natsgrants.Grants{
		Publish: []string{
			strings.TrimSuffix(logSubject, logContainer) + ">", heartbeat, eventsSubject,
			strings.TrimSuffix(statusSubject, logContainer) + ">",
		},
		Subscribe: []string{inbox + ".>", strings.TrimSuffix(hostInfo, "host_info") + ">"},
		Responses: &natsgrants.Responses{Max: 1, TTL: 2 * time.Minute},
	})
	nc, err := s.observer()
	if err != nil {
		t.Fatalf("observer connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("observer jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "OBS_LOGS", Subjects: []string{subjects.TelemetryLogsAll}, MaxBytes: 1 << 20,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("creating the logs stream: %v", err)
	}
	return s, st
}

// T18 — the shutdown ordering MVP-M2-A07 D7 fixed, preserved through the move into the
// registry (spec MVP-M3-A08 D13, AC4, AC7): run joins every drain goroutine before it closes
// the NATS connection those goroutines publish on. Recorded rather than slept for — the
// Docker body's Close blocks the registry's teardown, and while it is blocked the agent still
// answers an RPC, which it can only do on an open connection. Once run has returned, the same
// request finds no responder.
func TestRunClosesRegistryBeforeNATS(t *testing.T) {
	s, st := startLogJetStream(t)
	hostInfo, err := subjects.AgentRPCHostInfo("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	obs, err := s.observer()
	if err != nil {
		t.Fatalf("observer connect: %v", err)
	}
	t.Cleanup(obs.Close)
	askAgent := func() error {
		_, reqErr := obs.Request(hostInfo, nil, 2*time.Second)
		return reqErr
	}

	closing := make(chan struct{}, 1)
	hold := make(chan struct{})
	env := s.env()
	eng := &docker.Fake{
		LogSource: holdingLogSource(closing, hold, "a line"),
		Containers: []*messagingv1.ContainerDetail{{Container: &messagingv1.ContainerSummary{
			ContainerId: logContainer, State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING,
		}}},
	}
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, getenv(env), logs, fakeOpener(eng, nil)) }()

	// Wait for the agent to be answering, so the probe below measures shutdown, not startup.
	for deadline := time.Now().Add(15 * time.Second); askAgent() != nil; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the agent never answered host_info\n%s", logs)
		}
	}

	// Since MVP-M3-A10 retired the AGENT_LOG_CONTAINER_ID bootstrap, the binary opens no
	// Docker source until something asks: this rpc.logs.start is the whole demand, and it is
	// also the only end-to-end proof that run wires the six subjects to the registry and the
	// registry's adapter through to the Engine.
	startSubject, err := subjects.AgentRPCLogsStart("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	startPayload, err := proto.Marshal(&messagingv1.StartStreamRequest{
		RequestId: "r-start", RequesterId: "test_requester", HostId: "host_01", ContainerId: logContainer,
		StreamType: "logs", LeaseSeconds: 45, TailLines: 500, IncludeStdout: true, IncludeStderr: true,
	})
	if err != nil {
		t.Fatalf("marshal start: %v", err)
	}
	startMsg, err := obs.Request(startSubject, startPayload, 5*time.Second)
	if err != nil {
		t.Fatalf("rpc.logs.start: %v\n%s", err, logs)
	}
	var started messagingv1.StreamControlResponse
	if err := proto.Unmarshal(startMsg.Data, &started); err != nil {
		t.Fatalf("the start reply does not decode: %v", err)
	}
	if !started.GetAccepted() || started.GetStreamGeneration() == "" {
		t.Fatalf("rpc.logs.start replied %v, want accepted with a generation\n%s", &started, logs)
	}

	// MVP-M2-A06/A07's end-to-end contract, now reached through the wire: the frames that
	// source serves become a decodable LogBatch on OBS_LOGS.
	infoCtx, cancelInfo := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelInfo()
	for {
		info, infoErr := st.Info(infoCtx)
		if infoErr != nil {
			t.Fatalf("stream info: %v\n%s", infoErr, logs)
		}
		if info.State.Msgs > 0 {
			break
		}
		if infoCtx.Err() != nil {
			t.Fatalf("no batch reached the logs stream within 15s\n%s", logs)
		}
		time.Sleep(20 * time.Millisecond)
	}
	raw, err := st.GetMsg(infoCtx, 1)
	if err != nil {
		t.Fatalf("GetMsg: %v", err)
	}
	var batch messagingv1.LogBatch
	if err := proto.Unmarshal(raw.Data, &batch); err != nil {
		t.Fatalf("the stored batch does not decode: %v", err)
	}
	if batch.GetHostId() != "host_01" || batch.GetContainerId() != logContainer ||
		batch.GetStreamGeneration() != started.GetStreamGeneration() || len(batch.GetEntries()) == 0 {
		t.Errorf("stored batch %v, want host_01's %s on generation %s carrying the streamed line",
			&batch, logContainer[:12], started.GetStreamGeneration())
	}

	cancel()
	select {
	case <-closing:
	case <-time.After(15 * time.Second):
		t.Fatalf("the registry never began closing the Docker source\n%s", logs)
	}
	// run is now causally blocked: reg.Close cannot return until this test releases the
	// source, and client.Close is behind it. Throughout that window the agent must still be
	// serving on its connection. The window is 500 ms against the ~20 ms the wrong order
	// needs to drop the connection (measured: with reg.Close moved after client.Close, the
	// server reports the agent gone ~20 ms after the cancel and every probe below fails), so
	// the margin is the assertion, not the timing.
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if err := askAgent(); err != nil {
			t.Fatalf("the agent stopped answering while the registry was still closing its source: "+
				"the NATS connection was closed before the drain goroutine was joined: %v\n%s", err, logs)
		}
		if n := s.NumClients(); n < 2 {
			t.Fatalf("the server holds %d connections while the registry is still closing its "+
				"source: the agent's connection went first\n%s", n, logs)
		}
	}
	releasedAt := time.Now()
	close(hold)

	select {
	case code := <-codes:
		if code != 0 {
			t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("run did not return within 15s of releasing the source\n%s", logs)
	}
	// The other half of the ordering: the connection goes only after the source was released,
	// never before.
	if err := askAgent(); !errors.Is(err, nats.ErrNoResponders) {
		t.Errorf("host_info %v after run returned (source released at %s), want ErrNoResponders — "+
			"the connection should be closed by now", err, releasedAt.Format(time.RFC3339Nano))
	}
}

// A13 fixtures. The daemon's event NDJSON is written by hand rather than marshalled from the
// SDK type: the docker-sdk-only gate forbids this package importing github.com/moby/moby,
// test files included, and encoding/json matches the field names case-insensitively.
func daemonEventJSON(action, containerID string, at time.Time) []byte {
	return []byte(fmt.Sprintf(
		`{"Type":"container","Action":%q,"Actor":{"ID":%q,"Attributes":{"name":"web-1","image":"busybox:1.36"}},`+
			`"scope":"local","time":%d,"timeNano":%d}`+"\n",
		action, containerID, at.Unix(), at.UnixNano()))
}

// recordingEngine is the Fake with one method watched: A13's contract is that the agent opens
// the events subscription exactly once, at startup, with no lease and no RPC behind it.
type recordingEngine struct {
	*docker.Fake
	mu    sync.Mutex
	opens []docker.EventOptions
}

func (e *recordingEngine) OpenEvents(ctx context.Context, opts docker.EventOptions) (*docker.EventStream, error) {
	e.mu.Lock()
	e.opens = append(e.opens, opts)
	e.mu.Unlock()
	return e.Fake.OpenEvents(ctx, opts)
}

func (e *recordingEngine) opened() []docker.EventOptions {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]docker.EventOptions(nil), e.opens...)
}

// createAgentEventsStream provisions OBS_EVENTS as deploy/nats/streams/OBS_EVENTS.json does.
func createAgentEventsStream(t *testing.T, s *testNATS) jetstream.Stream {
	t.Helper()
	nc, err := s.observer()
	if err != nil {
		t.Fatalf("observer connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("observer jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     "OBS_EVENTS",
		Subjects: []string{subjects.TelemetryEventsAll, subjects.TelemetryStreamStatusAll},
		MaxBytes: 1 << 20, Duplicates: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("creating the events stream: %v", err)
	}
	return st
}

// T10 — the wiring (MVP-M3-A13 AC1, AC3, AC4). The events subscription is the one telemetry
// path the agent opens for itself: exactly one OpenEvents at startup, with no lease taken and
// no RPC received. Then the whole Done when clause end to end through the binary — a die for a
// container whose log stream is live reaches OBS_EVENTS as a DockerEvent *and* as a
// CONTAINER_STOPPED StreamStatus carrying the generation rpc.logs.start handed out, which is
// the proof that the LogGeneration closure resolves through the registry for StreamTypeLogs.
func TestAgentRunsEventForwarderForProcessLifetime(t *testing.T) {
	s, _ := startLogJetStream(t)
	events := createAgentEventsStream(t, s)
	hostInfo, err := subjects.AgentRPCHostInfo("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	obs, err := s.observer()
	if err != nil {
		t.Fatalf("observer connect: %v", err)
	}
	t.Cleanup(obs.Close)

	// The daemon's events body never ends, so the subscription stays on its first open and a
	// write is the test's synchronisation — nothing here sleeps to make an event appear.
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	eng := &recordingEngine{Fake: &docker.Fake{
		LogSource:   holdingLogSource(nil, nil, "a line"),
		EventSource: func() io.ReadCloser { return pr },
		Containers: []*messagingv1.ContainerDetail{{Container: &messagingv1.ContainerSummary{
			ContainerId: logContainer, State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING,
		}}},
	}}
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	go func() { codes <- run(ctx, getenv(s.env()), logs, fakeOpener(eng, nil)) }()

	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, reqErr := obs.Request(hostInfo, nil, 2*time.Second); reqErr == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the agent never answered host_info\n%s", logs)
		}
	}
	if opens := eng.opened(); len(opens) != 1 || opens[0].HostID != "host_01" {
		t.Fatalf("the agent made %d OpenEvents calls (%v) before any RPC, want exactly one for host_01",
			len(opens), opens)
	}

	// One demand, so the container has a live log generation when the die arrives.
	startSubject, err := subjects.AgentRPCLogsStart("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	startPayload, err := proto.Marshal(&messagingv1.StartStreamRequest{
		RequestId: "r-start", RequesterId: "test_requester", HostId: "host_01", ContainerId: logContainer,
		StreamType: "logs", LeaseSeconds: 45, TailLines: 500, IncludeStdout: true, IncludeStderr: true,
	})
	if err != nil {
		t.Fatalf("marshal start: %v", err)
	}
	startMsg, err := obs.Request(startSubject, startPayload, 5*time.Second)
	if err != nil {
		t.Fatalf("rpc.logs.start: %v\n%s", err, logs)
	}
	var started messagingv1.StreamControlResponse
	if err := proto.Unmarshal(startMsg.Data, &started); err != nil {
		t.Fatalf("the start reply does not decode: %v", err)
	}
	if !started.GetAccepted() || started.GetStreamGeneration() == "" {
		t.Fatalf("rpc.logs.start replied %v, want accepted with a generation\n%s", &started, logs)
	}

	at := time.Date(2026, 9, 18, 10, 0, 0, 0, time.UTC)
	if _, err := pw.Write(daemonEventJSON("die", logContainer, at)); err != nil {
		t.Fatalf("writing the die event to the daemon body: %v", err)
	}

	var event *messagingv1.DockerEvent
	var status *messagingv1.StreamStatus
	infoCtx, cancelInfo := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelInfo()
	for event == nil || status == nil {
		if infoCtx.Err() != nil {
			t.Fatalf("the die produced %v / %v on OBS_EVENTS within 20s, want both a DockerEvent "+
				"and a CONTAINER_STOPPED StreamStatus\n%s", event, status, logs)
		}
		info, infoErr := events.Info(infoCtx)
		if infoErr != nil || info.State.Msgs == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
			raw, getErr := events.GetMsg(infoCtx, seq)
			if getErr != nil {
				continue
			}
			if strings.Contains(raw.Subject, ".events.") {
				var e messagingv1.DockerEvent
				if err := proto.Unmarshal(raw.Data, &e); err != nil {
					t.Fatalf("the stored event does not decode: %v", err)
				}
				event = &e
				continue
			}
			var st messagingv1.StreamStatus
			if err := proto.Unmarshal(raw.Data, &st); err != nil {
				t.Fatalf("the stored status does not decode: %v", err)
			}
			status = &st
		}
		time.Sleep(20 * time.Millisecond)
	}

	if event.GetAction() != "die" || event.GetHostId() != "host_01" || event.GetContainerId() != logContainer ||
		event.GetTimestampUnixNano() != at.UnixNano() || event.GetContainerName() != "web-1" ||
		len(event.GetEventId()) != 32 {
		t.Errorf("the published DockerEvent is %v, want host_01's die for %s at %d with a 32-hex event_id",
			event, logContainer[:12], at.UnixNano())
	}
	if status.GetState() != messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED ||
		status.GetStreamType() != "logs" || status.GetStreamGeneration() != started.GetStreamGeneration() {
		t.Errorf("the published StreamStatus is %v, want CONTAINER_STOPPED on stream_type logs and "+
			"generation %s — the one rpc.logs.start handed out, resolved through the registry",
			status, started.GetStreamGeneration())
	}
	if status.GetStatusId() == event.GetEventId() {
		t.Errorf("status_id equals event_id (%s): both land in OBS_EVENTS, where Nats-Msg-Id dedupe "+
			"is per stream", status.GetStatusId())
	}

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of the cancel: the event forwarder was not joined\n%s", logs)
	}
	// A forwarder still publishing after the connection went would say so here.
	if strings.Contains(logs.String(), "docker event publish failed") {
		t.Errorf("a docker event publish failed during the run\n%s", logs)
	}
	t.Logf("die %s -> event_id %s, status_id %s on generation %s",
		logContainer[:12], event.GetEventId(), status.GetStatusId(), started.GetStreamGeneration())
}

// T10 (A15) — the Done when, end to end through the binary (MVP-M6-A15 AC1, AC5; D13). A
// natural exit's EOF reaps the log source *before* any die exists; the die that follows still
// publishes exactly one CONTAINER_STOPPED on the reaped generation, a second die gets none (the
// record is one-shot, D5), nothing publishes ENDED, and nothing reopens or mints.
func TestAgentPublishesContainerStoppedAfterSourceReap(t *testing.T) {
	s, _ := startLogJetStream(t)
	events := createAgentEventsStream(t, s)
	hostInfo, err := subjects.AgentRPCHostInfo("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	obs, err := s.observer()
	if err != nil {
		t.Fatalf("observer connect: %v", err)
	}
	t.Cleanup(obs.Close)

	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	eof := make(chan struct{})
	var logOpens atomic.Int32
	data := framedBytes("a line")
	eng := &recordingEngine{Fake: &docker.Fake{
		LogSource: func() io.ReadCloser {
			logOpens.Add(1)
			return &endingBody{data: data, eof: eof, closed: make(chan struct{})}
		},
		EventSource: func() io.ReadCloser { return pr },
		Containers: []*messagingv1.ContainerDetail{{Container: &messagingv1.ContainerSummary{
			ContainerId: logContainer, State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING,
		}}},
	}}
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codes := make(chan int, 1)
	env := s.env()
	env[logging.LevelEnv] = "debug" // A16 T6: "docker event published" is a debug line
	go func() { codes <- run(ctx, getenv(env), logs, fakeOpener(eng, nil)) }()

	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, reqErr := obs.Request(hostInfo, nil, 2*time.Second); reqErr == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the agent never answered host_info\n%s", logs)
		}
	}
	startSubject, err := subjects.AgentRPCLogsStart("host_01")
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	startPayload, err := proto.Marshal(&messagingv1.StartStreamRequest{
		RequestId: "r-start", RequesterId: "test_requester", HostId: "host_01", ContainerId: logContainer,
		StreamType: "logs", LeaseSeconds: 45, TailLines: 500, IncludeStdout: true, IncludeStderr: true,
	})
	if err != nil {
		t.Fatalf("marshal start: %v", err)
	}
	startMsg, err := obs.Request(startSubject, startPayload, 5*time.Second)
	if err != nil {
		t.Fatalf("rpc.logs.start: %v\n%s", err, logs)
	}
	var started messagingv1.StreamControlResponse
	if err := proto.Unmarshal(startMsg.Data, &started); err != nil {
		t.Fatalf("the start reply does not decode: %v", err)
	}
	gen := started.GetStreamGeneration()
	if !started.GetAccepted() || gen == "" {
		t.Fatalf("rpc.logs.start replied %v, want accepted with a generation\n%s", &started, logs)
	}

	// The container exits: its log body EOFs and the registry reaps the source. Only once the
	// reap is logged does any die exist — the EOF-before-die order of a natural exit.
	close(eof)
	reaped := func() bool {
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.Contains(line, `"msg":"stream ended"`) && strings.Contains(line, gen) {
				return true
			}
		}
		return false
	}
	for deadline := time.Now().Add(15 * time.Second); !reaped(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the source for generation %s was never reaped\n%s", gen, logs)
		}
	}
	at := time.Date(2026, 9, 26, 10, 0, 0, 0, time.UTC)
	for i, action := range []string{"die", "die", "destroy"} {
		if _, err := pw.Write(daemonEventJSON(action, logContainer, at.Add(time.Duration(i)*time.Second))); err != nil {
			t.Fatalf("writing the %s event to the daemon body: %v", action, err)
		}
	}

	// The forwarder is sequential, so the destroy landing proves every status for both dies was
	// already published or abandoned.
	var dockerEvents []*messagingv1.DockerEvent
	var statuses []*messagingv1.StreamStatus
	infoCtx, cancelInfo := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelInfo()
	for len(dockerEvents) == 0 || dockerEvents[len(dockerEvents)-1].GetAction() != "destroy" {
		if infoCtx.Err() != nil {
			t.Fatalf("the destroy never reached OBS_EVENTS within 20s (%d events, %d statuses)\n%s",
				len(dockerEvents), len(statuses), logs)
		}
		time.Sleep(20 * time.Millisecond)
		dockerEvents, statuses = nil, nil
		info, infoErr := events.Info(infoCtx)
		if infoErr != nil || info.State.Msgs == 0 {
			continue
		}
		for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
			raw, getErr := events.GetMsg(infoCtx, seq)
			if getErr != nil {
				continue
			}
			if strings.Contains(raw.Subject, ".events.") {
				var e messagingv1.DockerEvent
				if err := proto.Unmarshal(raw.Data, &e); err != nil {
					t.Fatalf("the stored event does not decode: %v", err)
				}
				dockerEvents = append(dockerEvents, &e)
				continue
			}
			var st messagingv1.StreamStatus
			if err := proto.Unmarshal(raw.Data, &st); err != nil {
				t.Fatalf("the stored status does not decode: %v", err)
			}
			statuses = append(statuses, &st)
		}
	}

	if len(dockerEvents) != 3 {
		t.Errorf("OBS_EVENTS holds %d DockerEvents, want die, die, destroy", len(dockerEvents))
	}
	stopped, ended := 0, 0
	for _, st := range statuses {
		switch st.GetState() {
		case messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED:
			stopped++
		case messagingv1.StreamState_STREAM_STATE_ENDED:
			ended++
		}
	}
	if len(statuses) != 1 || stopped != 1 || ended != 0 {
		t.Fatalf("OBS_EVENTS holds %d statuses (%d CONTAINER_STOPPED, %d ENDED), want exactly one "+
			"CONTAINER_STOPPED and no ENDED\n%s", len(statuses), stopped, ended, logs)
	}
	if st := statuses[0]; st.GetStreamType() != "logs" || st.GetStreamGeneration() != gen ||
		st.GetTimestampUnixNano() != at.UnixNano() || st.GetContainerId() != logContainer {
		t.Errorf("the status is %v, want logs on the reaped generation %s stamped with the first die's %d",
			st, gen, at.UnixNano())
	}
	if n, opened := logOpens.Load(), strings.Count(logs.String(), `"msg":"stream opened"`); n != 1 || opened != 1 {
		t.Errorf("%d log-source opens and %d stream opened lines, want 1 each: the lookup must "+
			"never revive or mint\n%s", n, opened, logs)
	}

	cancel()
	select {
	case code := <-codes:
		if code != 0 {
			t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("run did not return within 20s of the cancel\n%s", logs)
	}
	// A16 T6: the real-lineage "stream opened", requests.go, the event publisher and the
	// registry each carry host_id once (MVP-M6-A16 AC1, AC2).
	assertOneHostID(t, logs.String(), "host_01", "rpc handled", "stream opened", "stream ended", "docker event published")
	t.Logf("reaped generation %s -> status_id %s", gen, statuses[0].GetStatusId())
}

// A04 fixtures: a second running container, and stats bodies that serve one record (so a
// sampled container has a window, L1-M5-A05 T8) and then stay open until closed, counted per
// open so a case can see every Docker stats stream the agent opens.
const statsContainer2 = "c1d2e3f4a5b60718293a4b5c6d7e8f90c1d2e3f4a5b60718293a4b5c6d7e8f90"

type statsBodies struct {
	mu     sync.Mutex
	bodies []*endingBody
}

func (s *statsBodies) open(string) io.ReadCloser {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := &endingBody{eof: make(chan struct{}), closed: make(chan struct{})}
	s.bodies = append(s.bodies, b)
	rec := fmt.Sprintf(`{"read":%q}`+"\n", time.Now().UTC().Format(time.RFC3339Nano))
	return struct {
		io.Reader
		io.Closer
	}{io.MultiReader(strings.NewReader(rec), b), b}
}

func (s *statsBodies) counts() (opened, stillOpen int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range s.bodies {
		select {
		case <-b.closed:
		default:
			stillOpen++
		}
	}
	return len(s.bodies), stillOpen
}

// T18-T19 (L1-M5-A04) — the stats seam follows STATS_WINDOW_MAX_CONTAINERS through the binary.
// At 0 nothing opens at startup and a rpc.stats.start opens exactly today's one stream; at 4
// each running container is sampled at startup, a rpc.stats.start taps rather than opening,
// and shutdown closes every sampler stream before run returns (AC1, AC7; spec D18, §6.5).
// L1-M5-A05 T8 — rpc.stats.window through the binary: empty at 0 (no sampler, no panic), the
// sampled container's samples at 4, which proves the sampler is plumbed in (AC5; H1, D6).
func TestRunStatsSeamFollowsWindowKey(t *testing.T) {
	rows := []struct {
		name, key                  string
		containers                 []string
		atStartup, afterStatsStart int
		windowed                   bool // rpc.stats.window answers samples, not an empty window
	}{
		{name: "key_0_opens_on_demand", key: "0", containers: []string{logContainer}, atStartup: 0, afterStatsStart: 1},
		{name: "key_4_samples_and_taps", key: "4", containers: []string{logContainer, statsContainer2}, atStartup: 2, afterStatsStart: 2, windowed: true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			statsSubject, err := subjects.TelemetryStats("host_01", logContainer)
			if err != nil {
				t.Fatalf("stats subject: %v", err)
			}
			heartbeat, err := subjects.AgentHeartbeat("host_01")
			if err != nil {
				t.Fatalf("subject: %v", err)
			}
			hostInfo, err := subjects.AgentRPCHostInfo("host_01")
			if err != nil {
				t.Fatalf("subject: %v", err)
			}
			statsStart, err := subjects.AgentRPCStatsStart("host_01")
			if err != nil {
				t.Fatalf("subject: %v", err)
			}
			statsWindow, err := subjects.AgentRPCStatsWindow("host_01")
			if err != nil {
				t.Fatalf("subject: %v", err)
			}
			inbox, err := subjects.InboxPrefix("host_01")
			if err != nil {
				t.Fatalf("inbox prefix: %v", err)
			}
			s := startNATS(t, false, natsgrants.Grants{
				Publish:   []string{heartbeat, strings.TrimSuffix(statsSubject, logContainer) + ">"},
				Subscribe: []string{inbox + ".>", strings.TrimSuffix(hostInfo, "host_info") + ">"},
				Responses: &natsgrants.Responses{Max: 1, TTL: 2 * time.Minute},
			})
			obs, err := s.observer()
			if err != nil {
				t.Fatalf("observer connect: %v", err)
			}
			t.Cleanup(obs.Close)

			stats := &statsBodies{}
			eng := &docker.Fake{StatsSourceFor: stats.open}
			for _, id := range r.containers {
				eng.Containers = append(eng.Containers, &messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{
					ContainerId: id, State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING,
				}})
			}
			env := s.env()
			env[config.EnvStatsWindowMaxContainers] = r.key
			logs := &syncBuffer{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			codes := make(chan int, 1)
			go func() { codes <- run(ctx, getenv(env), logs, fakeOpener(eng, nil)) }()

			for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
				opened, _ := stats.counts()
				if _, reqErr := obs.Request(hostInfo, nil, 2*time.Second); reqErr == nil && opened >= r.atStartup {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the agent never answered with %d stats streams open\n%s", r.atStartup, logs)
				}
			}
			if opened, _ := stats.counts(); opened != r.atStartup {
				t.Errorf("%d Docker stats streams opened at startup, want %d", opened, r.atStartup)
			}

			payload, err := proto.Marshal(&messagingv1.StartStreamRequest{
				RequestId: "r-stats", RequesterId: "test_requester", HostId: "host_01", ContainerId: logContainer,
				StreamType: "stats", LeaseSeconds: 45,
			})
			if err != nil {
				t.Fatalf("marshal start: %v", err)
			}
			msg, err := obs.Request(statsStart, payload, 5*time.Second)
			if err != nil {
				t.Fatalf("rpc.stats.start: %v\n%s", err, logs)
			}
			var reply messagingv1.StreamControlResponse
			if err := proto.Unmarshal(msg.Data, &reply); err != nil || !reply.GetAccepted() || reply.GetStreamGeneration() == "" {
				t.Fatalf("rpc.stats.start replied %v (%v), want accepted with a generation\n%s", &reply, err, logs)
			}
			if opened, _ := stats.counts(); opened != r.afterStatsStart {
				t.Errorf("%d Docker stats streams after rpc.stats.start, want %d", opened, r.afterStatsStart)
			}

			windowReq, err := proto.Marshal(&messagingv1.GetStatsWindowRequest{
				RequestId: "r-window", RequesterId: "test_requester", ContainerId: logContainer,
			})
			if err != nil {
				t.Fatalf("marshal window: %v", err)
			}
			var window messagingv1.GetStatsWindowResponse
			for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				msg, err := obs.Request(statsWindow, windowReq, 2*time.Second)
				if err != nil {
					t.Fatalf("rpc.stats.window: %v\n%s", err, logs)
				}
				if err := proto.Unmarshal(msg.Data, &window); err != nil {
					t.Fatalf("rpc.stats.window reply does not decode: %v", err)
				}
				if !r.windowed || len(window.GetSamples()) > 0 || time.Now().After(deadline) {
					break
				}
			}
			if window.GetErrorCode() != messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED || (len(window.GetSamples()) > 0) != r.windowed {
				t.Errorf("rpc.stats.window replied %v with %d samples, want UNSPECIFIED and samples=%v\n%s",
					window.GetErrorCode(), len(window.GetSamples()), r.windowed, logs)
			}
			for _, smp := range window.GetSamples() {
				if smp.GetContainerId() != logContainer || smp.GetHostId() != "host_01" {
					t.Errorf("window sample for %s on %s, want %s on host_01", smp.GetContainerId(), smp.GetHostId(), logContainer)
				}
			}

			cancel()
			select {
			case code := <-codes:
				if code != 0 {
					t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
				}
			case <-time.After(20 * time.Second):
				t.Fatalf("run did not return within 20s of the cancel\n%s", logs)
			}
			if _, stillOpen := stats.counts(); stillOpen != 0 {
				t.Errorf("%d Docker stats streams still open after run returned, want 0", stillOpen)
			}
		})
	}
}

// L1-M8-A07 T18 — the archive seam follows LOG_ARCHIVE_MAX_CONTAINERS through the binary, under the
// committed agent grants. At 0 nothing is built: no state request, no OBS_ARCHIVE publish and no
// archive read, through a second after the handlers register. At 4 the agent reads its own state
// key once, then publishes the running container's lines. Either way shutdown leaves no archive
// read open (AC1, AC2; spec D19, §6.6).
func TestRunArchiveSeamFollowsMaxContainersKey(t *testing.T) {
	for _, r := range []struct{ name, key string }{{"key_0", "0"}, {"key_4", "4"}} {
		t.Run(r.name, func(t *testing.T) {
			f, err := natsgrants.Load("../../../../" + natsgrants.Path)
			if err != nil {
				t.Fatalf("loading the committed grants: %v", err)
			}
			g, err := f.RenderAgent("host_01")
			if err != nil {
				t.Fatalf("rendering the agent grants: %v", err)
			}
			s := startNATS(t, true, g)
			obs, err := s.observer()
			if err != nil {
				t.Fatalf("observer connect: %v", err)
			}
			t.Cleanup(obs.Close)
			js, err := jetstream.New(obs)
			if err != nil {
				t.Fatalf("observer jetstream: %v", err)
			}
			ctx := context.Background()
			for _, sc := range []jetstream.StreamConfig{
				{Name: "OBS_ARCHIVE", Subjects: []string{subjects.ArchiveLogsAll}, Discard: jetstream.DiscardNew,
					MaxBytes: 8 << 20, Duplicates: 2 * time.Minute},
				{Name: "KV_OBS_ARCHIVE_STATE", Subjects: []string{subjects.ArchiveStateAll}, Discard: jetstream.DiscardNew,
					MaxBytes: 1 << 20, MaxMsgsPerSubject: 1, AllowDirect: true},
			} {
				if _, err := js.CreateOrUpdateStream(ctx, sc); err != nil {
					t.Fatalf("creating %s: %v", sc.Name, err)
				}
			}
			stateGet, err := subjects.ArchiveStateDirectGet("host_01")
			if err != nil {
				t.Fatalf("state subject: %v", err)
			}
			batches, states := make(chan *nats.Msg, 64), make(chan *nats.Msg, 64)
			for subject, ch := range map[string]chan *nats.Msg{subjects.ArchiveLogsAll: batches, stateGet: states} {
				if _, err := obs.ChanSubscribe(subject, ch); err != nil {
					t.Fatalf("observer subscribe %s: %v", subject, err)
				}
			}
			if err := obs.FlushTimeout(2 * time.Second); err != nil {
				t.Fatalf("observer flush: %v", err)
			}

			log := docker.NewFakeArchiveLog(false, true)
			for i := range 3 {
				log.Append(messagingv1.LogEntry_STREAM_STDOUT, time.Now().Add(-time.Minute).UnixNano()+int64(i), []byte("archived line"))
			}
			eng := &docker.Fake{
				Containers: []*messagingv1.ContainerDetail{{Container: &messagingv1.ContainerSummary{
					ContainerId: logContainer, State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING}}},
				ArchiveMeta:      map[string]*messagingv1.ArchiveContainer{logContainer: {Name: "logger"}},
				ArchiveSourceFor: func(_ string, since int64, follow bool) io.ReadCloser { return log.Source(since, follow) },
			}
			env := s.env()
			env[config.EnvLogArchiveMaxContainers] = r.key
			logs := &syncBuffer{}
			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			codes := make(chan int, 1)
			go func() { codes <- run(runCtx, getenv(env), logs, fakeOpener(eng, nil)) }()
			for deadline := time.Now().Add(15 * time.Second); !strings.Contains(logs.String(), `"msg":"rpc handlers registered"`); time.Sleep(20 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("the agent never registered its handlers\n%s", logs)
				}
			}

			if r.key == "0" {
				time.Sleep(time.Second)
				if follows, drains := log.Opens(); len(batches) != 0 || len(states) != 0 || follows+drains != 0 {
					t.Errorf("at key 0: %d archive publishes, %d state requests, %d archive reads; want none",
						len(batches), len(states), follows+drains)
				}
			} else {
				select {
				case <-states:
				case <-time.After(10 * time.Second):
					t.Fatalf("no state request within 10s\n%s", logs)
				}
				select {
				case m := <-batches:
					var b messagingv1.ArchiveLogBatch
					if err := proto.Unmarshal(m.Data, &b); err != nil || b.GetContainerId() != logContainer ||
						b.GetHostId() != "host_01" || len(b.GetEntries()) != 3 {
						t.Errorf("the first archive batch (%v) holds %d entries for %s on %s; want the 3 lines",
							err, len(b.GetEntries()), b.GetContainerId(), b.GetHostId())
					}
				case <-time.After(10 * time.Second):
					t.Fatalf("no archive batch within 10s\n%s", logs)
				}
				if n := len(states); n != 0 {
					t.Errorf("%d more state requests, want the one read at start", n)
				}
			}

			cancel()
			select {
			case code := <-codes:
				if code != 0 {
					t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
				}
			case <-time.After(20 * time.Second):
				t.Fatalf("run did not return within 20s of the cancel\n%s", logs)
			}
			if now, _ := log.Open(); now != 0 {
				t.Errorf("%d archive reads still open after run returned, want 0", now)
			}
		})
	}
}

// L2-M1-A01 T18 — the metrics seam follows METRICS_RESOLUTION through the binary, under the
// committed agent grants. At 0, or with the sampler off, nothing is built and nothing reaches
// OBS_METRICS, yet every heartbeat carries metrics_publisher with zeros; at 1s with the sampler on
// the running container's sample leaves in a batch for this host, and the heartbeat reports the
// resolution and the published batch (AC1, AC8; spec D7, D8).
func TestRunMetricsSeamFollowsResolutionKey(t *testing.T) {
	rows := []struct {
		name, res, window string
		on                bool
	}{
		{"resolution_0_sampler_on", "0", "4", false},
		{"resolution_1s_sampler_on", "1s", "4", true},
		{"resolution_1s_sampler_off", "1s", "0", false},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			f, err := natsgrants.Load("../../../../" + natsgrants.Path)
			if err != nil {
				t.Fatalf("loading the committed grants: %v", err)
			}
			g, err := f.RenderAgent("host_01")
			if err != nil {
				t.Fatalf("rendering the agent grants: %v", err)
			}
			s := startNATS(t, true, g)
			obs, err := s.observer()
			if err != nil {
				t.Fatalf("observer connect: %v", err)
			}
			t.Cleanup(obs.Close)
			js, err := jetstream.New(obs)
			if err != nil {
				t.Fatalf("observer jetstream: %v", err)
			}
			if _, err := js.CreateOrUpdateStream(context.Background(), jetstream.StreamConfig{Name: "OBS_METRICS",
				Subjects: []string{subjects.MetricsStatsAll}, Discard: jetstream.DiscardOld, Duplicates: 2 * time.Minute}); err != nil {
				t.Fatalf("creating OBS_METRICS: %v", err)
			}
			heartbeat, err := subjects.AgentHeartbeat("host_01")
			if err != nil {
				t.Fatalf("subject: %v", err)
			}
			own, err := subjects.MetricsStats("host_01")
			if err != nil {
				t.Fatalf("subject: %v", err)
			}
			batches, beats := make(chan *nats.Msg, 64), make(chan *nats.Msg, 256)
			for subject, ch := range map[string]chan *nats.Msg{subjects.MetricsStatsAll: batches, heartbeat: beats} {
				if _, err := obs.ChanSubscribe(subject, ch); err != nil {
					t.Fatalf("observer subscribe %s: %v", subject, err)
				}
			}
			if err := obs.FlushTimeout(2 * time.Second); err != nil {
				t.Fatalf("observer flush: %v", err)
			}

			stats := &statsBodies{}
			eng := &docker.Fake{
				Containers: []*messagingv1.ContainerDetail{{Container: &messagingv1.ContainerSummary{
					ContainerId: logContainer, Name: "logger", State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING}}},
				Identities:     map[string]*messagingv1.ContainerMetrics_Identity{logContainer: {Name: "logger", ComposeProject: "proj", ComposeService: "web"}},
				StatsSourceFor: stats.open,
			}
			env := s.env()
			env[config.EnvMetricsResolution], env[config.EnvStatsWindowMaxContainers] = r.res, r.window
			env[config.EnvMetricsFlushInterval] = "1s"
			logs := &syncBuffer{}
			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			codes := make(chan int, 1)
			go func() { codes <- run(runCtx, getenv(env), logs, fakeOpener(eng, nil)) }()
			for deadline := time.Now().Add(15 * time.Second); !strings.Contains(logs.String(), `"msg":"rpc handlers registered"`); time.Sleep(20 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("the agent never registered its handlers\n%s", logs)
				}
			}

			// nextBeat waits for a heartbeat whose metrics_publisher satisfies ok.
			nextBeat := func(ok func(*messagingv1.AgentHeartbeat_MetricsPublisher) bool) *messagingv1.AgentHeartbeat_MetricsPublisher {
				t.Helper()
				deadline := time.After(10 * time.Second)
				for {
					select {
					case m := <-beats:
						var hb messagingv1.AgentHeartbeat
						if err := proto.Unmarshal(m.Data, &hb); err != nil {
							t.Fatalf("heartbeat does not decode: %v", err)
						}
						if mp := hb.GetMetricsPublisher(); mp != nil && ok(mp) {
							return mp
						}
					case <-deadline:
						t.Fatalf("no heartbeat with the expected metrics_publisher within 10s\n%s", logs)
						return nil
					}
				}
			}
			if !r.on {
				time.Sleep(2 * time.Second)
				if n := len(batches); n != 0 {
					t.Errorf("%d messages on OBS_METRICS with the publisher off, want none", n)
				}
				zero := &messagingv1.AgentHeartbeat_MetricsPublisher{}
				nextBeat(func(mp *messagingv1.AgentHeartbeat_MetricsPublisher) bool { return proto.Equal(mp, zero) })
				if off := strings.Contains(logs.String(), `"reason":"stats sampler off"`); off != (r.window == "0") {
					t.Errorf("the sampler-off line logged %v, want %v", off, r.window == "0")
				}
			} else {
				select {
				case m := <-batches:
					var b messagingv1.ContainerMetricsBatch
					if err := proto.Unmarshal(m.Data, &b); err != nil || m.Subject != own || b.GetHostId() != "host_01" ||
						b.GetResolutionMs() != 1000 || len(b.GetContainers()) != 1 {
						t.Fatalf("batch on %s (%v): %v; want one container for host_01 at 1000 ms on %s", m.Subject, err, &b, own)
					}
					want := &messagingv1.ContainerMetrics_Identity{Name: "logger", ComposeProject: "proj", ComposeService: "web"}
					if c := b.GetContainers()[0]; c.GetContainerId() != logContainer || !proto.Equal(c.GetIdentity(), want) || len(c.GetSamples()) == 0 {
						t.Errorf("part %v, want %s's samples with identity %v", c, logContainer, want)
					}
				case <-time.After(10 * time.Second):
					t.Fatalf("no batch on OBS_METRICS within 10s\n%s", logs)
				}
				nextBeat(func(mp *messagingv1.AgentHeartbeat_MetricsPublisher) bool {
					return mp.GetResolutionMs() == 1000 && mp.GetBatchesPublishedTotal() >= 1
				})
			}

			cancel()
			select {
			case code := <-codes:
				if code != 0 {
					t.Errorf("run exited %d after cancel, want 0\n%s", code, logs)
				}
			case <-time.After(20 * time.Second):
				t.Fatalf("run did not return within 20s of the cancel\n%s", logs)
			}
		})
	}
}
