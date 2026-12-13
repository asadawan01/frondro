package natsclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Server-backed cases run an in-process nats-server on 127.0.0.1 in operator mode with the
// identities of spec MVP-M1-A01 §10, each a run-time .creds (spec L1-M1-X04 D8); no test
// touches the compose stack (D2).
const (
	testHost     = "host_01"
	agentUser    = "agent"
	observerUser = "observer"
)

// identities is one in-process operator and a .creds per user, minted under t.TempDir() with
// the grants given (nil = unrestricted). A server restarted from the same identities keeps
// every .creds valid (spec L1-M1-X04 G7).
type identities struct {
	op    *natstest.Operator
	creds map[string]string
}

func mintIdentities(t *testing.T, users map[string]*natsgrants.Grants) *identities {
	t.Helper()
	ids := &identities{op: natstest.NewOperator(t), creds: map[string]string{}}
	for name, g := range users {
		ids.creds[name] = ids.op.Creds(t, name, g)
	}
	return ids
}

// authServer is a running in-process server and the identities it trusts.
type authServer struct {
	*server.Server
	ids *identities
}

// creds is user's .creds path on this server.
func (s *authServer) creds(user string) string { return s.ids.creds[user] }

// agentIDs mints the agent with the grant shape compose gives it — RPC subscribe plus
// allow_responses (spec MVP-M1-A03 D15) — and an unrestricted observer.
func agentIDs(t *testing.T) *identities {
	t.Helper()
	return agentIDsTTL(t, 2*time.Minute)
}

// agentIDsTTL is agentIDs with the responses TTL given, so a late reply can expire in-process
// (spec L1-M2-A03 §7 F7).
func agentIDsTTL(t *testing.T, ttl time.Duration) *identities {
	t.Helper()
	return mintIdentities(t, map[string]*natsgrants.Grants{
		agentUser: {
			Publish:   []string{heartbeatSubject(t, testHost), statsWildcard(t, testHost)},
			Subscribe: []string{inboxGrant(t, testHost), rpcWildcard(t, testHost)},
			Responses: &natsgrants.Responses{Max: 1, TTL: ttl},
		},
		observerUser: nil,
	})
}

// syncBuffer is a mutex-guarded log sink: nats callbacks may log after the code under test returns.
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

func heartbeatSubject(t *testing.T, host string) string {
	t.Helper()
	s, err := subjects.AgentHeartbeat(host)
	if err != nil {
		t.Fatalf("building the heartbeat subject: %v", err)
	}
	return s
}

// statsWildcard mirrors the agent's stats publish grant (deploy/nats/permissions.json
// agent_template), built from a constructor (invariant 4): obs.telemetry.stats.<host>.>
func statsWildcard(t *testing.T, host string) string {
	t.Helper()
	s, err := subjects.TelemetryStats(host, testContainer)
	if err != nil {
		t.Fatalf("building the stats subject: %v", err)
	}
	return strings.TrimSuffix(s, testContainer) + ">"
}

// rpcWildcard mirrors the agent's subscribe grant (deploy/nats/permissions.json agent_template),
// built from a constructor (D-20): wider than the handled set, so the enumeration in requests.go is what T2 tests.
func rpcWildcard(t *testing.T, host string) string {
	t.Helper()
	s, err := subjects.AgentRPCHostInfo(host)
	if err != nil {
		t.Fatalf("building the host_info subject: %v", err)
	}
	return strings.TrimSuffix(s, "host_info") + ">"
}

// inboxGrant mirrors the agent's inbox grant (deploy/nats/permissions.json agent_template),
// built from the subjects constructor: _INBOX_agent.<host>.>
func inboxGrant(t *testing.T, host string) string {
	t.Helper()
	p, err := subjects.InboxPrefix(host)
	if err != nil {
		t.Fatalf("building the inbox prefix: %v", err)
	}
	return p + ".>"
}

// startServer runs nats-server on 127.0.0.1:port (-1 = random) trusting ids (agentIDs for the
// agent's own grants). A same-port rebind can briefly fail on Windows, so it retries for up to 5 s.
func startServer(t *testing.T, ids *identities, port int) *authServer {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		o := &server.Options{Host: "127.0.0.1", Port: port, NoLog: true, NoSigs: true}
		ids.op.Configure(o)
		s, err := server.NewServer(o)
		if err != nil {
			t.Fatalf("nats-server options: %v", err)
		}
		go s.Start()
		if s.ReadyForConnections(2 * time.Second) {
			t.Cleanup(s.Shutdown)
			return &authServer{Server: s, ids: ids}
		}
		s.Shutdown()
		if time.Now().After(deadline) {
			t.Fatalf("nats-server did not start on port %d", port)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func connectAgent(t *testing.T, url, host, creds string, log *slog.Logger, mods ...func(*Options)) *Client {
	t.Helper()
	o := Options{
		URLs: []string{url}, CredsFile: creds, HostID: host, Logger: log,
		ReconnectBase: 20 * time.Millisecond, ReconnectCap: 100 * time.Millisecond,
	}
	for _, mod := range mods {
		mod(&o)
	}
	c, err := Connect(context.Background(), o)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	return c
}

// observe subscribes an unrestricted observer to subject and flushes, so the server holds
// the subscription before anything is published.
func observe(t *testing.T, s *authServer, subject string, opts ...nats.Option) (*nats.Conn, <-chan *nats.Msg) {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL(), append([]nats.Option{nats.UserCredentials(s.creds(observerUser))}, opts...)...)
	if err != nil {
		t.Fatalf("observer connect: %v", err)
	}
	t.Cleanup(nc.Close)
	ch := make(chan *nats.Msg, 256)
	if _, err := nc.ChanSubscribe(subject, ch); err != nil {
		t.Fatalf("observer subscribe: %v", err)
	}
	if err := nc.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("observer flush: %v", err)
	}
	return nc, ch
}

func newTestHeartbeat(t *testing.T, c *Client, host string, interval time.Duration, log *slog.Logger) *Heartbeat {
	t.Helper()
	h, err := NewHeartbeat(c, HeartbeatConfig{
		HostID: host, AgentID: host, AgentVersion: "test", Interval: interval, Metrics: metrics.NewAgent(), Logger: log,
	})
	if err != nil {
		t.Fatalf("NewHeartbeat: %v", err)
	}
	return h
}

// runHeartbeat runs h until the test ends.
func runHeartbeat(t *testing.T, h *Heartbeat) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = h.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func receive(t *testing.T, ch <-chan *nats.Msg, within time.Duration) *messagingv1.AgentHeartbeat {
	t.Helper()
	select {
	case m := <-ch:
		var hb messagingv1.AgentHeartbeat
		if err := proto.Unmarshal(m.Data, &hb); err != nil {
			t.Fatalf("heartbeat on %q does not decode: %v", m.Subject, err)
		}
		return &hb
	case <-time.After(within):
		t.Fatalf("no heartbeat within %v", within)
		return nil
	}
}

func eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not true within %v", what, within)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// T5 — the agent authenticates with its own inbox prefix; a .creds the server does not trust
// (another operator's) and a publish outside its grant are fatal rather than logged and
// ignored (AC4, D12; spec L1-M1-X04 D8).
func TestConnectIdentity(t *testing.T) {
	s := startServer(t, agentIDs(t), -1)
	own, foreign := s.creds(agentUser), natstest.NewOperator(t).Creds(t, agentUser, nil)
	cases := []struct {
		name, host, creds string
		want              error
		text              string
		within            time.Duration
	}{
		{"own_identity_connects", testHost, own, nil, "", 500 * time.Millisecond},
		{"foreign_creds_is_fatal", testHost, foreign, ErrClosed, "authorization violation", 5 * time.Second},
		{"other_host_publish_is_fatal", "host_02", own, nats.ErrPermissionViolation, "", 2 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := connectAgent(t, s.ClientURL(), tc.host, tc.creds, nil)
			if tc.creds == own {
				eventually(t, 2*time.Second, "Connected()", c.Connected)
				if inbox, want := c.nc.NewRespInbox(), strings.TrimSuffix(inboxGrant(t, tc.host), ">"); !strings.HasPrefix(inbox, want) {
					t.Errorf("reply inbox %q, want prefix %s", inbox, want)
				}
				newTestHeartbeat(t, c, tc.host, time.Second, nil).beat()
				if err := c.nc.FlushTimeout(2 * time.Second); err != nil {
					t.Fatalf("flush: %v", err)
				}
			}
			select {
			case err := <-c.Fatal():
				if tc.want == nil {
					t.Fatalf("unexpected fatal error: %v", err)
				}
				if !errors.Is(err, tc.want) || !strings.Contains(strings.ToLower(err.Error()), tc.text) {
					t.Errorf("fatal error %q, want errors.Is %v containing %q", err, tc.want, tc.text)
				}
			case <-time.After(tc.within):
				if tc.want != nil {
					t.Fatalf("no fatal error within %v, want %v", tc.within, tc.want)
				}
				if !c.Connected() {
					t.Error("own identity is no longer connected")
				}
			}
		})
	}
}

// L1-M1-P01 T8 — an invalid HostID fails Connect before it dials: the inbox prefix is never
// interpolated from an unvalidated host (spec L1-M1-P01 D8, D13). No server listens on the URL.
func TestConnectRejectsInvalidHostID(t *testing.T) {
	c, err := Connect(context.Background(), Options{URLs: []string{"nats://127.0.0.1:1"}, HostID: "host.01"})
	if c != nil || !errors.Is(err, subjects.ErrInvalidHostID) {
		t.Fatalf("Connect(HostID host.01) = %v, %v; want nil and an error wrapping subjects.ErrInvalidHostID", c, err)
	}
}

// L1-M1-A01 T12-T14 — with TLS required, the agent's own run-time-minted .creds connects over
// verified TLS, and a wrong server name or a server offering no TLS is fatal at once rather than
// retried quietly (spec L1-M1-A01 AC4, AC5, D5, D8). TestConnectWhileServerDown is the control:
// a dial failure must still not be fatal.
func TestConnectTLS(t *testing.T) {
	pki, op, o := natstest.NewPKI(t), natstest.NewOperator(t), natstest.Options(t)
	op.Configure(o)
	natstest.RequireTLS(t, o, pki)
	srv, plain := natstest.Start(t, o), natstest.Start(t, natstest.Options(t))
	f, err := natsgrants.Load("../../../../" + natsgrants.Path)
	if err != nil {
		t.Fatalf("loading the committed grants: %v", err)
	}
	g, err := f.RenderAgent(testHost)
	if err != nil {
		t.Fatalf("rendering the agent grants: %v", err)
	}
	creds := op.Creds(t, "agent-"+testHost, &g)

	rows := []struct {
		name, url, serverName string
		cause                 error // nil = connects
	}{
		{"creds_tls_default_name", natstest.URL(srv, "tls"), "", nil},
		{"wrong_server_name", natstest.URL(srv, "tls"), "wrong.invalid", nats.ErrTLS},
		{"plaintext_server", natstest.URL(plain, "tls"), "", nats.ErrSecureConnWanted},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			logs := &syncBuffer{}
			c, err := Connect(context.Background(), Options{
				URLs: []string{r.url}, CredsFile: creds, TLSCA: pki.CAFile, TLSRequired: true, TLSServerName: r.serverName,
				HostID: testHost, Logger: logging.New(logs, slog.LevelDebug),
				ReconnectBase: 20 * time.Millisecond, ReconnectCap: 100 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = c.Close(ctx)
			})
			if r.cause == nil {
				eventually(t, 5*time.Second, "Connected()", c.Connected)
				select {
				case err := <-c.Fatal():
					t.Fatalf("unexpected fatal error: %v", err)
				default:
				}
				return
			}
			select {
			case err := <-c.Fatal():
				if !errors.Is(err, ErrTLSRefused) || !errors.Is(err, r.cause) {
					t.Errorf("fatal error %q, want errors.Is ErrTLSRefused and %v", err, r.cause)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("no fatal error within 5s, want ErrTLSRefused wrapping %v\n%s", r.cause, logs)
			}
			if text := logs.String(); strings.Contains(text, `"msg":"nats connected"`) ||
				!strings.Contains(text, `"level":"ERROR","msg":"nats tls refused"`) {
				t.Errorf("want an Error \"nats tls refused\" line and never \"nats connected\"\n%s", text)
			}
		})
	}
}

// T6 — after a restart on the same port the agent reconnects and heartbeats resume, and
// nothing produced during the outage is replayed (AC1, AC4; invariant 5).
func TestReconnectAfterServerRestart(t *testing.T) {
	logs := &syncBuffer{}
	s := startServer(t, agentIDs(t), -1)
	port, url := s.Addr().(*net.TCPAddr).Port, s.ClientURL()
	subject := heartbeatSubject(t, testHost)

	c := connectAgent(t, url, testHost, s.creds(agentUser), logging.New(logs, slog.LevelDebug))
	eventually(t, 2*time.Second, "Connected()", c.Connected)
	obs, ch := observe(t, s, subject, nats.MaxReconnects(-1), nats.ReconnectWait(20*time.Millisecond))
	runHeartbeat(t, newTestHeartbeat(t, c, testHost, 50*time.Millisecond, logging.New(logs, slog.LevelDebug)))
	receive(t, ch, 2*time.Second)

	s.Shutdown()
	eventually(t, 2*time.Second, "disconnected after Shutdown", func() bool { return !c.Connected() })
	time.Sleep(200 * time.Millisecond) // ≥ 3 skipped intervals
	for len(ch) > 0 {
		<-ch
	}

	restartAt := time.Now().UnixNano()
	startServer(t, s.ids, port)
	eventually(t, 5*time.Second, "observer reconnected", obs.IsConnected)
	if err := obs.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("observer flush: %v", err)
	}
	for i, within := range []time.Duration{5 * time.Second, time.Second, time.Second} {
		if hb := receive(t, ch, within); hb.GetSentAtUnixNano() < restartAt {
			t.Errorf("post-restart heartbeat %d has sent_at %d before the restart %d: an outage tick was replayed",
				i, hb.GetSentAtUnixNano(), restartAt)
		}
	}
	if c.Reconnects() < 1 {
		t.Errorf("Reconnects() = %d, want ≥ 1", c.Reconnects())
	}
	for _, want := range []string{`"msg":"nats disconnected"`, `"msg":"nats reconnected"`} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs lack %s\n%s", want, logs.String())
		}
	}
}

// T7 — NATS down at startup is not fatal: the agent retries, skips heartbeats meanwhile,
// and connects and heartbeats once the server appears (AC4, D4).
func TestConnectWhileServerDown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving a port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	logs := &syncBuffer{}
	log := logging.New(logs, slog.LevelDebug)
	ids := agentIDs(t)
	c := connectAgent(t, fmt.Sprintf("nats://127.0.0.1:%d", port), testHost, ids.creds[agentUser], log)
	if c.Connected() {
		t.Fatal("Connected() is true with no server listening")
	}
	runHeartbeat(t, newTestHeartbeat(t, c, testHost, 50*time.Millisecond, log))
	eventually(t, 2*time.Second, "heartbeat skipped logged", func() bool {
		return strings.Contains(logs.String(), `"msg":"heartbeat skipped"`)
	})

	s := startServer(t, ids, port)
	_, ch := observe(t, s, heartbeatSubject(t, testHost))
	eventually(t, 5*time.Second, "nats connected logged", func() bool {
		return strings.Contains(logs.String(), `"msg":"nats connected"`)
	})
	receive(t, ch, 5*time.Second)
}

// L1-M3-A02 T2 — Connect carries the three WAN settings onto the nats.go connection, and a
// zero field takes natsclient's default, never nats.go's own 2s/2m/2 (AC1, D9; spec §7 gotcha d).
func TestConnectCarriesWANOptions(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving a port: %v", err)
	}
	url := fmt.Sprintf("nats://%s", ln.Addr())
	_ = ln.Close()
	rows := []struct {
		name                  string
		timeout, ping         time.Duration
		pings                 int
		wantTimeout, wantPing time.Duration
		wantPings             int
	}{
		{"zero_takes_natsclient_defaults", 0, 0, 0, 10 * time.Second, 20 * time.Second, 3},
		{"explicit_values_carried", 7 * time.Second, 9 * time.Second, 4, 7 * time.Second, 9 * time.Second, 4},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			c := connectAgent(t, url, testHost, "", nil, func(o *Options) {
				o.ConnectTimeout, o.PingInterval, o.MaxPingsOut = r.timeout, r.ping, r.pings
			})
			o := &c.nc.Opts
			if o.Timeout != r.wantTimeout || o.PingInterval != r.wantPing || o.MaxPingsOut != r.wantPings {
				t.Errorf("nats options Timeout/PingInterval/MaxPingsOut = %v/%v/%d, want %v/%v/%d",
					o.Timeout, o.PingInterval, o.MaxPingsOut, r.wantTimeout, r.wantPing, r.wantPings)
			}
		})
	}
}

// stallServer accepts loopback TCP connections, counts them and holds each open without ever
// completing a NATS handshake: it writes info first when set, then reads and discards.
func stallServer(t *testing.T, info string) (port int, accepts func() int64) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("stall listener: %v", err)
	}
	var (
		n      atomic.Int64
		mu     sync.Mutex
		conns  []net.Conn
		closed bool
		wg     sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			n.Add(1)
			mu.Lock()
			if closed {
				mu.Unlock()
				_ = conn.Close()
				return
			}
			conns = append(conns, conn)
			wg.Add(1)
			mu.Unlock()
			go func() {
				defer wg.Done()
				if info != "" {
					_, _ = io.WriteString(conn, info)
				}
				_, _ = io.Copy(io.Discard, conn)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		closed = true
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return ln.Addr().(*net.TCPAddr).Port, n.Load
}

// L1-M3-A02 T3 — an attempt that stalls after the TCP accept, before INFO or inside the TLS
// handshake, is abandoned after ConnectTimeout rather than nats.go's 2s, and retried: a handshake
// timeout is never a TLS refusal (AC3; invariant 10 under D-87). Keep the ceiling under 2s (R6).
func TestConnectTimeoutBoundsAStalledAttempt(t *testing.T) {
	ca := natstest.NewPKI(t).CAFile
	rows := []struct{ name, info string }{
		{"silent", ""},
		{"tls_handshake_stall", "INFO {\"server_id\":\"stall\",\"proto\":1,\"tls_required\":true}\r\n"},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			port, accepts := stallServer(t, r.info)
			logs := &syncBuffer{}
			start := time.Now()
			c := connectAgent(t, fmt.Sprintf("tls://127.0.0.1:%d", port), testHost, "", logging.New(logs, slog.LevelDebug),
				func(o *Options) {
					o.TLSRequired, o.TLSCA = true, ca
					o.ConnectTimeout, o.DrainTimeout = 250*time.Millisecond, 100*time.Millisecond
				})
			took, first := time.Since(start), accepts()
			if took >= 1500*time.Millisecond || first < 1 {
				t.Fatalf("Connect took %v with %d accepted attempt(s); want < 1.5s after one stalled attempt (ConnectTimeout 250ms, not 2s)",
					took, first)
			}
			eventually(t, 2*time.Second, "two more connect attempts", func() bool { return accepts() >= first+2 })
			select {
			case err := <-c.Fatal():
				t.Fatalf("a stalled attempt reached Fatal: %v", err)
			default:
			}
			if strings.Contains(logs.String(), "nats tls refused") {
				t.Errorf("a stalled attempt was logged as a TLS refusal\n%s", logs)
			}
		})
	}
}

// T8 — backoff is exponential from base, capped, jittered by at most +20 %, and never
// overflows to a non-positive delay (AC4, D4).
func TestReconnectDelay(t *testing.T) {
	const base, maxDelay = 500 * time.Millisecond, 10 * time.Second
	rows := []struct {
		attempt int
		lo, hi  time.Duration
	}{
		{1, 500 * time.Millisecond, 600 * time.Millisecond},
		{2, time.Second, 1200 * time.Millisecond},
		{5, 8 * time.Second, 9600 * time.Millisecond},
		{6, 10 * time.Second, 12 * time.Second},
		{0, 500 * time.Millisecond, 600 * time.Millisecond},
		{-3, 500 * time.Millisecond, 600 * time.Millisecond},
		{64, 10 * time.Second, 12 * time.Second},
		{1000, 10 * time.Second, 12 * time.Second},
		{math.MaxInt, 10 * time.Second, 12 * time.Second},
	}
	jitters := map[string]func(int64) int64{
		"zero": func(int64) int64 { return 0 },
		"max":  func(n int64) int64 { return n - 1 },
	}
	for _, r := range rows {
		for name, jitter := range jitters {
			if d := reconnectDelay(r.attempt, base, maxDelay, jitter); d < r.lo || d >= r.hi {
				t.Errorf("reconnectDelay(%d) with %s jitter = %v, want [%v, %v)", r.attempt, name, d, r.lo, r.hi)
			}
		}
	}
}
