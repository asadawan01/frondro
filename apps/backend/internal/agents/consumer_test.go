package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Live cases run an in-process operator-mode TLS server. The consumer's connection holds the
// committed users.backend grants and each publisher a rendered agent grant, so a subscription
// or publish the grants deny fails the test. Waiting is a bounded eventually poll, never a sleep.

const (
	host1, host2, host3 = "host_01", "host_02", "host_03" // host_03 is never registered
)

type liveNATS struct {
	srv    *server.Server
	op     *natstest.Operator
	pki    natstest.PKI
	grants natsgrants.File
}

func startLive(t *testing.T) *liveNATS {
	t.Helper()
	pki, op, o := natstest.NewPKI(t), natstest.NewOperator(t), natstest.Options(t)
	o.JetStream = false // heartbeats are Core NATS only
	op.Configure(o)
	natstest.RequireTLS(t, o, pki)
	f, err := natsgrants.Load("../../../../" + natsgrants.Path)
	if err != nil {
		t.Fatalf("loading the committed grants: %v", err)
	}
	return &liveNATS{srv: natstest.Start(t, o), op: op, pki: pki, grants: f}
}

// connect mints name with g (nil = unrestricted) and connects over verified TLS. Any
// permissions violation on the connection fails the test at cleanup.
func (n *liveNATS) connect(t *testing.T, name string, g *natsgrants.Grants) *nats.Conn {
	t.Helper()
	var denied atomic.Value
	nc, err := nats.Connect(natstest.URL(n.srv, "tls"), nats.UserCredentials(n.op.Creds(t, name, g)),
		nats.RootCAs(n.pki.CAFile), nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				denied.Store(err)
			}
		}))
	if err != nil {
		t.Fatalf("connect %s: %v", name, err)
	}
	t.Cleanup(func() {
		nc.Close()
		if err := denied.Load(); err != nil {
			t.Errorf("%s hit a permissions violation: %v", name, err)
		}
	})
	return nc
}

func (n *liveNATS) backend(t *testing.T) *nats.Conn {
	t.Helper()
	g := n.grants.Users["backend"]
	return n.connect(t, "backend", &g)
}

func (n *liveNATS) agent(t *testing.T, host string) *nats.Conn {
	t.Helper()
	g, err := n.grants.RenderAgent(host)
	if err != nil {
		t.Fatalf("rendering %s's grants: %v", host, err)
	}
	return n.connect(t, "agent-"+host, &g)
}

// fakeClock is the receive-time seam: it moves only when the test advances it.
type fakeClock struct{ ns atomic.Int64 }

func newClock() *fakeClock {
	c := &fakeClock{}
	c.ns.Store(base.UnixNano())
	return c
}
func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

// membership is a map-backed admission.Membership; a host in failing answers a registry error.
type membership struct{ registered, failing map[string]bool }

func (m membership) Registered(_ context.Context, hostID string) (bool, error) {
	if m.failing[hostID] {
		return false, errors.New("registry unavailable")
	}
	return m.registered[hostID], nil
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// lines returns the decoded log lines whose msg is msg ("" = every line).
func (s *syncBuffer) lines(msg string) []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(s.b.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil && (msg == "" || m["msg"] == msg) {
			out = append(out, m)
		}
	}
	return out
}

type fixture struct {
	c    *Consumer
	reg  *Registry
	rej  *admission.Rejections
	logs *syncBuffer
}

// newFixture builds a consumer on conn (nil = an unconnected stand-in for handle-only cases).
func newFixture(t *testing.T, conn *nats.Conn, m admission.Membership, now func() time.Time) *fixture {
	t.Helper()
	if conn == nil {
		conn = &nats.Conn{}
	}
	f := &fixture{reg: NewRegistry(), logs: &syncBuffer{}}
	f.rej = admission.NewRejections(admission.RejectionsConfig{})
	c, err := NewConsumer(Config{Conn: conn, Registry: f.reg, Rejections: f.rej, Membership: m,
		Logger: logging.New(f.logs, slog.LevelDebug), Now: now})
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	f.c = c
	return f
}

// start starts f's consumer, flushes the subscribe so the interest reaches the server before
// any publisher does (Core NATS retains nothing), and stops it at cleanup.
func (f *fixture) start(t *testing.T) {
	t.Helper()
	if err := f.c.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := f.c.cfg.Conn.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("flushing the subscribe: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = f.c.Stop(ctx)
	})
}

func heartbeat(host, session string, sent time.Time) *messagingv1.AgentHeartbeat {
	hb := &messagingv1.AgentHeartbeat{SchemaVersion: 1, HostId: host, AgentId: "agent-" + host, AgentVersion: "1.4.0",
		SessionId: session, DockerConnectivity: messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED}
	if !sent.IsZero() {
		hb.SentAtUnixNano = sent.UnixNano()
	}
	return hb
}

func marshal(t *testing.T, hb *messagingv1.AgentHeartbeat) []byte {
	t.Helper()
	b, err := proto.Marshal(hb)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func heartbeatSubject(t *testing.T, host string) string {
	t.Helper()
	s, err := subjects.AgentHeartbeat(host)
	if err != nil {
		t.Fatalf("heartbeat subject: %v", err)
	}
	return s
}

// publish sends data on host's heartbeat subject through nc and flushes.
func publish(t *testing.T, nc *nats.Conn, subject string, data []byte) {
	t.Helper()
	if err := nc.Publish(subject, data); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := nc.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("publisher flush: %v", err)
	}
}

func eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(within); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not true within %v", what, within)
		}
	}
}

func heartbeatsOf(r *Registry, host string) uint64 {
	rec, ok := r.Get(host)
	if !ok || len(rec.Sessions) == 0 {
		return 0
	}
	return rec.Sessions[0].Heartbeats
}

// want is the record an accepted hb received at recv must produce, every §6.1 field.
func want(host string, hb *messagingv1.AgentHeartbeat, recv time.Time, sessions ...Session) Liveness {
	l := Liveness{HostID: host, ReceivedAt: recv, AgentID: hb.GetAgentId(), AgentVersion: hb.GetAgentVersion(),
		SessionID: hb.GetSessionId(), Docker: hb.GetDockerConnectivity(),
		ActiveLogStreams: hb.GetActiveLogStreams(), ActiveStatsStreams: hb.GetActiveStatsStreams(),
		ActiveStreamLeases: hb.GetActiveStreamLeases(), LogEntriesDroppedTotal: hb.GetLogEntriesDroppedTotal(),
		QueueOverflowTotal: hb.GetQueueOverflowTotal(), JetStreamPublishErrorsTotal: hb.GetJetstreamPublishErrorsTotal(),
		Sessions: sessions}
	if sent := hb.GetSentAtUnixNano(); sent > 0 {
		l.SentAt, l.ClockOffset, l.ClockOffsetKnown = time.Unix(0, sent).UTC(), time.Duration(recv.UnixNano()-sent), true
	}
	return l
}

// T1 — the Done-when with two hosts: each host's record is its own latest heartbeat in every
// field, received on the backend clock with the offset recv − sent_at. host_01's second
// heartbeat overwrites only host_01. ReceivedAt is stored raw (DeepEqual against the clock's
// own value fails on a .UTC() copy).
func TestTwoHostsEachKeepTheirLatestHeartbeat(t *testing.T) {
	n := startLive(t)
	clock := newClock()
	f := newFixture(t, n.backend(t), membership{registered: map[string]bool{host1: true, host2: true}}, clock.Now)
	f.start(t)
	a1, a2 := n.agent(t, host1), n.agent(t, host2)

	first1 := heartbeat(host1, "s1-a", base.Add(-1500*time.Millisecond))
	first1.ActiveLogStreams, first1.LogEntriesDroppedTotal = 2, 7
	first2 := heartbeat(host2, "s2-a", base.Add(250*time.Millisecond))
	first2.DockerConnectivity = messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNAVAILABLE
	first2.ActiveStatsStreams, first2.QueueOverflowTotal = 3, 11
	publish(t, a1, heartbeatSubject(t, host1), marshal(t, first1))
	publish(t, a2, heartbeatSubject(t, host2), marshal(t, first2))
	eventually(t, 5*time.Second, "both hosts recorded", func() bool { return len(f.reg.Snapshot()) == 2 })
	recv1 := clock.Now()

	clock.Advance(10 * time.Second)
	recv2 := clock.Now()
	second1 := heartbeat(host1, "s1-a", recv2.Add(-40*time.Millisecond))
	second1.ActiveLogStreams, second1.ActiveStatsStreams, second1.ActiveStreamLeases = 5, 4, 6
	second1.LogEntriesDroppedTotal, second1.QueueOverflowTotal, second1.JetstreamPublishErrorsTotal = 9, 1, 13
	publish(t, a1, heartbeatSubject(t, host1), marshal(t, second1))
	eventually(t, 5*time.Second, "host_01's second heartbeat", func() bool { return heartbeatsOf(f.reg, host1) == 2 })

	snap := f.reg.Snapshot()
	if len(snap) != 2 || snap[0].HostID != host1 || snap[1].HostID != host2 {
		t.Fatalf("Snapshot %+v, want host_01 then host_02", snap)
	}
	for _, c := range []struct{ got, want Liveness }{
		{snap[0], want(host1, second1, recv2, Session{ID: "s1-a", FirstReceivedAt: recv1, LastReceivedAt: recv2, Heartbeats: 2,
			PublishErrorsTotal: 13, PublishErrorsRoseAt: recv2})}, // 0 → 13 on one session is a rise (L1-M2-B05 D5)
		{snap[1], want(host2, first2, recv1, Session{ID: "s2-a", FirstReceivedAt: recv1, LastReceivedAt: recv1, Heartbeats: 1})},
	} {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("%s record\n got %+v\nwant %+v", c.want.HostID, c.got, c.want)
		}
	}
	if snap[0].ClockOffset != 40*time.Millisecond || snap[1].ClockOffset != -250*time.Millisecond {
		t.Errorf("offsets %v and %v, want 40ms (host_01 behind) and -250ms (host_02 ahead)", snap[0].ClockOffset, snap[1].ClockOffset)
	}
	if got := f.rej.Snapshot(); len(got) != 0 {
		t.Errorf("rejections %v, want none for two honest hosts", got)
	}
}

// T4 — invariant 8 and the unregistered host: each rejection is dropped and counted under the
// subject's host (the parser-refused subject under Unattributed), undecodable and registry
// failures are counted nowhere, nothing rejected creates or changes a record, and host_01's next
// heartbeat after each is still recorded (D12; B02 D1–D5, B03 D1/D4, X05 H2).
func TestRejectedHeartbeatsAreDroppedAndCountedUnderTheSubjectHost(t *testing.T) {
	n := startLive(t)
	f := newFixture(t, n.backend(t), membership{registered: map[string]bool{host1: true}, failing: map[string]bool{host2: true}}, nil)
	f.start(t)
	a1, a2, a3 := n.agent(t, host1), n.agent(t, host2), n.agent(t, host3)
	admin := n.connect(t, "admin", nil)
	// A 65-byte host token: the wildcard admits it, the parser refuses it (ids are ≤ 64 bytes).
	refused := strings.Replace(heartbeatSubject(t, host1), host1, strings.Repeat("h", 65), 1)

	var accepted uint32 // host_01's legitimate heartbeats so far
	for _, r := range []struct {
		name    string
		pub     *nats.Conn
		subject string
		data    []byte
		host    string           // the counted host; "" with reason "" = uncounted
		reason  admission.Reason // "" = uncounted
		warn    string           // the uncounted row's rate-limited Warn
	}{
		{"spoof_names_another_host", a2, heartbeatSubject(t, host2), marshal(t, heartbeat(host1, "spoof", time.Time{})),
			host2, admission.ReasonHostMismatch, ""},
		{"unregistered_host", a3, heartbeatSubject(t, host3), marshal(t, heartbeat(host3, "s3", time.Time{})),
			host3, admission.ReasonUnregisteredHost, ""},
		{"subject_the_parser_refuses", admin, refused, marshal(t, heartbeat(host1, "spoof", time.Time{})),
			admission.Unattributed, admission.ReasonInvalidSubject, ""},
		{"undecodable", a2, heartbeatSubject(t, host2), []byte{0xff}, "", "", "heartbeat undecodable, dropped"},
		{"registry_error", a2, heartbeatSubject(t, host2), marshal(t, heartbeat(host2, "s2", time.Time{})),
			"", "", "heartbeat host registry check failed, dropped"},
	} {
		t.Run(r.name, func(t *testing.T) {
			before := f.rej.Snapshot()
			publish(t, r.pub, r.subject, r.data)
			if r.reason != "" {
				eventually(t, 5*time.Second, "the rejection counted", func() bool { return f.rej.Count(r.host, r.reason) == 1 })
				if got := len(f.rej.Snapshot()); got != len(before)+1 {
					t.Errorf("%d (host, reason) pairs after one rejection, want %d", got, len(before)+1)
				}
			} else {
				eventually(t, 5*time.Second, "the "+r.warn+" line", func() bool { return len(f.logs.lines(r.warn)) == 1 })
				if got := f.rej.Snapshot(); !reflect.DeepEqual(got, before) {
					t.Errorf("rejections %v, want unchanged %v: this drop is uncounted", got, before)
				}
			}
			for _, reason := range admission.Reasons() {
				if n := f.rej.Count(host1, reason); n != 0 {
					t.Errorf("Count(host_01, %s) = %d: a spoof is never counted under the host it names", reason, n)
				}
			}

			accepted++
			legit := heartbeat(host1, "s1", time.Time{})
			legit.ActiveLogStreams = accepted
			publish(t, a1, heartbeatSubject(t, host1), marshal(t, legit))
			eventually(t, 5*time.Second, "host_01's next heartbeat", func() bool { return heartbeatsOf(f.reg, host1) == uint64(accepted) })
			snap := f.reg.Snapshot()
			if len(snap) != 1 || snap[0].SessionID != "s1" || snap[0].AgentID != "agent-"+host1 || snap[0].ActiveLogStreams != accepted {
				t.Errorf("records %+v, want only host_01's own latest heartbeat", snap)
			}
		})
	}
}

// T5 — the log contract, driven through handle (D11, D12): one first-seen line per host with
// agent_session_id and the offset, nothing per heartbeat, session changes and uncounted drops
// at most once per host per minute with the suppressed count carried into the next line.
func TestHeartbeatLogContract(t *testing.T) {
	subj := func(host string) string { return heartbeatSubject(t, host) }
	msg := func(host string, data []byte) *nats.Msg { return &nats.Msg{Subject: subj(host), Data: data} }
	hb := func(host, session string) []byte {
		return marshal(t, heartbeat(host, session, base.Add(-1500*time.Millisecond)))
	}
	for _, r := range []struct {
		name    string
		failing bool
		run     func(f *fixture, clock *fakeClock)
		line    string
		check   func(t *testing.T, lines []map[string]any)
		total   int // every line the row may write: nothing is logged per heartbeat (D11)
	}{
		{"first_seen", false, func(f *fixture, _ *fakeClock) {
			f.c.handle(context.Background(), msg(host1, hb(host1, "s1")))
			f.c.handle(context.Background(), msg(host1, hb(host1, "s1")))
		}, "agent heartbeat first seen", func(t *testing.T, lines []map[string]any) {
			if len(lines) != 1 {
				t.Fatalf("%d lines, want 1: no line per heartbeat", len(lines))
			}
			for k, v := range map[string]any{"host_id": host1, "agent_id": "agent-" + host1, "agent_session_id": "s1",
				"agent_version": "1.4.0", "docker_connectivity": "DOCKER_CONNECTIVITY_CONNECTED", "clock_offset_ms": float64(1500)} {
				if lines[0][k] != v {
					t.Errorf("%s = %v, want %v: %v", k, lines[0][k], v, lines[0])
				}
			}
		}, 1},
		{"session_changed", false, func(f *fixture, clock *fakeClock) {
			for _, s := range []string{"s1", "s2", "s1", "s2", "s1", "s2"} {
				f.c.handle(context.Background(), msg(host1, hb(host1, s)))
			}
			clock.Advance(time.Minute)
			f.c.handle(context.Background(), msg(host1, hb(host1, "s3")))
		}, "agent session changed", func(t *testing.T, lines []map[string]any) {
			if len(lines) != 2 {
				t.Fatalf("%d lines, want 2: one per host per minute", len(lines))
			}
			if lines[0]["agent_session_id"] != "s2" || lines[0]["previous_agent_session_id"] != "s1" || lines[0]["session_changes"] != float64(1) {
				t.Errorf("first line %v, want s1 → s2 with 1 change", lines[0])
			}
			if lines[1]["agent_session_id"] != "s3" || lines[1]["previous_agent_session_id"] != "s2" || lines[1]["session_changes"] != float64(5) {
				t.Errorf("second line %v, want s2 → s3 carrying the 4 suppressed changes plus itself", lines[1])
			}
		}, 3},
		{"undecodable", false, func(f *fixture, clock *fakeClock) {
			for range 3 {
				f.c.handle(context.Background(), msg(host2, []byte{0xff}))
			}
			f.c.handle(context.Background(), msg(host1, []byte{0xff}))
			clock.Advance(time.Minute)
			f.c.handle(context.Background(), msg(host2, []byte{0xff}))
		}, "heartbeat undecodable, dropped", func(t *testing.T, lines []map[string]any) {
			assertLimited(t, lines, "undecodable")
		}, 3},
		{"registry_error", true, func(f *fixture, clock *fakeClock) {
			for range 3 {
				f.c.handle(context.Background(), msg(host2, hb(host2, "s2")))
			}
			f.c.handle(context.Background(), msg(host1, hb(host1, "s1")))
			clock.Advance(time.Minute)
			f.c.handle(context.Background(), msg(host2, hb(host2, "s2")))
		}, "heartbeat host registry check failed, dropped", func(t *testing.T, lines []map[string]any) {
			assertLimited(t, lines, "registry_errors")
		}, 3},
	} {
		t.Run(r.name, func(t *testing.T) {
			clock := newClock()
			m := membership{registered: map[string]bool{host1: true, host2: true}}
			if r.failing {
				m.failing = map[string]bool{host1: true, host2: true}
			}
			f := newFixture(t, nil, m, clock.Now)
			r.run(f, clock)
			r.check(t, f.logs.lines(r.line))
			if all := f.logs.lines(""); len(all) != r.total {
				t.Errorf("%d log lines in all, want %d: nothing is logged per heartbeat\n%v", len(all), r.total, all)
			}
		})
	}
}

// assertLimited checks the uncounted-drop rows: host_02's three drops log once, host_01's own
// drop logs on its own, and host_02's next drop after a minute logs with count 3 (two
// suppressed plus itself).
func assertLimited(t *testing.T, lines []map[string]any, countKey string) {
	t.Helper()
	var got []string
	for _, l := range lines {
		got = append(got, fmt.Sprintf("%v=%v", l["host_id"], l[countKey]))
	}
	if want := []string{host2 + "=1", host1 + "=1", host2 + "=3"}; strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("lines %v, want %v (host=%s)", got, want, countKey)
	}
}

// T6 — invariant 5 under a misbehaving host (D5, D10): with the handler held, host_02's flood
// is shed by nats.go beyond the pending bound and counted in Dropped(), the high-water mark
// never passes the bound, and once the handler frees host_01's next heartbeat is recorded with
// its own session and receive time. The flood itself reached the registry at most bound times.
func TestPendingBufferIsBoundedAndAFloodDoesNotStick(t *testing.T) {
	const sent = 2*heartbeatPendingMsgs + 10
	n := startLive(t)
	clock := newClock()
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)
	var calls atomic.Int64
	held := func() time.Time {
		if calls.Add(1) == 1 {
			<-gate
		}
		return clock.Now()
	}
	f := newFixture(t, n.backend(t), membership{registered: map[string]bool{host1: true, host2: true}}, held)
	f.start(t)
	if msgs, bytes, err := f.c.sub.PendingLimits(); err != nil || msgs != heartbeatPendingMsgs || bytes != heartbeatPendingBytes {
		t.Errorf("pending limits %d msgs, %d bytes (%v), want D5's %d and %d", msgs, bytes, err, heartbeatPendingMsgs, heartbeatPendingBytes)
	}

	a1, a2 := n.agent(t, host1), n.agent(t, host2)
	flood := marshal(t, heartbeat(host2, "noisy", time.Time{}))
	for range sent {
		if err := a2.Publish(heartbeatSubject(t, host2), flood); err != nil {
			t.Fatalf("flood publish: %v", err)
		}
	}
	if err := a2.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("flood flush: %v", err)
	}
	eventually(t, 5*time.Second, "the flood beyond the bound shed", func() bool { return f.c.Dropped() >= sent-heartbeatPendingMsgs })
	// nats.go raises the high-water mark before its limit check (nats.go v1.51.0 :3779-3790), so
	// the arriving message it then sheds is counted once: limit + 1 is the ceiling.
	if high, _, err := f.c.sub.MaxPending(); err != nil || high > heartbeatPendingMsgs+1 {
		t.Errorf("pending high-water mark %d msgs (%v), want ≤ %d + the one shed on arrival", high, err, heartbeatPendingMsgs)
	}
	dropped := f.c.Dropped()

	release()
	clock.Advance(time.Second)
	publish(t, a1, heartbeatSubject(t, host1), marshal(t, heartbeat(host1, "quiet", time.Time{})))
	eventually(t, 5*time.Second, "host_01 recorded after the flood", func() bool { _, ok := f.reg.Get(host1); return ok })
	rec, _ := f.reg.Get(host1)
	if rec.SessionID != "quiet" || !rec.ReceivedAt.Equal(clock.Now()) {
		t.Errorf("host_01 record session %q received %v, want its own session at %v", rec.SessionID, rec.ReceivedAt, clock.Now())
	}
	delivered := heartbeatsOf(f.reg, host2)
	if delivered == 0 || delivered > heartbeatPendingMsgs {
		t.Errorf("host_02's flood reached the registry %d times, want 1..%d", delivered, heartbeatPendingMsgs)
	}
	t.Logf("flood of %d: %d shed (Dropped), %d recorded, bound %d", sent, dropped, delivered, heartbeatPendingMsgs)
}

// T7 — a plain subscription, not a queue group (D1, scope §3.1.4): two consumers on two backend
// connections each record every heartbeat of both hosts. A queue group would split them.
func TestEveryReplicaSeesEveryHost(t *testing.T) {
	n := startLive(t)
	m := membership{registered: map[string]bool{host1: true, host2: true}}
	replicas := []*fixture{newFixture(t, n.backend(t), m, nil), newFixture(t, n.backend(t), m, nil)}
	for _, f := range replicas {
		f.start(t)
	}
	if s := replicas[0].c.sub; s.Subject != subjects.AgentHeartbeatAll || s.Queue != "" {
		t.Errorf("subscription %q queue %q, want %q and no queue group", s.Subject, s.Queue, subjects.AgentHeartbeatAll)
	}
	for _, h := range []string{host1, host2} {
		a := n.agent(t, h)
		for range 3 {
			publish(t, a, heartbeatSubject(t, h), marshal(t, heartbeat(h, "s-"+h, time.Time{})))
		}
	}
	for i, f := range replicas {
		eventually(t, 5*time.Second, "every heartbeat on every replica", func() bool {
			return heartbeatsOf(f.reg, host1) == 3 && heartbeatsOf(f.reg, host2) == 3
		})
		if err := f.c.cfg.Conn.FlushTimeout(3 * time.Second); err != nil {
			t.Fatalf("replica %d flush: %v", i, err)
		}
		if a, b := heartbeatsOf(f.reg, host1), heartbeatsOf(f.reg, host2); a != 3 || b != 3 {
			t.Errorf("replica %d recorded %d and %d heartbeats, want 3 and 3", i, a, b)
		}
	}
}

// T8 — construction refuses a missing required collaborator before any I/O; Logger and Now
// default.
func TestNewConsumerRejectsIncompleteConfig(t *testing.T) {
	full := Config{Conn: &nats.Conn{}, Registry: NewRegistry(), Rejections: admission.NewRejections(admission.RejectionsConfig{}),
		Membership: membership{}}
	for _, r := range []struct {
		name  string
		edit  func(*Config)
		valid bool
	}{
		{"nil_conn", func(c *Config) { c.Conn = nil }, false},
		{"nil_registry", func(c *Config) { c.Registry = nil }, false},
		{"nil_rejections", func(c *Config) { c.Rejections = nil }, false},
		{"nil_membership", func(c *Config) { c.Membership = nil }, false},
		{"nil_logger_and_now", func(c *Config) { c.Logger, c.Now = nil, nil }, true},
	} {
		t.Run(r.name, func(t *testing.T) {
			cfg := full
			r.edit(&cfg)
			c, err := NewConsumer(cfg)
			if (err == nil) != r.valid || (c != nil) != r.valid {
				t.Errorf("NewConsumer = %v, %v; want valid %t", c, err, r.valid)
			}
		})
	}
}

// L1-M2-B05 T8 — the OnAccepted seam (D13, invariant 8): exactly one call per accepted heartbeat,
// with the subject's host, after observe (the hook reads the new session back); none for any
// dropped heartbeat; a nil hook is allowed.
func TestOnAcceptedFiresOnlyForAcceptedHeartbeats(t *testing.T) {
	const host4 = "host_04" // registered, but the membership check fails for it
	m := membership{registered: map[string]bool{host1: true, host2: true, host4: true}, failing: map[string]bool{host4: true}}
	for _, r := range []struct {
		name, subjectHost string
		data              []byte
		want              []string // host/session as the hook read it back
	}{
		{"accepted", host2, marshal(t, heartbeat(host2, "s2-new", time.Time{})), []string{host2 + "/s2-new"}},
		{"host_mismatch", host2, marshal(t, heartbeat(host1, "spoof", time.Time{})), nil},
		{"unregistered_host", host3, marshal(t, heartbeat(host3, "s3", time.Time{})), nil},
		{"undecodable", host2, []byte{0xff}, nil},
		{"membership_error", host4, marshal(t, heartbeat(host4, "s4", time.Time{})), nil},
	} {
		t.Run(r.name, func(t *testing.T) {
			reg := NewRegistry()
			var calls []string
			c, err := NewConsumer(Config{Conn: &nats.Conn{}, Registry: reg, Rejections: admission.NewRejections(admission.RejectionsConfig{}),
				Membership: m, OnAccepted: func(h string) { rec, _ := reg.Get(h); calls = append(calls, h+"/"+rec.SessionID) }})
			if err != nil {
				t.Fatalf("NewConsumer: %v", err)
			}
			c.handle(context.Background(), &nats.Msg{Subject: heartbeatSubject(t, r.subjectHost), Data: r.data})
			if !reflect.DeepEqual(calls, r.want) {
				t.Errorf("OnAccepted calls %q, want %q", calls, r.want)
			}
		})
	}
	f := newFixture(t, nil, m, nil) // OnAccepted nil
	f.c.handle(context.Background(), &nats.Msg{Subject: heartbeatSubject(t, host2), Data: marshal(t, heartbeat(host2, "s2", time.Time{}))})
	if heartbeatsOf(f.reg, host2) != 1 {
		t.Error("a nil OnAccepted stopped the heartbeat being recorded")
	}
}

// T9 — the lifecycle: one Start, an idempotent and bounded Stop that logs the final shed count,
// and nothing recorded after Stop.
func TestConsumerLifecycle(t *testing.T) {
	n := startLive(t)
	f := newFixture(t, n.backend(t), membership{registered: map[string]bool{host1: true}}, nil)
	f.start(t)
	if err := f.c.Start(context.Background()); err == nil {
		t.Error("a second Start returned nil, want an error")
	}
	a1 := n.agent(t, host1)
	publish(t, a1, heartbeatSubject(t, host1), marshal(t, heartbeat(host1, "s1", time.Time{})))
	eventually(t, 5*time.Second, "the first heartbeat", func() bool { return heartbeatsOf(f.reg, host1) == 1 })

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	if err := f.c.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("Stop took %v, past its deadline", elapsed)
	}
	if err := f.c.Stop(ctx); err != nil {
		t.Errorf("a second Stop returned %v, want nil", err)
	}
	if d := f.c.Dropped(); d != 0 {
		t.Errorf("Dropped() = %d after Stop, want 0", d)
	}
	if lines := f.logs.lines("heartbeat subscription stopped"); len(lines) != 1 || lines[0]["dropped"] != float64(0) {
		t.Errorf("stop lines %v, want one carrying dropped=0", lines)
	}

	publish(t, a1, heartbeatSubject(t, host1), marshal(t, heartbeat(host1, "s1", time.Time{})))
	if err := f.c.cfg.Conn.FlushTimeout(3 * time.Second); err != nil {
		t.Fatalf("subscriber flush: %v", err)
	}
	if got := heartbeatsOf(f.reg, host1); got != 1 {
		t.Errorf("%d heartbeats recorded after Stop, want the 1 from before it", got)
	}
}
