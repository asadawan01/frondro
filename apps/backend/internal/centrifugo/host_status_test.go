package centrifugo

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// fakeFeed is a scripted HostTransitions with the real Feed's cap-1 ready channel.
type fakeFeed struct {
	mu      sync.Mutex
	pending []agents.Transition
	drains  int
	ready   chan struct{}
}

func newFakeFeed() *fakeFeed { return &fakeFeed{ready: make(chan struct{}, 1)} }

func (f *fakeFeed) Ready() <-chan struct{} { return f.ready }

func (f *fakeFeed) Drain() []agents.Transition {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drains++
	out := f.pending
	f.pending = nil
	return out
}

// push queues trs (none is a spurious wake) and signals without blocking, as Feed.push does.
func (f *fakeFeed) push(trs ...agents.Transition) {
	f.mu.Lock()
	f.pending = append(f.pending, trs...)
	f.mu.Unlock()
	select {
	case f.ready <- struct{}{}:
	default:
	}
}

func (f *fakeFeed) drained() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.drains
}

type fakeRecords struct {
	mu   sync.Mutex
	recs map[string]agents.Liveness
}

func (r *fakeRecords) Get(hostID string) (agents.Liveness, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.recs[hostID]
	return rec, ok
}

func (r *fakeRecords) set(hostID string, rec agents.Liveness) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recs[hostID] = rec
}

// testClock is the failure-line limiter's clock; it moves only when the test advances it.
type testClock struct{ ns atomic.Int64 }

func (c *testClock) Now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *testClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

// lockedBuffer collects the publisher goroutine's JSON log lines.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) lines(t *testing.T, msg string) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(l.b.String()), "\n") {
		var line map[string]any
		if raw == "" {
			continue
		}
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("log line %q: %v", raw, err)
		}
		if line["msg"] == msg {
			out = append(out, line)
		}
	}
	return out
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not true within 5s", what)
		}
	}
}

// callsOn returns the publish requests that reached channel, in arrival order.
func (s *publishServer) callsOn(channel string) []publishCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []publishCall
	for _, c := range s.calls {
		if c.channel == channel {
			out = append(out, c)
		}
	}
	return out
}

// statusClient is a client on the host_status budget, one attempt of timeout.
func statusClient(srv *publishServer, testCase string, timeout time.Duration) *Client {
	c := srv.client(testCase, testKey)
	c.PublishAttempts, c.PublishTimeout = HostStatusPublishAttempts, timeout
	return c
}

func startPublisher(t *testing.T, cfg HostStatusPublisherConfig) *HostStatusPublisher {
	t.Helper()
	p, err := NewHostStatusPublisher(cfg)
	if err != nil {
		t.Fatalf("NewHostStatusPublisher: %v", err)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop(context.Background()) })
	return p
}

func transition(hostID string, from, to agents.State) agents.Transition {
	return agents.Transition{HostID: hostID, From: from, To: to}
}

var (
	stUnknown = agents.State{Status: agents.StatusUnknown}
	stOnline  = agents.State{Status: agents.StatusOnline}
	stOffline = agents.State{Status: agents.StatusOffline, Reasons: []agents.Reason{agents.ReasonHeartbeatExpired}}
)

// T3 (spec L1-M2-B06 AC4, AC1; D1, D8) — each drained transition is exactly one publish on
// EventsChannel(tr.HostID) carrying tr.To and the record read at publish time; an empty drain and
// an empty host id publish nothing; and a record naming another host never moves the channel or
// hostId (invariant 8). host_02's publish closes the run: one goroutine publishes in order, so by
// the time it lands every earlier publish has, and the totals are exact without a sleep.
func TestHostStatusPublisherOnePerTransition(t *testing.T) {
	srv := newPublishServer(t)
	feed, logs := newFakeFeed(), &lockedBuffer{}
	records := &fakeRecords{recs: map[string]agents.Liveness{"host_01": hostRecord()}}
	startPublisher(t, HostStatusPublisherConfig{Client: statusClient(srv, "ok", HostStatusPublishTimeout), Feed: feed,
		Records: records, Logger: logging.New(logs, slog.LevelDebug)})
	ch1, ch2 := EventsChannel("host_01"), EventsChannel("host_02")

	feed.push(transition("host_01", stUnknown, stOnline))
	eventually(t, "the online publish", func() bool { return srv.count() == 1 })
	feed.push() // a spurious wake: Ready with nothing to drain
	eventually(t, "the empty drain", func() bool { return feed.drained() == 2 })
	feed.push(transition("host_01", stUnknown, stOffline)) // a merged unknown → online → offline
	eventually(t, "the offline publish", func() bool { return srv.count() == 2 })
	spoofed := hostRecord()
	spoofed.HostID, spoofed.AgentID = "host_02", "agent-host_02"
	records.set("host_01", spoofed)
	feed.push(transition("host_01", stOffline, stOnline))
	eventually(t, "the third publish", func() bool { return srv.count() == 3 })
	feed.push(transition("", stUnknown, stOnline), transition("host_02", stUnknown, stOnline))
	eventually(t, "host_02's publish", func() bool { return len(srv.callsOn(ch2)) == 1 })

	marshal := func(env HostStatus) string {
		raw, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshalling: %v", err)
		}
		return string(raw)
	}
	got := srv.callsOn(ch1)
	if srv.count() != 4 || len(got) != 3 {
		t.Fatalf("%d publishes, %d on %s; want 4 and 3: one per non-empty transition", srv.count(), len(got), ch1)
	}
	for i, want := range []string{
		marshal(HostStatusEnvelope("host_01", stOnline, hostRecord(), true)),
		marshal(HostStatusEnvelope("host_01", stOffline, hostRecord(), true)),
		marshal(HostStatusEnvelope("host_01", stOnline, spoofed, true)),
	} {
		if string(got[i].data) != want {
			t.Errorf("publish %d on %s = %s,\n want %s", i, ch1, got[i].data, want)
		}
	}
	if !strings.Contains(string(got[2].data), `"hostId":"host_01"`) {
		t.Errorf("a record naming host_02 moved hostId: %s", got[2].data)
	}
	if want := marshal(HostStatusEnvelope("host_02", stOnline, agents.Liveness{}, false)); string(srv.callsOn(ch2)[0].data) != want {
		t.Errorf("host_02 with no record = %s, want %s", srv.callsOn(ch2)[0].data, want)
	}
	if n := len(logs.lines(t, "host status not publishable, dropped")); n != 1 {
		t.Errorf("%d not-publishable lines, want 1 for the empty host id", n)
	}
}

// T4 (spec L1-M2-B06 AC4; D2, D14; invariants 5 and 9) — two hosts, one misbehaving. host_01's
// channel hangs, then answers 500 (retryable on the default budget); each round host_02 still
// publishes after it, host_01 gets exactly one attempt, each failure counts once, and the failure
// line is once per host per minute with the count since the previous line.
func TestHostStatusPublisherIsolatesHosts(t *testing.T) {
	srv := newPublishServer(t)
	ch1, ch2 := EventsChannel("host_01"), EventsChannel("host_02")
	srv.onChannel(ch1, "hang")
	c := statusClient(srv, "ok", 100*time.Millisecond)
	m := metrics.NewBackend()
	c.PublishErrors = m.CentrifugoPublishErrorsTotal
	clock := &testClock{}
	clock.ns.Store(time.Date(2026, 10, 10, 9, 0, 0, 0, time.UTC).UnixNano())
	feed, logs := newFakeFeed(), &lockedBuffer{}
	startPublisher(t, HostStatusPublisherConfig{Client: c, Feed: feed, Records: &fakeRecords{recs: map[string]agents.Liveness{}},
		Logger: logging.New(logs, slog.LevelDebug), Now: clock.Now})

	for round, r := range []struct {
		testCase  string
		advance   time.Duration
		lines     int
		lastCount float64
	}{
		{"hang", 0, 1, 1},
		{"server_error", 30 * time.Second, 1, 1}, // inside the minute: counted, not logged
		{"server_error", 31 * time.Second, 2, 2}, // 61 s after the first line: logged with failures=2
	} {
		srv.onChannel(ch1, r.testCase)
		clock.Advance(r.advance)
		from, to := stUnknown, stOnline
		if round%2 == 1 {
			from, to = stOnline, stUnknown
		}
		feed.push(transition("host_01", from, to), transition("host_02", from, to))
		eventually(t, "host_02's publish", func() bool { return len(srv.callsOn(ch2)) == round+1 })
		failed := logs.lines(t, "host status publish failed")
		switch {
		case len(srv.callsOn(ch1)) != round+1:
			t.Errorf("round %d: %d attempts on %s, want exactly %d (one per round)", round, len(srv.callsOn(ch1)), ch1, round+1)
		case m.CentrifugoPublishErrorsTotal.Value() != uint64(round+1):
			t.Errorf("round %d: centrifugo_publish_errors_total = %d, want %d", round, m.CentrifugoPublishErrorsTotal.Value(), round+1)
		case len(failed) != r.lines:
			t.Errorf("round %d: %d failure lines, want %d", round, len(failed), r.lines)
		default:
			last := failed[len(failed)-1]
			if last[logging.KeyHostID] != "host_01" || last["failures"] != r.lastCount || last["level"] != "WARN" {
				t.Errorf("round %d: failure line %v, want Warn host_id=host_01 failures=%v", round, last, r.lastCount)
			}
		}
	}
}

// T5 (spec L1-M2-B06 AC4; D3, D4, D13) — the constructor refuses a nil collaborator and a client on
// any budget but one attempt; Start is once; Stop cancels a hung publish promptly without logging
// it as a failure, is idempotent, and leaves nothing draining the feed afterwards.
func TestHostStatusPublisherLifecycle(t *testing.T) {
	srv := newPublishServer(t)
	feed, records := newFakeFeed(), &fakeRecords{recs: map[string]agents.Liveness{}}
	good := statusClient(srv, "hang", 30*time.Second)
	for name, cfg := range map[string]HostStatusPublisherConfig{
		"nil client":       {Feed: feed, Records: records},
		"nil feed":         {Client: good, Records: records},
		"nil records":      {Client: good, Feed: feed},
		"multi-attempt cf": {Client: srv.client("ok", testKey), Feed: feed, Records: records},
	} {
		if p, err := NewHostStatusPublisher(cfg); err == nil || p != nil {
			t.Errorf("%s: NewHostStatusPublisher = %v, %v; want an error", name, p, err)
		}
	}

	logs := &lockedBuffer{}
	p, err := NewHostStatusPublisher(HostStatusPublisherConfig{Client: good, Feed: feed, Records: records,
		Logger: logging.New(logs, slog.LevelDebug)})
	if err != nil {
		t.Fatalf("NewHostStatusPublisher: %v", err)
	}
	ctx := context.Background()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := p.Start(ctx); err == nil {
		t.Error("a second Start returned nil")
	}
	feed.push(transition("host_01", stUnknown, stOnline))
	eventually(t, "the hung publish in flight", func() bool { return srv.count() == 1 })

	start := time.Now()
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := p.Stop(sctx); err != nil || time.Since(start) > 2*time.Second {
		t.Errorf("Stop during a hung publish = %v after %v, want nil within 2s", err, time.Since(start))
	}
	if err := p.Stop(ctx); err != nil {
		t.Errorf("a second Stop = %v, want nil", err)
	}
	drains := feed.drained()
	feed.push(transition("host_02", stUnknown, stOnline))
	if feed.drained() != drains || srv.count() != 1 {
		t.Errorf("after Stop: %d drains (was %d) and %d publishes, want nothing more", feed.drained(), drains, srv.count())
	}
	if err := p.Start(ctx); err == nil {
		t.Error("Start after Stop returned nil")
	}
	for msg, want := range map[string]int{"host status publisher started": 1, "host status publisher stopped": 1, "host status publish failed": 0} {
		if n := len(logs.lines(t, msg)); n != want {
			t.Errorf("%d %q lines, want %d", n, msg, want)
		}
	}
}
