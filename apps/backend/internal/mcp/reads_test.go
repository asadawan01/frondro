package mcp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

var apiID = hexID("cd", 'c')

// gate holds reads until opened; entered receives once per held read. open is idempotent; the
// test registers it as a cleanup after newToolServer, so it runs before srv.Close waits for the
// handlers (cleanups run last in, first out).
type gate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newGate() *gate { return &gate{entered: make(chan struct{}, 16), release: make(chan struct{})} }

func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

func (g *gate) hold() { g.entered <- struct{}{}; <-g.release }

func (g *gate) await(t *testing.T, n int) {
	t.Helper()
	for range n {
		select {
		case <-g.entered:
		case <-time.After(5 * time.Second):
			t.Fatalf("fewer than %d reads reached the agent", n)
		}
	}
}

// goCall runs a call on its own goroutine; read its result from the channel.
func (f *toolFixture) goCall(t *testing.T, tool string, args map[string]any) <-chan callResult {
	ch := make(chan callResult, 1)
	go func() {
		defer close(ch)
		ch <- f.call(t, tool, args)
	}()
	return ch
}

// twoHosts is h1's web and h2's api, each with a one-line tail and a one-sample window.
func twoHosts(f *toolFixture) {
	f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", running, "")}
	f.agent.lists["h2"] = []*messagingv1.ContainerSummary{summary(apiID, "api", running, "")}
	for _, h := range []string{"h1", "h2"} {
		f.agent.tails[h] = &messagingv1.TailLogsResponse{Entries: []*messagingv1.TailEntry{entry(1, streamOut, "INFO up")}}
		f.agent.windows[h] = &messagingv1.GetStatsWindowResponse{Samples: []*messagingv1.ContainerStats{{TimestampUnixNano: 1}}}
	}
}

var (
	webLogs = map[string]any{"container": "web", "host": "h1"}
	apiLogs = map[string]any{"container": "api", "host": "h2"}
)

// B1 — while h1's agent holds two MCP tails, a third waits, and h2's tail and h1's window read go
// ahead; once released, all three finish (AC6; invariant 9, D8).
func TestReadsPerHost(t *testing.T) {
	g := newGate()
	f := newToolServer(t, func(f *toolFixture) {
		twoHosts(f)
		f.agent.readHold["h1"] = func(_ context.Context, op string) error {
			if op == "logs.tail" {
				g.hold()
			}
			return nil
		}
	})
	t.Cleanup(g.open)
	var h1 []<-chan callResult
	for range 3 {
		h1 = append(h1, f.goCall(t, "get_container_logs", webLogs))
	}
	g.await(t, 2)
	var out logsOut
	f.call(t, "get_container_logs", apiLogs).ok(t, "h2 while h1 is held", &out)
	var stats statsOut
	f.call(t, "get_container_stats", webLogs).ok(t, "h1's window while its tails are held", &stats)
	g.open()
	for _, ch := range h1 {
		(<-ch).ok(t, "an h1 tail after release", &out)
	}
	if p := f.agent.peakOf("logs.tail", "h1"); p != 2 { // the card's bound, not the constant
		t.Errorf("peak concurrent MCP tails on h1: %d; want 2", p)
	}
}

type dashboardKey struct{}

// raise lifts peak to n if n is higher.
func raise(peak *atomic.Int32, n int32) {
	for p := peak.Load(); n > p; p = peak.Load() {
		if peak.CompareAndSwap(p, n) {
			return
		}
	}
}

// B2 — under six concurrent MCP tails on h1, the agent's pool of 4 still has a slot for the
// dashboard's read, because MCP holds at most 2 of it (AC6; D8).
func TestDashboardKeepsSlot(t *testing.T) {
	g := newGate()
	var cur, peak atomic.Int32
	f := newToolServer(t, func(f *toolFixture) {
		twoHosts(f)
		f.agent.pool["h1"] = make(chan struct{}, 4)
		f.agent.readHold["h1"] = func(ctx context.Context, _ string) error {
			if ctx.Value(dashboardKey{}) != nil {
				return nil
			}
			raise(&peak, cur.Add(1))
			defer cur.Add(-1)
			g.hold()
			return nil
		}
	})
	t.Cleanup(g.open)
	var calls []<-chan callResult
	for range 6 {
		calls = append(calls, f.goCall(t, "get_container_logs", webLogs))
	}
	g.await(t, 2)
	for deadline := time.Now().Add(5 * time.Second); f.agent.count("containers.list") < 6 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond) // until all six have resolved and are waiting for a slot
	}
	dashboard := context.WithValue(t.Context(), dashboardKey{}, true)
	if _, err := f.agent.TailLogs(dashboard, "h1", webID, 100, time.Time{}); err != nil {
		t.Errorf("the dashboard's tail under MCP load: %v; want a free agent slot", err)
	}
	g.open()
	var out logsOut
	for _, ch := range calls {
		(<-ch).ok(t, "an MCP tail", &out)
	}
	if p := peak.Load(); p != 2 {
		t.Errorf("peak concurrent MCP tails on h1: %d; want 2", p)
	}
}

// B3 — one LIMIT_EXCEEDED is retried once, after BusyRetryDelay, and the call succeeds (AC7; D10).
func TestBusyRetriedOnce(t *testing.T) {
	f := newToolServer(t, func(f *toolFixture) {
		twoHosts(f)
		f.agent.busy["h1"] = 1
	})
	var out logsOut
	f.call(t, "get_container_logs", webLogs).ok(t, "busy once", &out)
	if n := f.agent.count("logs.tail"); n != 2 {
		t.Errorf("%d TailLogs; want 2, the refused one and its retry", n)
	}
}

// B4 — refused twice is the busy tool error after exactly two reads, logged busy, never
// bad_gateway, for both pooled reads (AC7; D10).
func TestBusyTwice(t *testing.T) {
	f := newToolServer(t, twoHosts)
	for _, r := range []struct{ tool, op string }{{"get_container_logs", "logs.tail"}, {"get_container_stats", "stats.window"}} {
		f.agent.take()
		f.agent.mu.Lock()
		f.agent.busy["h1"] = 2
		f.agent.mu.Unlock()
		f.call(t, r.tool, webLogs).refused(t, r.tool, codeBusy)
		if n := f.agent.count(r.op); n != 2 {
			t.Errorf("%s: %d %s reads; want exactly 2", r.tool, n, r.op)
		}
		if recs := f.logs.toolCalls(t); recs[len(recs)-1]["outcome"] != codeBusy {
			t.Errorf("%s: log record %v; want outcome busy", r.tool, recs[len(recs)-1])
		}
	}
}

// B5 — a third tail on a host whose two MCP reads hang past the budget waits no longer than the
// budget, then is busy, and never reaches the agent (AC6, AC7; invariant 5, D9).
func TestSlotWaitBounded(t *testing.T) {
	const budget = 300 * time.Millisecond
	g := newGate()
	var reads atomic.Int32
	f := newToolServer(t, func(f *toolFixture) {
		twoHosts(f)
		f.cfg.CallBudget = budget
		f.agent.readHold["h1"] = func(context.Context, string) error { // ignores ctx; holds only the first two
			if reads.Add(1) <= 2 {
				g.hold()
			}
			return nil
		}
	})
	t.Cleanup(g.open)
	held := []<-chan callResult{f.goCall(t, "get_container_logs", webLogs), f.goCall(t, "get_container_logs", webLogs)}
	g.await(t, 2)
	start := time.Now()
	res := f.call(t, "get_container_logs", webLogs)
	elapsed := time.Since(start)
	res.refused(t, "a third tail past the budget", codeBusy)
	if n := f.agent.count("logs.tail"); n != 2 || elapsed < budget || elapsed > 5*time.Second {
		t.Errorf("%d TailLogs, busy after %v; want 2 and a wait of about %v", n, elapsed, budget)
	}
	g.open()
	for _, ch := range held {
		<-ch
	}
}

// B6 — hostReads: per host and per kind, a full kind refuses an ended wait with its context
// error, which slotFailure makes busy, and the map is empty once every slot is released (AC6; D8, D9).
func TestHostReads(t *testing.T) {
	r := newHostReads()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var releases []func()
	for _, a := range []struct {
		host string
		kind readKind
	}{{"h1", kindTail}, {"h1", kindTail}, {"h1", kindWindow}, {"h2", kindTail}} {
		release, err := r.acquire(ctx, a.host, a.kind)
		if err != nil {
			t.Fatalf("acquire %s %d: %v; want a free slot", a.host, a.kind, err)
		}
		releases = append(releases, release)
	}
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	if _, err := r.acquire(expired, "h1", kindTail); !errors.Is(err, context.DeadlineExceeded) || slotFailure(err) != errBusy {
		t.Errorf("a third h1 tail: %v; want DeadlineExceeded, mapped to busy", err)
	}
	if slotFailure(context.Canceled) != errCanceled {
		t.Errorf("a cancelled wait is not canceled")
	}
	for _, release := range releases {
		release()
	}
	r.mu.Lock()
	n := len(r.hosts)
	r.mu.Unlock()
	if n != 0 {
		t.Errorf("%d hosts in the slot map after every release; want 0", n)
	}
	release, err := r.acquire(ctx, "h1", kindTail)
	if err != nil {
		t.Fatalf("acquire after the map emptied: %v", err)
	}
	release()
}
