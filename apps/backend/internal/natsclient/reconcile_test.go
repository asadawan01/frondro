package natsclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The reconcile has no store and no publisher (spec MVP-M3-B13 D8), so what these cases hold is
// the behaviour the Done-when clauses name: every registered host that is not offline is asked
// once per sweep, in its own slot and under its own deadline, the first sweep runs in the
// background, an unreachable agent does not abort the sweep or fail Start, and Stop joins every
// goroutine so nothing sweeps afterwards. The timing cases run in testing/synctest bubbles at
// production durations against fakes (spec L1-M2-B08 D13); C14 keeps the real server.

const otherHost = "host_02"

// fakeLister is a host registry whose membership a case can change between sweeps.
type fakeLister struct {
	mu  sync.Mutex
	ids []string
	err error
}

func (f *fakeLister) ListHostIDs(context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ids, f.err
}

func (f *fakeLister) set(ids ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ids = ids
}

// fakeStatus is the host status tracker: no host is offline until a case marks it.
type fakeStatus struct {
	mu      sync.Mutex
	offline map[string]bool
}

func (f *fakeStatus) Offline(hostID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.offline[hostID]
}

func (f *fakeStatus) mark(hostID string, offline bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline == nil {
		f.offline = map[string]bool{}
	}
	f.offline[hostID] = offline
}

// hostMode is one agent's ListContainers: the zero value answers at once; hang blocks until the
// call's context ends; delay answers after d on the bubble's clock.
type hostMode struct {
	hang  bool
	delay time.Duration
}

type listCall struct {
	host    string
	at, end time.Time
	ctxErr  error
}

// fakeAgents records each ListContainers call's start, end and context error and counts the
// calls in flight; failures come back the way Requests returns them (spec §7).
type fakeAgents struct {
	mu                    sync.Mutex
	modes                 map[string]hostMode
	calls                 []listCall
	inflight, maxInflight int
}

func (f *fakeAgents) ListContainers(ctx context.Context, hostID string) ([]*messagingv1.ContainerSummary, error) {
	f.mu.Lock()
	i := len(f.calls)
	f.calls = append(f.calls, listCall{host: hostID, at: time.Now()})
	md := f.modes[hostID]
	f.inflight++
	f.maxInflight = max(f.maxInflight, f.inflight)
	f.mu.Unlock()
	var err error
	if md.hang || md.delay > 0 {
		var timer <-chan time.Time
		if md.delay > 0 {
			timer = time.After(md.delay)
		}
		select {
		case <-timer:
		case <-ctx.Done():
			err = fmt.Errorf("fake agent: %w: %w", ErrHostUnavailable, ctx.Err())
			if errors.Is(ctx.Err(), context.Canceled) {
				err = fmt.Errorf("fake agent: %w", ctx.Err())
			}
		}
	}
	f.mu.Lock()
	f.inflight--
	f.calls[i].end, f.calls[i].ctxErr = time.Now(), ctx.Err()
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return []*messagingv1.ContainerSummary{{ContainerId: cid1}}, nil
}

func (f *fakeAgents) snapshot() []listCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]listCall(nil), f.calls...)
}

// order is the called hosts, by their number, in call order.
func (f *fakeAgents) order() string {
	var out []string
	for _, c := range f.snapshot() {
		out = append(out, strings.TrimPrefix(c.host, "host_"))
	}
	return strings.Join(out, ",")
}

func (f *fakeAgents) inFlight() (now, peak int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inflight, f.maxInflight
}

type sweepFixture struct {
	rec    *Reconciler
	list   *fakeLister
	status *fakeStatus
	agents *fakeAgents
	logs   *syncBuffer
}

// startSweeping builds and starts a reconciler inside the caller's synctest bubble — interval 1m,
// the real ticker, n slots, hostTimeout per host — and stops it when the case ends.
func startSweeping(t *testing.T, n int, hostTimeout time.Duration, modes map[string]hostMode, hosts ...string) *sweepFixture {
	t.Helper()
	fx := &sweepFixture{list: &fakeLister{ids: hosts}, status: &fakeStatus{}, agents: &fakeAgents{modes: modes}, logs: &syncBuffer{}}
	rec, err := NewReconciler(ReconcileConfig{Requests: fx.agents, Hosts: fx.list, Status: fx.status, Interval: time.Minute,
		Concurrency: n, HostTimeout: hostTimeout, Logger: logging.New(fx.logs, slog.LevelDebug)})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	if err := rec.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		if err := rec.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	fx.rec = rec
	return fx
}

// countLog counts the log lines that carry msg and every fragment.
func countLog(logs *syncBuffer, msg string, fragments ...string) int {
	n := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		ok := strings.Contains(line, `"msg":"`+msg+`"`)
		for _, f := range fragments {
			ok = ok && strings.Contains(line, f)
		}
		if ok {
			n++
		}
	}
	return n
}

// respondForHost is respond() for an arbitrary host id: the harness's own helper is fixed to
// testHost, and a sweep visits more than one.
func respondForHost(t *testing.T, s *authServer, hostID string, containers int) *atomic.Int32 {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(s.creds(responderUser)))
	if err != nil {
		t.Fatalf("responder connect: %v", err)
	}
	t.Cleanup(nc.Close)
	subject, err := subjects.AgentRPCContainersList(hostID)
	if err != nil {
		t.Fatalf("subject: %v", err)
	}
	resp := &messagingv1.ListContainersResponse{}
	for i := 0; i < containers; i++ {
		resp.Containers = append(resp.Containers, &messagingv1.ContainerSummary{ContainerId: cid1})
	}
	n := &atomic.Int32{}
	if _, err := nc.Subscribe(subject, func(m *nats.Msg) {
		n.Add(1)
		_ = m.Respond(encode(resp))
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.FlushTimeout(2 * time.Second); err != nil {
		t.Fatalf("responder flush: %v", err)
	}
	return n
}

func newReconciler(t *testing.T, r *Requests, lister HostLister, tick <-chan time.Time, logs *syncBuffer) *Reconciler {
	t.Helper()
	rec, err := NewReconciler(ReconcileConfig{
		Requests: r, Hosts: lister, Status: &fakeStatus{}, Interval: DefaultSweepTimeout + time.Minute,
		Logger: logging.New(logs, slog.LevelDebug), Tick: tick,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	return rec
}

// R1 (rewrites C13) — the startup sweep runs in the background (spec L1-M2-B08 AC1, AC5, AC6;
// D9): Start returns at t0 although host_02 hangs for its 5s deadline, each sweep finishes on the
// owned goroutine, and Stop mid-sweep returns at once, cancels the hung call and logs nothing for it.
func TestReconcilerSweepsInTheBackground(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t0 := time.Now()
		fx := startSweeping(t, DefaultFanoutConcurrency, 5*time.Second, map[string]hostMode{otherHost: {hang: true}}, testHost, otherHost)
		started := time.Since(t0)
		synctest.Wait()
		finished := func() int { return countLog(fx.logs, "inventory sweep finished") }
		if now, _ := fx.agents.inFlight(); started != 0 || now != 1 || finished() != 0 ||
			!logLine(fx.logs, "INFO", "inventory reconciled", attr("host_id", testHost)) {
			t.Fatalf("Start returned after %v; then %d in flight, %d finished lines; want 0s, host_02 in flight, host_01 reconciled, unfinished\n%s",
				started, now, finished(), fx.logs)
		}
		time.Sleep(6 * time.Second)
		if finished() != 1 {
			t.Errorf("%d finished lines at 6s, want the startup sweep finished once host_02's 5s deadline passed", finished())
		}
		time.Sleep(64 * time.Second)
		if finished() != 2 {
			t.Errorf("%d finished lines at 70s, want 2: the tick at 60s swept again", finished())
		}
		time.Sleep(51 * time.Second) // 121s: sweep 3 has host_02 in flight
		if err := fx.rec.Stop(context.Background()); err != nil || time.Since(t0) != 121*time.Second {
			t.Errorf("Stop = %v at %v, want nil at 121s: it must not wait out host_02's deadline", err, time.Since(t0))
		}
		var hung []listCall
		for _, c := range fx.agents.snapshot() {
			if c.host == otherHost {
				hung = append(hung, c)
			}
		}
		if len(hung) != 3 || !errors.Is(hung[2].ctxErr, context.Canceled) || finished() != 2 ||
			countLog(fx.logs, "inventory reconcile failed for host") != 2 {
			t.Errorf("host_02 calls %+v, %d finished lines; want 3 calls, the last cancelled, and no line for it\n%s", hung, finished(), fx.logs)
		}
		if err := fx.rec.Stop(context.Background()); err != nil {
			t.Errorf("second Stop: %v, want a no-op returning nil", err)
		}
	})
}

// R2 — the Done-when clause's reconcile leg, two hosts with host_02 hung but not offline (spec
// L1-M2-B08 AC1, AC4; invariant 9): host_01 is asked at exactly 0, 60 and 120s and reconciled in
// every sweep, and every sweep completes.
func TestReconcileHungHostDoesNotStallHealthyHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t0 := time.Now()
		fx := startSweeping(t, 2, 5*time.Second, map[string]hostMode{otherHost: {hang: true}}, testHost, otherHost)
		time.Sleep(130 * time.Second)
		var at []time.Duration
		for _, c := range fx.agents.snapshot() {
			if c.host == testHost {
				at = append(at, c.at.Sub(t0))
			}
		}
		if want := []time.Duration{0, time.Minute, 2 * time.Minute}; !slices.Equal(at, want) {
			t.Errorf("host_01 asked at %v, want %v", at, want)
		}
		if ok, bad, done := countLog(fx.logs, "inventory reconciled", attr("host_id", testHost)),
			countLog(fx.logs, "inventory reconcile failed for host", attr("host_id", otherHost)),
			countLog(fx.logs, "inventory sweep finished", `"reconciled":1,"failed":1`); ok != 3 || bad != 3 || done != 3 {
			t.Errorf("%d host_01 reconciled, %d host_02 failed, %d finished lines; want 3 of each\n%s", ok, bad, done, fx.logs)
		}
	})
}

// R3 — offline hosts are skipped and logged, the order rotates, and a host the lister drops gets
// no worker in the next sweep (spec L1-M2-B08 AC4, AC6; D6, D11).
func TestReconcileSkipsOfflineRotatesAndForgetsRemovedHosts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := startSweeping(t, 1, 5*time.Second, nil, "host_01", "host_02", "host_03")
		time.Sleep(30 * time.Second)
		fx.status.mark("host_02", true)
		time.Sleep(time.Minute) // sweep 2 at 60s
		fx.list.set("host_01", "host_02")
		fx.status.mark("host_02", false)
		time.Sleep(time.Minute) // sweep 3 at 120s
		if got, want := fx.agents.order(), "01,02,03,03,01,01,02"; got != want {
			t.Errorf("call order %s, want %s: rotation by one per sweep, host_02 skipped while offline, host_03 gone", got, want)
		}
		if countLog(fx.logs, "inventory reconcile skipped host", attr("host_id", "host_02"), attr("reason", "offline")) != 1 ||
			countLog(fx.logs, "inventory sweep finished", `"skipped_offline":1`) != 1 {
			t.Errorf("want one skipped-host line for host_02 and one sweep with skipped_offline 1\n%s", fx.logs)
		}
	})
}

// R4 — at most N hosts in flight, and a host still waiting for a slot when the 30s dispatch budget
// ends is truncated, logged and never asked (spec L1-M2-B08 AC4; invariant 5, D7).
func TestReconcileFanOutBoundedAndTruncates(t *testing.T) {
	slow := func(d time.Duration, hosts ...string) map[string]hostMode {
		m := map[string]hostMode{}
		for _, h := range hosts {
			m[h] = hostMode{delay: d}
		}
		return m
	}
	t.Run("bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			t0 := time.Now()
			hosts := []string{"host_01", "host_02", "host_03", "host_04"}
			fx := startSweeping(t, 2, 5*time.Second, slow(3*time.Second, hosts...), hosts...)
			synctest.Wait()
			if now, _ := fx.agents.inFlight(); now != 2 || len(fx.agents.snapshot()) != 2 {
				t.Errorf("at 0s %d in flight of %d calls, want 2 of 2", now, len(fx.agents.snapshot()))
			}
			time.Sleep(7 * time.Second)
			var at []time.Duration
			for _, c := range fx.agents.snapshot() {
				at = append(at, c.at.Sub(t0))
			}
			if _, peak := fx.agents.inFlight(); peak != 2 || !slices.Equal(at, []time.Duration{0, 0, 3 * time.Second, 3 * time.Second}) ||
				countLog(fx.logs, "inventory sweep finished", `"reconciled":4`) != 1 {
				t.Errorf("calls at %v, peak %d; want [0s 0s 3s 3s], 2 and one finished sweep of 4\n%s", at, peak, fx.logs)
			}
		})
	})
	t.Run("truncated", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			hosts := []string{"host_01", "host_02", "host_03"}
			fx := startSweeping(t, 1, 25*time.Second, slow(20*time.Second, hosts...), hosts...)
			time.Sleep(31 * time.Second)
			if !logLine(fx.logs, "WARN", "inventory reconcile truncated", `"hosts":3,"skipped":1`) ||
				countLog(fx.logs, "inventory sweep finished") != 0 || fx.agents.order() != "01,02" {
				t.Errorf("at 31s calls %s; want 01,02, a truncated line skipping 1, and host_02 still in flight\n%s", fx.agents.order(), fx.logs)
			}
			time.Sleep(10 * time.Second)
			if !logLine(fx.logs, "INFO", "inventory sweep finished", `"reconciled":2,"failed":0,"skipped_offline":0,"truncated":1`) ||
				fx.agents.order() != "01,02" {
				t.Errorf("at 41s calls %s; want host_03 never asked and the sweep finished at 40s\n%s", fx.agents.order(), fx.logs)
			}
		})
	})
}

// C14 — an agent may simply be down (ARCHITECTURE.md §30): a host whose ListContainers fails is
// logged at warn, the sweep continues to the next host, Start still succeeds and the ticker keeps
// running (spec AC5, D8). It runs against the real server, so the background sweep is awaited.
func TestReconcilerSurvivesAPerHostFailure(t *testing.T) {
	s := startServer(t, nil, -1)
	r, _, _ := newTestRequests(t, s, 2*time.Second, nil)
	calls := respondForHost(t, s, testHost, 1) // otherHost has no responder at all
	tick := make(chan time.Time, 4)
	logs := &syncBuffer{}
	rec := newReconciler(t, r, &fakeLister{ids: []string{otherHost, testHost}}, tick, logs)

	if err := rec.Start(context.Background()); err != nil {
		t.Fatalf("Start returned %v, want nil: a sweep failure is an observation, not a misconfiguration", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rec.Stop(ctx)
	})
	eventually(t, 5*time.Second, "the startup sweep", func() bool { return logLine(logs, "INFO", "inventory sweep finished") })
	if got := calls.Load(); got != 1 {
		t.Errorf("%d calls to the reachable host, want 1: the unreachable host must not abort the sweep", got)
	}
	if !logLine(logs, "WARN", "inventory reconcile failed for host", attr("host_id", otherHost)) {
		t.Errorf("no warn line for the unreachable host:\n%s", logs.String())
	}

	tick <- time.Now()
	eventually(t, 5*time.Second, "the ticker still running after a failed host", func() bool { return calls.Load() == 2 })

	t.Run("the_constructor_rejects_an_out_of_range_interval", func(t *testing.T) {
		for _, d := range []time.Duration{0, 30 * time.Second, 61 * time.Minute} {
			if _, err := NewReconciler(ReconcileConfig{Requests: r, Hosts: &fakeLister{}, Status: &fakeStatus{}, Interval: d}); !errors.Is(err, ErrInvalidSweepInterval) {
				t.Errorf("NewReconciler(%v) = %v, want ErrInvalidSweepInterval", d, err)
			}
		}
		if _, err := NewReconciler(ReconcileConfig{Interval: 5 * time.Minute}); !errors.Is(err, ErrNilReconcileDeps) {
			t.Errorf("NewReconciler with no collaborators = %v, want ErrNilReconcileDeps", err)
		}
		// A required status source: a wiring omission must not silently disable the offline skip (D8).
		if _, err := NewReconciler(ReconcileConfig{Requests: r, Hosts: &fakeLister{}, Interval: 5 * time.Minute}); !errors.Is(err, ErrNilReconcileDeps) {
			t.Errorf("NewReconciler with no Status = %v, want ErrNilReconcileDeps", err)
		}
	})
}
