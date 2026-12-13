package sampler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
)

// Every case runs in a testing/synctest bubble against docker.Fake, so the real decoder and
// pacer run, the agent clock and every timer are fake, and a bubble that leaks a goroutine
// fails. A pipe write followed by synctest.Wait is the synchronisation: nothing sleeps (D20).
// Records are hand-written JSON because docker-sdk-only bars the moby types outside docker/.

const testHost = "host_01"

const running = messagingv1.ContainerState_CONTAINER_STATE_RUNNING

var dT0 = time.Date(2026, 10, 18, 10, 0, 0, 0, time.UTC) // the daemon's clock, not the agent's

func cid(n int) string { return fmt.Sprintf("%064x", n) }

func sec(i int) time.Time { return dT0.Add(time.Duration(i) * time.Second) }

func rec(read time.Time) string {
	return fmt.Sprintf(`{"read":%q}`+"\n", read.Format(time.RFC3339Nano))
}

// placeholder is the daemon's record for a container it cannot read: no read time (§7 F2).
const placeholder = `{"id":"x","name":"/x"}` + "\n"

func detail(id string, st messagingv1.ContainerState) *messagingv1.ContainerDetail {
	return &messagingv1.ContainerDetail{Container: &messagingv1.ContainerSummary{ContainerId: id, State: st}}
}

func key(id string) stream.LogicalKey {
	return stream.LogicalKey{HostID: testHost, ContainerID: id, StreamType: stream.StreamTypeStats}
}

// body is one scripted Docker stats body; closed records the reader side's Close, which waits
// on the harness's hold gate when one is set, so a test can keep an old reader open.
type body struct {
	*io.PipeReader
	w      *io.PipeWriter
	h      *harness
	id     string
	closed atomic.Bool
	once   sync.Once
}

func (b *body) Close() error {
	b.once.Do(func() {
		b.h.mu.Lock()
		gate := b.h.hold
		b.h.mu.Unlock()
		if gate != nil {
			<-gate
		}
		b.closed.Store(true)
		b.h.mu.Lock()
		b.h.open[b.id]--
		b.h.mu.Unlock()
	})
	return b.PipeReader.Close()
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

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type harness struct {
	t         *testing.T
	fake      *docker.Fake
	smp       *Sampler
	events    *io.PipeWriter
	interval  time.Duration
	logs      *syncBuffer
	fallbacks atomic.Int64

	mu     sync.Mutex
	bodies map[string][]*body
	open   map[string]int
	peaks  map[string]int // most bodies open at once per container: §54 #17's witness
	hold   chan struct{}  // non-nil: every body Close blocks until it is closed
}

// newHarness builds and starts a sampler over a Fake listing containers. Its Fallback is
// today's opener over the same Fake, so fallback streams are counted like sampler streams.
func newHarness(t *testing.T, maxContainers int, interval time.Duration, containers ...*messagingv1.ContainerDetail) *harness {
	t.Helper()
	return newObservedHarness(t, nil, maxContainers, interval, containers...)
}

// newObservedHarness is newHarness with an Observer (spec L2-M1-A01 D1); nil is no observer.
func newObservedHarness(t *testing.T, obs Observer, maxContainers int, interval time.Duration, containers ...*messagingv1.ContainerDetail) *harness {
	t.Helper()
	evR, evW := io.Pipe()
	h := &harness{
		t: t, events: evW, interval: interval, logs: &syncBuffer{},
		bodies: map[string][]*body{}, open: map[string]int{}, peaks: map[string]int{},
	}
	h.fake = &docker.Fake{
		Containers:     containers,
		EventSource:    func() io.ReadCloser { return evR },
		StatsSourceFor: h.openBody,
	}
	smp, err := New(Config{
		HostID: testHost, Engine: h.fake, MaxContainers: maxContainers, Interval: interval,
		Fallback: h.fallback, Logger: slog.New(slog.NewJSONHandler(h.logs, nil)), Observer: obs,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.smp = smp
	if err := smp.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = smp.Close(); _ = evW.Close() })
	synctest.Wait()
	return h
}

func (h *harness) openBody(id string) io.ReadCloser {
	pr, pw := io.Pipe()
	b := &body{PipeReader: pr, w: pw, h: h, id: id}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.bodies[id] = append(h.bodies[id], b)
	h.open[id]++
	h.peaks[id] = max(h.peaks[id], h.open[id])
	return b
}

func (h *harness) fallback(ctx context.Context, k stream.LogicalKey, opts stream.OpenOptions) (stream.StatsSource, error) {
	h.fallbacks.Add(1)
	st, err := h.fake.OpenStats(ctx, docker.StatsOptions{
		HostID: k.HostID, ContainerID: k.ContainerID, Interval: h.interval, NewGeneration: opts.NewGeneration,
	})
	if err != nil {
		return nil, err
	}
	return st, nil
}

func (h *harness) setHold(gate chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.hold = gate
}

func (h *harness) opens(id string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.bodies[id])
}

func (h *harness) peak(id string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.peaks[id]
}

// body returns the nth (1-based) Docker stats body opened for id.
func (h *harness) body(id string, n int) *body {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.bodies[id]) < n {
		h.t.Fatalf("container %s has %d stats bodies, want at least %d", id[:12], len(h.bodies[id]), n)
	}
	return h.bodies[id][n-1]
}

func (h *harness) feed(b *body, records ...string) {
	h.t.Helper()
	for _, r := range records {
		if _, err := io.WriteString(b.w, r); err != nil {
			h.t.Fatalf("writing a stats record: %v", err)
		}
		synctest.Wait()
	}
}

func (h *harness) event(action, id string) {
	h.t.Helper()
	h.eventAt(action, id, "", time.Now().UnixNano())
}

// eventAt writes one daemon event with the container's name and Docker's time ns.
func (h *harness) eventAt(action, id, name string, ns int64) {
	h.t.Helper()
	if _, err := fmt.Fprintf(h.events, `{"Type":"container","Action":%q,"Actor":{"ID":%q,"Attributes":{"name":%q}},"time":%d,"timeNano":%d}`+"\n",
		action, id, name, ns/int64(time.Second), ns); err != nil {
		h.t.Fatalf("writing the %s event: %v", action, err)
	}
	synctest.Wait()
}

func (h *harness) tap(id string, opts stream.OpenOptions) stream.StatsSource {
	h.t.Helper()
	src, err := h.smp.OpenStats(h.t.Context(), key(id), opts)
	if err != nil {
		h.t.Fatalf("OpenStats(%s): %v", id[:12], err)
	}
	return src
}

// elapse advances the bubble's clock by d and lets every goroutine woken by it settle.
func elapse(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// recv takes the sample waiting on src without blocking; open is false once Samples() closed.
func recv(src stream.StatsSource) (m *messagingv1.ContainerStats, open bool) {
	select {
	case m, open = <-src.Samples():
		return m, open
	default:
		return nil, true
	}
}

// T1 — the initial list samples exactly the RUNNING and PAUSED containers (AC2, D14).
func TestInitialListSamplesRunningAndPaused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rows := []struct {
			id      string
			state   messagingv1.ContainerState
			sampled bool
		}{
			{cid(1), running, true},
			{cid(2), messagingv1.ContainerState_CONTAINER_STATE_PAUSED, true},
			{cid(3), messagingv1.ContainerState_CONTAINER_STATE_EXITED, false},
			{cid(4), messagingv1.ContainerState_CONTAINER_STATE_RESTARTING, false},
			{cid(5), messagingv1.ContainerState_CONTAINER_STATE_CREATED, false},
		}
		var listed []*messagingv1.ContainerDetail
		for _, r := range rows {
			listed = append(listed, detail(r.id, r.state))
		}
		h := newHarness(t, 8, time.Second, listed...)
		for _, r := range rows {
			want := 0
			if r.sampled {
				want = 1
			}
			if got := h.opens(r.id); got != want {
				t.Errorf("%v container: %d stats streams opened, want %d", r.state, got, want)
			}
			if r.sampled {
				h.feed(h.body(r.id, 1), rec(sec(0)), rec(sec(1)))
				if n := len(h.smp.Window(r.id)); n != 2 {
					t.Errorf("%v container: window holds %d samples after two, want 2", r.state, n)
				}
			}
		}
	})
}

// T2 — a start event samples a new container; a repeated start opens no second stream (AC2, AC5).
func TestStartEventSamplesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, 8, time.Second)
		id := cid(1)
		h.event(actionStart, id)
		if got := h.opens(id); got != 1 {
			t.Fatalf("start opened %d stats streams, want 1", got)
		}
		h.feed(h.body(id, 1), rec(sec(0)))
		h.event(actionStart, id)
		if got := h.opens(id); got != 1 {
			t.Errorf("a repeated start opened %d stats streams in all, want 1", got)
		}
		if n := len(h.smp.Window(id)); n != 1 {
			t.Errorf("window holds %d samples, want 1", n)
		}
	})
}

// T3 — die closes the stream and keeps the window until 5 min after its last sample (AC2, D4).
func TestDieKeepsWindowUntilItAgesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		h := newHarness(t, 8, time.Second, detail(id, running))
		b := h.body(id, 1)
		h.feed(b, rec(sec(0)), rec(sec(1)))
		last := time.Now()
		before := h.smp.Window(id)
		h.event(actionDie, id)
		if !b.closed.Load() {
			t.Error("die left the container's Docker stats stream open")
		}
		if after := h.smp.Window(id); len(after) != 2 || after[0] != before[0] || after[1] != before[1] {
			t.Errorf("die changed the window: %d samples, want the same 2", len(after))
		}
		elapse(time.Until(last.Add(WindowMaxAge - time.Second)))
		if h.smp.Window(id) == nil {
			t.Error("the window was gone at 4m59s after its last sample")
		}
		elapse(time.Second)
		if w := h.smp.Window(id); w != nil {
			t.Errorf("the window still held %d samples at 5m after its last sample", len(w))
		}
		elapse(sweepInterval)
		if c := h.smp.Counters(); c.WindowAgeOuts != 1 || c.Stopped != 0 {
			t.Errorf("after a sweep: WindowAgeOuts %d, Stopped %d; want 1 and 0", c.WindowAgeOuts, c.Stopped)
		}
	})
}

// T4 — destroy keeps the window to age out, and the entry is never tapped again (AC2, D3).
func TestDestroyKeepsWindowAndFallsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		h := newHarness(t, 8, time.Second, detail(id, running))
		h.feed(h.body(id, 1), rec(sec(0)), rec(sec(1)))
		h.event(actionDie, id)
		h.event(actionDestroy, id)
		if n := len(h.smp.Window(id)); n != 2 {
			t.Errorf("destroy left %d samples, want the window's 2 kept until it ages out", n)
		}
		src := h.tap(id, stream.OpenOptions{})
		if n := h.fallbacks.Load(); n != 1 {
			t.Errorf("OpenStats on a destroyed container made %d Fallback calls, want 1 (never a tap)", n)
		}
		_ = src.Close()
		elapse(WindowMaxAge + sweepInterval)
		if c := h.smp.Counters(); h.smp.Window(id) != nil || c.WindowAgeOuts != 1 {
			t.Errorf("after 5 min: window %v, WindowAgeOuts %d; want nil and 1", h.smp.Window(id), c.WindowAgeOuts)
		}
	})
}

// T5 — a container that dies before any sample leaves nothing behind and no age-out (AC2).
func TestDieWithEmptyWindowDropsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, 8, time.Second)
		id := cid(1)
		h.event(actionStart, id)
		h.event(actionDie, id)
		if c := h.smp.Counters(); c.Sampled != 0 || c.Stopped != 0 || c.WindowAgeOuts != 0 {
			t.Errorf("Counters %+v, want no entry and no age-out", c)
		}
		if !h.body(id, 1).closed.Load() {
			t.Error("die left the stream open")
		}
	})
}

// T6 — the age bound: 400 samples a second apart leave the last 300, none counted as a drop (AC3).
func TestWindowBoundedByAge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		h := newHarness(t, 8, time.Second, detail(id, running))
		b := h.body(id, 1)
		for i := range 400 {
			if i > 0 {
				elapse(time.Second)
			}
			h.feed(b, rec(sec(i)))
		}
		w := h.smp.Window(id)
		if len(w) != 300 || w[0].GetTimestampUnixNano() != sec(100).UnixNano() {
			t.Fatalf("window holds %d samples, want 300 starting at the 101st", len(w))
		}
		if d := h.smp.Counters().SampleDrops; d != 0 {
			t.Errorf("SampleDrops = %d, want 0: ageing out is the window's definition, not a drop", d)
		}
	})
}

// T7 — the count bound: 1,000 samples 10 ms apart leave 600 and count 400 drops (AC3).
func TestWindowBoundedByCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		step := 10 * time.Millisecond
		h := newHarness(t, 8, step, detail(id, running))
		b := h.body(id, 1)
		for i := range 1000 {
			h.feed(b, rec(dT0.Add(time.Duration(i)*step)))
		}
		w := h.smp.Window(id)
		if len(w) != WindowMaxSamples || w[0].GetTimestampUnixNano() != dT0.Add(400*step).UnixNano() {
			t.Fatalf("window holds %d samples, want %d starting at the 401st", len(w), WindowMaxSamples)
		}
		if d := h.smp.Counters().SampleDrops; d != 400 {
			t.Errorf("SampleDrops = %d, want 400", d)
		}
	})
}

// T8 — a placeholder and a non-advancing sample reach neither the window nor a tap (AC3, AC4, D16).
func TestRejectedSamplesReachNeitherWindowNorTap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		h := newHarness(t, 8, time.Second, detail(id, running))
		tap := h.tap(id, stream.OpenOptions{})
		h.feed(h.body(id, 1), placeholder)
		if m, _ := recv(tap); m != nil || h.smp.Window(id) != nil {
			t.Errorf("the placeholder reached the tap (%v) or the window (%v)", m, h.smp.Window(id))
		}
		h.feed(h.body(id, 1), rec(sec(1)))
		if m, _ := recv(tap); m == nil {
			t.Fatal("the first real sample did not reach the tap")
		}
		// A new stream's first record is emitted whatever its time: here, not after the newest.
		h.event(actionDie, id)
		h.event(actionStart, id)
		h.feed(h.body(id, 2), rec(sec(1)))
		if m, _ := recv(tap); m != nil {
			t.Errorf("a non-advancing sample reached the tap: %v", m)
		}
		if n := len(h.smp.Window(id)); n != 1 {
			t.Errorf("window holds %d samples, want 1", n)
		}
		if r := h.smp.Counters().SampleRejects; r != 2 {
			t.Errorf("SampleRejects = %d, want 2", r)
		}
	})
}

// T9 — beyond the cap: counted, pending, not sampled, and its lease gets today's opener; a key
// for another host falls back too, and samples carry this host (AC3, AC5, invariant 8). The
// once-a-minute counters line reports the skip.
func TestBeyondCapFallsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c := cid(1), cid(2), cid(3)
		h := newHarness(t, 2, time.Second, detail(a, running), detail(b, running))
		h.feed(h.body(a, 1), rec(sec(0)))
		if w := h.smp.Window(a); len(w) != 1 || w[0].GetHostId() != testHost {
			t.Errorf("window %v, want one sample carrying %s", w, testHost)
		}
		h.event(actionStart, c)
		if cnt := h.smp.Counters(); cnt.CapSkips != 1 || cnt.Pending != 1 || h.opens(c) != 0 {
			t.Errorf("CapSkips %d, Pending %d, streams %d; want 1, 1, 0", cnt.CapSkips, cnt.Pending, h.opens(c))
		}
		src := h.tap(c, stream.OpenOptions{})
		if n := h.fallbacks.Load(); n != 1 || h.opens(c) != 1 {
			t.Errorf("Fallback calls %d, streams for it %d; want 1 and 1", n, h.opens(c))
		}
		foreign := key(a)
		foreign.HostID = "host_02"
		other, err := h.smp.OpenStats(t.Context(), foreign, stream.OpenOptions{})
		if err != nil {
			t.Fatalf("OpenStats(host_02): %v", err)
		}
		if n := h.fallbacks.Load(); n != 2 {
			t.Errorf("a key for another host was tapped (%d Fallback calls), want it to fall back", n)
		}
		_, _ = src.Close(), other.Close()
		elapse(countersLogInterval)
		if out := h.logs.String(); !strings.Contains(out, `"msg":"stats sampler"`) || !strings.Contains(out, `"cap_skips_total":1`) {
			t.Errorf("no counters line reporting the skip within a minute:\n%s", out)
		}
	})
}

// T10 — a full cap evicts the stopped window, never a tapped (pinned) one (AC3, D8, D17).
func TestFullCapEvictsOnlyUnpinnedStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c, d := cid(1), cid(2), cid(3), cid(4)
		h := newHarness(t, 2, time.Second, detail(a, running), detail(b, running))
		h.feed(h.body(b, 1), rec(sec(0)))
		h.event(actionDie, b)
		h.event(actionStart, c)
		if cnt := h.smp.Counters(); cnt.WindowEvictions != 1 || h.smp.Window(b) != nil || h.opens(c) != 1 {
			t.Fatalf("WindowEvictions %d, stopped window %v, new streams %d; want 1, nil, 1",
				cnt.WindowEvictions, h.smp.Window(b), h.opens(c))
		}
		h.feed(h.body(c, 1), rec(sec(0)))
		h.tap(c, stream.OpenOptions{})
		h.event(actionDie, c)
		h.event(actionStart, d)
		cnt := h.smp.Counters()
		if cnt.WindowEvictions != 1 || cnt.Pending != 1 || cnt.CapSkips != 1 || h.opens(d) != 0 || h.smp.Window(c) == nil {
			t.Errorf("with the stopped window tapped: %+v, streams for the new one %d; want it pending and the window kept",
				cnt, h.opens(d))
		}
	})
}

// T11 — backfill: a pending container is sampled once a slot frees — when a tap closes on a
// pinned stopped entry (evicted for it), and when the stopped entry's window had aged out while
// pinned (dropped as an age-out) (AC1, AC5, D17).
func TestBackfillWhenSlotFrees(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, c, d := cid(1), cid(3), cid(4)
		h := newHarness(t, 1, time.Second, detail(a, running))
		h.feed(h.body(a, 1), rec(sec(0)))
		tapA := h.tap(a, stream.OpenOptions{})
		h.event(actionDie, a)
		h.event(actionStart, c)
		if h.opens(c) != 0 {
			t.Fatal("the pending container was sampled while the cap was held by a pinned entry")
		}
		_ = tapA.Close()
		synctest.Wait()
		if cnt := h.smp.Counters(); h.opens(c) != 1 || cnt.WindowEvictions != 1 || cnt.Pending != 0 {
			t.Fatalf("after the tap closed: streams %d, %+v; want the pending one sampled by an eviction", h.opens(c), cnt)
		}

		h.feed(h.body(c, 1), rec(sec(0)))
		tapC := h.tap(c, stream.OpenOptions{})
		h.event(actionDie, c)
		h.event(actionStart, d)
		elapse(WindowMaxAge + sweepInterval)
		if h.opens(d) != 0 || h.smp.Window(c) != nil {
			t.Fatalf("a pinned entry was dropped while its tap lived (streams %d) or its samples did not age", h.opens(d))
		}
		_ = tapC.Close()
		synctest.Wait()
		if cnt := h.smp.Counters(); h.opens(d) != 1 || cnt.WindowAgeOuts != 1 || cnt.WindowEvictions != 1 {
			t.Errorf("after the aged-out tap closed: streams %d, %+v; want it sampled and one age-out", h.opens(d), cnt)
		}
	})
}

// T12 — §54 #17: a container with a live fallback is not sampled when a slot frees; once the
// fallback's inner Close has returned it is, and no instant has two open streams (AC5, D7).
func TestFallbackBlocksSamplingUntilClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, c := cid(1), cid(3)
		h := newHarness(t, 1, time.Second, detail(a, running))
		h.event(actionStart, c)
		src := h.tap(c, stream.OpenOptions{})
		h.event(actionDie, a) // no samples, so its slot frees at once
		if h.opens(c) != 1 || h.smp.Counters().Pending != 1 {
			t.Fatalf("streams %d, pending %d; want only the fallback's stream and the container pending",
				h.opens(c), h.smp.Counters().Pending)
		}
		_ = src.Close()
		synctest.Wait()
		if h.opens(c) != 2 {
			t.Errorf("streams %d after the fallback closed, want the sampler's second", h.opens(c))
		}
		if p := h.peak(c); p != 1 {
			t.Errorf("%d Docker stats streams were open at once for one container, want at most 1", p)
		}
	})
}

// T13 — a tap publishes the very samples the window appends, from the sampler's one stream,
// with the registry's generation; a slow reader is superseded (AC4, D8, D22).
func TestTapSharesWindowSamples(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		h := newHarness(t, 8, time.Second, detail(id, running))
		tap := h.tap(id, stream.OpenOptions{NewGeneration: func() string { return "gen-tap" }})
		if g := tap.Key().StreamGeneration; g != "gen-tap" {
			t.Errorf("tap generation %q, want the registry's gen-tap", g)
		}
		b := h.body(id, 1)
		h.feed(b, rec(sec(0)))
		if m, _ := recv(tap); m == nil || m != h.smp.Window(id)[0] {
			t.Errorf("tap sample %p is not the window's %p", m, h.smp.Window(id)[0])
		}
		h.feed(b, rec(sec(1)), rec(sec(2)))
		if m, _ := recv(tap); m == nil || m != h.smp.Window(id)[2] {
			t.Errorf("a slow reader got %v, want the newest sample", m)
		}
		if cnt := h.smp.Counters(); cnt.TapSupersedes != 1 || h.opens(id) != 1 || h.fallbacks.Load() != 0 {
			t.Errorf("TapSupersedes %d, streams %d, Fallback calls %d; want 1, 1, 0",
				cnt.TapSupersedes, h.opens(id), h.fallbacks.Load())
		}
	})
}

// T14 — a tap lives as today's stream: open and silent across die, resumed by start (whose new
// stream waits for the old reader), ended by destroy (AC4, AC5, D8).
func TestTapLifetimeFollowsContainer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		h := newHarness(t, 8, time.Second, detail(id, running))
		tap := h.tap(id, stream.OpenOptions{})
		h.feed(h.body(id, 1), rec(sec(0)))
		if m, _ := recv(tap); m == nil {
			t.Fatal("no sample reached the tap")
		}
		gate := make(chan struct{}) // holds the old reader open across the restart
		h.setHold(gate)
		h.event(actionDie, id)
		if m, open := recv(tap); !open || m != nil {
			t.Fatalf("at die the tap ended (%v) or emitted (%v); it should stay open and silent", !open, m)
		}
		h.event(actionStart, id)
		if n := h.opens(id); n != 1 {
			t.Errorf("the restart opened a stream (%d in all) while the old reader was still open", n)
		}
		h.setHold(nil)
		close(gate)
		synctest.Wait()
		h.feed(h.body(id, 2), rec(sec(1)))
		w := h.smp.Window(id)
		if m, _ := recv(tap); len(w) != 2 || m != w[1] {
			t.Errorf("after start: window %d samples, tap got %v; want 2 and the newest", len(w), m)
		}
		if p := h.peak(id); p != 1 {
			t.Errorf("the restart's stream opened before the old reader returned (%d open at once)", p)
		}
		h.event(actionDestroy, id)
		if _, open := recv(tap); open {
			t.Error("destroy left the tap's Samples() open")
		}
	})
}

// T15 — through a real registry: samples reach the unchanged stats sink while leased; after the
// lease and the idle grace publishing stops and sampling goes on (AC4, invariant 6).
func TestLeaseExpiryStopsPublishingNotSampling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		h := newHarness(t, 8, time.Second, detail(id, running))
		var published atomic.Int64
		noLogs := errors.New("no log path in this case")
		reg, err := stream.NewRegistry(t.Context(), stream.RegistryConfig{
			HostID: testHost,
			Open: func(context.Context, stream.LogicalKey, stream.OpenOptions) (stream.Source, error) {
				return nil, noLogs
			},
			NewSink: func(stream.LogicalKey, string) (stream.SinkFunc, error) { return nil, noLogs },
			Limits:  stream.BatchLimits{MaxDelay: time.Second, MaxEntries: 2, MaxBytes: 1 << 20},
			Metrics: metrics.NewAgent(), OpenStats: h.smp.OpenStats,
			NewStatsSink: func(stream.LogicalKey) (stream.StatsSinkFunc, error) {
				return func(context.Context, *messagingv1.ContainerStats) error { published.Add(1); return nil }, nil
			},
		})
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}
		t.Cleanup(func() { _ = reg.Close() }) // runs before the sampler's Close, as in main
		if _, err := reg.Start(t.Context(), key(id), "requester-a", 0, stream.OpenOptions{}); err != nil {
			t.Fatalf("Start: %v", err)
		}
		b := h.body(id, 1)
		h.feed(b, rec(sec(0)), rec(sec(1)))
		if n := published.Load(); n != 2 {
			t.Fatalf("%d samples published while leased, want 2", n)
		}
		elapse(stream.DefaultLeaseDuration + stream.DefaultIdleGrace + 5*time.Second)
		frozen := published.Load()
		h.feed(b, rec(sec(100)), rec(sec(101)))
		if n := published.Load(); n != frozen {
			t.Errorf("%d samples published after the lease and grace ended, want none", n-frozen)
		}
		if n := len(h.smp.Window(id)); n != 4 || b.closed.Load() || h.smp.Counters().Taps != 0 {
			t.Errorf("window %d samples, stream closed %v, taps %d; want 4, false, 0",
				n, b.closed.Load(), h.smp.Counters().Taps)
		}
	})
}

// T16 — a stream that ends while the container runs reopens after 1 s, counted (AC6, D15).
func TestStreamEndWhileRunningRestarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		h := newHarness(t, 8, time.Second, detail(id, running))
		b := h.body(id, 1)
		h.feed(b, rec(sec(0)))
		_ = b.w.Close()
		synctest.Wait()
		elapse(restartMin - time.Millisecond)
		if n := h.opens(id); n != 1 {
			t.Fatalf("%d streams before the 1 s backoff elapsed, want 1", n)
		}
		elapse(time.Millisecond)
		if n, r := h.opens(id), h.smp.Counters().StreamRestarts; n != 2 || r != 1 {
			t.Fatalf("after 1 s: %d streams, StreamRestarts %d; want 2 and 1", n, r)
		}
		h.feed(h.body(id, 2), rec(sec(1)))
		if n := len(h.smp.Window(id)); n != 2 {
			t.Errorf("the window holds %d samples across the restart, want 2", n)
		}
	})
}

// T17 — a stream that ends with the container gone is a destroy: no reopen (AC6, D15).
func TestStreamEndWithContainerGoneIsDestroy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, 8, time.Second)
		id := cid(9) // absent from Fake.Containers, so GetContainer says not found
		h.event(actionStart, id)
		b := h.body(id, 1)
		h.feed(b, rec(sec(0)))
		_ = b.w.Close()
		synctest.Wait()
		elapse(restartMax)
		c := h.smp.Counters()
		if h.opens(id) != 1 || c.StreamRestarts != 0 || c.Sampled != 0 || c.Stopped != 1 || len(h.smp.Window(id)) != 1 {
			t.Errorf("streams %d, %+v, window %d; want no reopen and the window kept as destroyed",
				h.opens(id), c, len(h.smp.Window(id)))
		}
	})
}

// T24 — Close ends every tap and joins every goroutine; a second Close returns at once, and
// the bubble's own exit check proves nothing leaked (AC3, AC5, §6.5).
func TestCloseEndsTapsAndJoins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := cid(1), cid(2)
		h := newHarness(t, 8, time.Second, detail(a, running), detail(b, running))
		tap := h.tap(a, stream.OpenOptions{})
		_ = h.smp.Close()
		if _, open := recv(tap); open {
			t.Error("the tap's Samples() is open after Close")
		}
		if !h.body(a, 1).closed.Load() || !h.body(b, 1).closed.Load() {
			t.Error("a sampler stream outlived Close")
		}
		_ = h.smp.Close()
	})
}

// recorder is an Observer that records every call per container (spec L2-M1-A01 D1, D2).
type recorder struct {
	mu      sync.Mutex
	samples map[string][]*messagingv1.ContainerStats
	trace   map[string][]string // "sampled", or `destroyed "<name>" <at>`
}

func (r *recorder) note(id, what string, m *messagingv1.ContainerStats) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.trace == nil {
		r.samples, r.trace = map[string][]*messagingv1.ContainerStats{}, map[string][]string{}
	}
	if m != nil {
		r.samples[id] = append(r.samples[id], m)
	}
	r.trace[id] = append(r.trace[id], what)
}

func (r *recorder) Sampled(id string, m *messagingv1.ContainerStats) { r.note(id, "sampled", m) }

func (r *recorder) Destroyed(id, name string, at int64) {
	r.note(id, fmt.Sprintf("destroyed %q %d", name, at), nil)
}

func (r *recorder) of(id string) ([]*messagingv1.ContainerStats, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*messagingv1.ContainerStats(nil), r.samples[id]...), append([]string(nil), r.trace[id]...)
}

// L2-M1-A01 T3 — the Observer sees every admitted sample once, as the window's own pointer, in
// order, including those the 600 bound or age later take from the window; a refused sample and
// an over-cap container are never observed (AC3, D1).
func TestObserverSeesEveryAdmittedSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c := cid(1), cid(2), cid(3)
		obs := &recorder{}
		step := 10 * time.Millisecond
		h := newObservedHarness(t, obs, 2, step, detail(a, running), detail(b, running))
		var admitted []*messagingv1.ContainerStats
		h.feed(h.body(a, 1), placeholder)
		last := WindowMaxSamples + 49
		for i := 0; i <= last; i++ {
			h.feed(h.body(a, 1), rec(dT0.Add(time.Duration(i)*step)))
			w := h.smp.Window(a)
			admitted = append(admitted, w[len(w)-1])
		}
		h.event(actionDie, a) // a new stream's first record is emitted whatever its time
		h.event(actionStart, a)
		h.feed(h.body(a, 2), rec(dT0.Add(time.Duration(last)*step)))
		h.event(actionStart, c) // over the cap of 2
		h.feed(h.body(b, 1), rec(sec(0)), rec(sec(1)))
		elapse(WindowMaxAge)

		got, _ := obs.of(a)
		if len(got) != len(admitted) {
			t.Fatalf("observed %d samples of a, want the %d admitted", len(got), len(admitted))
		}
		for i := range got {
			if got[i] != admitted[i] {
				t.Fatalf("observed sample %d is not the window's own pointer", i)
			}
		}
		if cnt := h.smp.Counters(); cnt.SampleRejects != 2 || cnt.SampleDrops != 50 {
			t.Errorf("SampleRejects %d, SampleDrops %d; want 2 refused and 50 dropped", cnt.SampleRejects, cnt.SampleDrops)
		}
		if bs, _ := obs.of(b); len(bs) != 2 || h.smp.Window(b) != nil {
			t.Errorf("b: %d observed, window %v; want both observed and the window aged out", len(bs), h.smp.Window(b))
		}
		if _, tr := obs.of(c); len(tr) != 0 || h.opens(c) != 0 {
			t.Errorf("the over-cap container: %d observer calls, %d streams; want none", len(tr), h.opens(c))
		}
	})
}

// L2-M1-A01 T4 — destroys reach the Observer with D2's name and time, after the last sample: an
// event's Docker time and name, sampled or not; a gone stream's agent clock and no name. A die
// is never reported (AC3, D2).
func TestObserverSeesDestroys(t *testing.T) {
	a, never, gone := cid(1), cid(7), cid(9)
	x := sec(5).UnixNano()
	rows := []struct {
		name string
		run  func(h *harness) (id string, want []string)
	}{
		{"destroy_event_for_a_sampled_container", func(h *harness) (string, []string) {
			h.feed(h.body(a, 1), rec(sec(0)), rec(sec(1)))
			h.eventAt(actionDestroy, a, "web", x)
			if !h.body(a, 1).closed.Load() {
				h.t.Error("the destroy left the container's stream open")
			}
			return a, []string{"sampled", "sampled", fmt.Sprintf(`destroyed "web" %d`, x)}
		}},
		{"destroy_event_for_a_never_sampled_container", func(h *harness) (string, []string) {
			h.eventAt(actionDestroy, never, "db", x)
			return never, []string{fmt.Sprintf(`destroyed "db" %d`, x)}
		}},
		{"stream_end_with_the_container_gone", func(h *harness) (string, []string) {
			h.event(actionStart, gone)
			b := h.body(gone, 1)
			h.feed(b, rec(sec(0)))
			_ = b.w.Close()
			synctest.Wait()
			return gone, []string{"sampled", fmt.Sprintf(`destroyed "" %d`, time.Now().UnixNano())}
		}},
		{"die_is_not_reported", func(h *harness) (string, []string) {
			h.feed(h.body(a, 1), rec(sec(0)))
			h.eventAt(actionDie, a, "web", x)
			return a, []string{"sampled"}
		}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obs := &recorder{}
				h := newObservedHarness(t, obs, 8, time.Second, detail(a, running))
				id, want := r.run(h)
				if _, got := obs.of(id); strings.Join(got, "; ") != strings.Join(want, "; ") {
					t.Errorf("observer calls\ngot  %q\nwant %q", got, want)
				}
			})
		})
	}
}
