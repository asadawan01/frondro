package main

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/subjects"
)

// settles records, in order, each state publish of host and each Ack or Term the writer sends,
// as the admin connection sees them (InProgress is ignored). Both subscriptions feed one channel, which keeps
// the order of the connection; two callbacks would run in two goroutines, in either order.
type settles struct {
	mu     sync.Mutex
	events []string
	at     map[string]time.Time
}

func watch(t *testing.T, h *harness, host string) *settles {
	t.Helper()
	s := &settles{at: map[string]time.Time{}}
	add := func(e string) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.events = append(s.events, e)
		if _, ok := s.at[e]; !ok {
			s.at[e] = time.Now()
		}
	}
	kv, _ := subjects.MetricsStateSubject(host)
	msgs := make(chan *nats.Msg, 4096)
	for _, subj := range []string{kv, "$JS.ACK." + StreamMetrics + "." + ConsumerWriter + ".>"} {
		if _, err := h.admin.ChanSubscribe(subj, msgs); err != nil {
			t.Fatal(err)
		}
	}
	go func() {
		for {
			select {
			case <-t.Context().Done():
				return
			case m := <-msgs:
				switch data := string(m.Data); {
				case m.Subject == kv:
					add("publish")
				case data == "+ACK" || data == "":
					add("ack")
				case data == "+TERM":
					add("term")
				}
			}
		}
	}()
	if err := h.admin.Flush(); err != nil {
		t.Fatal(err)
	}
	return s
}

func (s *settles) first(e string) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	at, ok := s.at[e]
	return at, ok
}

func (s *settles) order() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

func sleepUntil(t time.Time) { time.Sleep(time.Until(t)) }

// U6 (AC1 R1, AC2; D2, D3) — a batch is not acked before its 2xx + W; not while every probe that
// started after t2 + W is blocked or failing; never through a flush; and only after the state
// document's publish.
func TestAckWaitsForDurability(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	tn := testTuning()
	tn.DurableWait = time.Second
	r := h.start(tn, store, nil)
	r.awaitProbe(t)
	seen := watch(t, h, "host_a")
	release := make(chan struct{})
	hold := func(fail bool) func(ctx context.Context, started time.Time) error {
		return func(ctx context.Context, started time.Time) error {
			im := store.importsOf("host_a")
			if len(im) == 0 || started.Before(im[len(im)-1].at.Add(tn.DurableWait)) {
				return nil
			}
			if fail {
				return fmt.Errorf("%w: probe refused", metricstore.ErrUnavailable)
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	store.set(func(f *fakeStore) { f.usageHook = hold(false) })
	t0 := time.Now().Add(-time.Minute)
	h.send(batchOf("host_a", partOf(1, t0, 2)))
	await(t, 5*time.Second, "the import", func() bool { return len(store.importsOf("host_a")) == 1 })
	t2 := store.importsOf("host_a")[0].at
	sleepUntil(t2.Add(tn.DurableWait / 2))
	if r.written("host_a") != 0 {
		t.Fatal("acked before 2xx + W")
	}
	sleepUntil(t2.Add(tn.DurableWait + time.Second))
	if r.written("host_a") != 0 || h.consumerInfo().NumAckPending != 1 {
		t.Fatal("acked while every probe after 2xx + W was blocked")
	}
	close(release)
	await(t, 3*time.Second, "the ack once a probe after 2xx + W returns", func() bool { return r.written("host_a") == 1 })
	await(t, 3*time.Second, "the ack on the wire", func() bool { _, ok := seen.first("ack"); return ok })
	if order := seen.order(); len(order) < 2 || order[0] != "publish" || order[len(order)-1] != "ack" {
		t.Errorf("publish and ack order %v; want the document's publish before the ack", order)
	}

	store.set(func(f *fakeStore) { f.usageHook = hold(true) })
	h.send(batchOf("host_a", partOf(1, t0.Add(2*time.Second), 2)))
	await(t, 5*time.Second, "the second import", func() bool { return len(store.importsOf("host_a")) == 2 })
	sleepUntil(store.importsOf("host_a")[1].at.Add(tn.DurableWait + time.Second))
	if r.written("host_a") != 1 {
		t.Fatal("acked while every probe after 2xx + W failed")
	}
	store.set(func(f *fakeStore) { f.usageHook = nil })
	await(t, 3*time.Second, "the second ack", func() bool { return r.written("host_a") == 2 })
	for _, c := range store.Calls() {
		if c.Op != "import" && c.Op != "usage" {
			t.Errorf("the writer called %q; it only imports and probes (never a flush)", c.Op)
		}
	}
}

// U7 (AC2; D2) — an epoch change after the 2xx re-imports the held batch; it is acked only after
// the second 2xx + W and a probe with the new epoch, counted restarted once and written once.
func TestEpochChangeReimports(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	r := h.start(testTuning(), store, nil)
	r.awaitProbe(t)
	seen := watch(t, h, "host_a")
	h.send(batchOf("host_a", partOf(1, time.Now().Add(-time.Minute), 2)))
	await(t, 5*time.Second, "the import", func() bool { return len(store.importsOf("host_a")) == 1 })
	store.SetUsage(metricstore.Raw, metricstore.Usage{StartUnix: 2000})
	await(t, 5*time.Second, "the ack", func() bool { return r.written("host_a") == 1 })
	ims := store.importsOf("host_a")
	await(t, 3*time.Second, "the ack on the wire", func() bool { _, ok := seen.first("ack"); return ok })
	ack, _ := seen.first("ack")
	switch {
	case len(ims) != 2:
		t.Errorf("%d imports; want the held batch imported again", len(ims))
	case ack.Before(ims[1].at.Add(testTuning().DurableWait)):
		t.Errorf("acked %v after the second 2xx; want at least W", ack.Sub(ims[1].at))
	}
	if got := r.m.StoreErrorsTotal.With(errRestarted).Value(); got != 1 {
		t.Errorf("store_errors{restarted} = %d; want 1", got)
	}
	if w, s := r.written("host_a"), r.m.SamplesWrittenTotal.With("host_a").Value(); w != 1 || s != 2*pointsPer {
		t.Errorf("batches_written %d, samples_written %d; want 1 and %d (once)", w, s, 2*pointsPer)
	}
}

// U8 (AC1 backlog, AC2 D26, AC5; D23) — a read-only tier (503) holds every batch unacked and
// unredelivered while imports retry, counted; credentials refused hold the same way, counted
// auth, readiness auth, the process running; a refusal terminates the batch after the document
// records its marker; a redelivered copy of a held batch is ignored.
func TestStoreOutageHoldsAndRetries(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	tn := testTuning()
	r := h.start(tn, store, nil)
	r.awaitProbe(t)
	t0 := time.Now().Add(-time.Minute)

	store.SetUsage(metricstore.Raw, metricstore.Usage{StartUnix: 1000, ReadOnly: true})
	store.failOps(fmt.Errorf("%w: import: status 503", metricstore.ErrUnavailable), "import")
	for i := range 3 {
		h.send(batchOf("host_a", partOf(1, t0.Add(time.Duration(i)*3*time.Second), 3)))
	}
	time.Sleep(3 * tn.AckWait)
	_, checks := r.w.Ready()
	info := h.consumerInfo()
	if r.written("host_a") != 0 || info.NumAckPending != 3 || info.NumRedelivered != 0 || checks["store"] != checkReadOnly {
		t.Errorf("read-only tier: written %d, pending %d, redelivered %d, store %q; want 0, 3, 0, read_only",
			r.written("host_a"), info.NumAckPending, info.NumRedelivered, checks["store"])
	}
	if n := r.m.StoreErrorsTotal.With(errUnavailable).Value(); n < 2 {
		t.Errorf("store_errors{unavailable} = %d; want every failed attempt counted", n)
	}
	store.failOps(nil)
	store.SetUsage(metricstore.Raw, metricstore.Usage{StartUnix: 1000})
	await(t, 5*time.Second, "the backlog acked", func() bool { return r.written("host_a") == 3 })
	if s := r.m.SamplesWrittenTotal.With("host_a").Value(); s != 3*3*pointsPer {
		t.Errorf("samples_written %d; want %d", s, 3*3*pointsPer)
	}

	store.failOps(fmt.Errorf("%w: import: status 401", metricstore.ErrAuth), "import")
	h.send(batchOf("host_b", partOf(2, t0, 1)))
	await(t, 5*time.Second, "an auth failure counted", func() bool { return r.m.StoreErrorsTotal.With(errAuth).Value() >= 1 })
	store.failOps(fmt.Errorf("%w: status 401", metricstore.ErrAuth), "import", "usage")
	await(t, 5*time.Second, "readiness store auth", func() bool { _, c := r.w.Ready(); return c["store"] == checkAuth })
	select {
	case err := <-r.w.Fatal():
		t.Fatalf("the writer stopped on refused credentials: %v", err)
	default:
	}
	store.failOps(nil)
	await(t, 5*time.Second, "host_b acked", func() bool { return r.written("host_b") == 1 })

	seen := watch(t, h, "host_c")
	store.failOps(fmt.Errorf("%w: status 400", metricstore.ErrInvalidRequest), "import")
	marker := partOf(4, t0, 0)
	marker.RemovedUnixNano = t0.UnixNano()
	h.send(batchOf("host_c", partOf(3, t0, 1), marker))
	await(t, 5*time.Second, "the refused batch terminated", func() bool {
		return r.m.BatchesRejectedTotal.With("host_c", string(ReasonStoreRefused)).Value() == 1
	})
	await(t, 3*time.Second, "the Term on the wire", func() bool { _, ok := seen.first("term"); return ok })
	if order := seen.order(); len(order) < 2 || order[0] != "publish" || order[len(order)-1] != "term" {
		t.Errorf("events %v; want the document's publish before the Term", order)
	}
	st := h.stateOf("host_c")
	if len(st.GetContainers()) != 1 || st.GetContainers()[0].GetRemovedUnixNano() != t0.UnixNano() || r.written("host_c") != 0 {
		t.Errorf("refused batch: document %+v, written %d; want only its marker recorded and nothing written", st, r.written("host_c"))
	}

	store.failOps(fmt.Errorf("%w: import", metricstore.ErrUnavailable), "import")
	r.w.noProgress.Store(true)
	h.send(batchOf("host_d", partOf(5, t0, 2)))
	await(t, 4*tn.AckWait, "a redelivery of the held batch", func() bool { return h.consumerInfo().NumRedelivered >= 1 })
	store.failOps(nil)
	r.w.noProgress.Store(false)
	await(t, 5*time.Second, "host_d acked", func() bool { return r.written("host_d") == 1 })
	time.Sleep(500 * time.Millisecond)
	if n, s := len(store.importsOf("host_d")), r.m.SamplesWrittenTotal.With("host_d").Value(); n != 1 || r.written("host_d") != 1 || s != 2*pointsPer {
		t.Errorf("a redelivered copy: %d imports, written %d, samples %d; want 1, 1, %d", n, r.written("host_d"), s, 2*pointsPer)
	}
}

// U9 (AC6; invariant 9) — host A's blocked imports delay no other host: B's later batches are
// acked within W + 1 s while A's wait, and A's are acked once it unblocks.
func TestHostLanesAreIndependent(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	tn := testTuning()
	r := h.start(tn, store, nil)
	r.awaitProbe(t)
	store.shut("host_a")
	t0 := time.Now().Add(-time.Minute)
	for i := range 3 {
		h.send(batchOf("host_a", partOf(1, t0.Add(time.Duration(i)*time.Second), 1)))
	}
	sent := time.Now()
	for i := range 3 {
		h.send(batchOf("host_b", partOf(2, t0.Add(time.Duration(i)*time.Second), 1)))
	}
	await(t, tn.DurableWait+time.Second, "host_b's acks", func() bool { return r.written("host_b") == 3 })
	if r.written("host_a") != 0 {
		t.Fatal("host_a acked through a blocked import")
	}
	t.Logf("host_b acked %v after publishing", time.Since(sent))
	store.open("host_a")
	await(t, 5*time.Second, "host_a's acks", func() bool { return r.written("host_a") == 3 })
}
