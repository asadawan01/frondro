package main

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The rollup lane cases (L2-M1-B03 §10 U4–U9) run on the unit harness with testRollup(): R 1m,
// delay 1h, steps of two windows; data three hours old is due at once.

// markerBatch holds only a removal marker for container n: it creates host's lane and gives the
// rollup nothing to visit.
func markerBatch(host string, n int) *messagingv1.ContainerMetricsBatch {
	p := partOf(n, time.Now(), 0)
	p.RemovedUnixNano = time.Now().UnixNano()
	return batchOf(host, p)
}

// rollupState is the rollup tier's series of host's containers and the reference over the raw
// tier's, both from the fake, for windows in (from, to]. The fake keeps values exactly, so its
// rollup tier is held to the writer level (D29 (a)).
func rollupState(t *testing.T, store *fakeStore, host string, from, to time.Time, ids ...int) ([]metricstore.Series, map[refKey]float64) {
	t.Helper()
	var rolled, raw []metricstore.Series
	for _, n := range ids {
		scope := metricstore.Scope{HostID: host, ContainerID: cid(n)}
		r, err1 := store.Store.Export(t.Context(), metricstore.Rollup, scope, from.Add(time.Millisecond), to)
		w, err2 := store.Store.Export(t.Context(), metricstore.Raw, scope, from.Add(-2*time.Minute+time.Millisecond), to)
		if err1 != nil || err2 != nil {
			t.Fatal(err1, err2)
		}
		rolled, raw = append(rolled, r...), append(raw, w...)
	}
	return rolled, referenceRollup(raw, from.UnixMilli(), to.UnixMilli(), time.Minute.Milliseconds())
}

// minStamp is the oldest point of an import.
func minStamp(im imported) int64 {
	lo := int64(1 << 62)
	for _, s := range im.series {
		for _, p := range s.Samples {
			lo = min(lo, p.UnixMilli)
		}
	}
	return lo
}

// published records each document publish of host with its watermark, as the admin sees it.
type published struct {
	mu   sync.Mutex
	at   []time.Time
	mark []int64
}

func watchWatermark(t *testing.T, h *harness, host string) *published {
	t.Helper()
	p := &published{}
	key, _ := subjects.MetricsStateSubject(host)
	if _, err := h.admin.Subscribe(key, func(m *nats.Msg) {
		var st messagingv1.MetricsState
		if proto.Unmarshal(m.Data, &st) == nil {
			p.mu.Lock()
			p.at, p.mark = append(p.at, time.Now()), append(p.mark, st.GetRollupWatermarkUnixNano())
			p.mu.Unlock()
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.admin.Flush(); err != nil {
		t.Fatal(err)
	}
	return p
}

// first is when a published watermark first reached w.
func (p *published) first(w int64) (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, m := range p.mark {
		if m >= w {
			return p.at[i], true
		}
	}
	return time.Time{}, false
}

// U4 (AC1, AC3; D7, D8) — a restart resumes at the published watermark: a writer that published W1
// and crashed inside its next step leaves the second run importing only stamps above W1, the points
// at or below W1 imported once, and the rollup tier equal to the reference.
func TestRollupResumesAtWatermark(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	tn, rc := testTuning(), testRollup()
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	w1 := t0.Add(time.Minute) // the first step: (t0 − 1m, t0 + 1m]
	store.set(func(f *fakeStore) {
		f.exportHook = func(ctx context.Context, _ metricstore.Scope, _, to time.Time) error {
			if to.After(w1) {
				<-ctx.Done() // gated after the first step
				return ctx.Err()
			}
			return nil
		}
	})
	r1 := h.startRollup(tn, rc, store, nil)
	h.send(batchOf("host_a", partOf(1, t0, 240), partOf(2, t0, 240)))
	await(t, 10*time.Second, "W1 published", func() bool { return h.watermark("host_a") == w1.UnixNano() })
	await(t, 5*time.Second, "the second step's export", func() bool { return len(store.exportsOf("host_a")) >= 3 })
	r1.crash()
	run1 := len(store.importsIn(metricstore.Rollup, "host_a"))

	store.set(func(f *fakeStore) { f.exportHook = nil })
	h.startRollup(tn, rc, store, nil)
	h.send(markerBatch("host_a", 9))
	end := t0.Add(5 * time.Minute)
	await(t, 10*time.Second, "the watermark past the data", func() bool { return h.watermark("host_a") >= end.UnixNano() })
	ims := store.importsIn(metricstore.Rollup, "host_a")
	for _, im := range ims[run1:] {
		if s := minStamp(im); s <= w1.UnixMilli() {
			t.Errorf("run 2 imported a point at %v, at or below its loaded watermark %v", time.UnixMilli(s), w1)
		}
	}
	below := 0
	for _, im := range ims {
		if minStamp(im) <= w1.UnixMilli() {
			below++
		}
	}
	if run1 == 0 || below != 1 {
		t.Errorf("%d run-1 imports, %d imports holding points at or below W1; want the first step imported once", run1, below)
	}
	rolled, want := rollupState(t, store, "host_a", t0.Add(-time.Minute), end, 1, 2)
	checkRollup(t, "after the restart", [][]metricstore.Series{rolled}, want, lvlImported)
}

// U5 (AC1, AC4; D8, D20) — where a host's rollup starts: (a) a watermark behind the horizon skips
// to it, counting ceil((horizon − W)/R) windows and exporting nothing before it; (b) a fresh host
// starts at its first sample's window, uncounted, its document at 0 until that step is durable;
// (c) a document with earlier ingest and no watermark starts at the horizon, uncounted.
func TestRollupStartAndSkipAhead(t *testing.T) {
	const r = int64(time.Minute)
	horizonAt := func(now time.Time, rc rollupConfig, guard time.Duration) int64 {
		return ceilR(now.UnixNano()-int64(rc.RawRetention)+int64(guard), r)
	}
	t.Run("a: behind the raw retention", func(t *testing.T) {
		h := newHarness(t, nil)
		store := newFakeStore(1000)
		tn, rc := testTuning(), testRollup()
		tn.RollupChunk = time.Hour
		now := time.Now()
		w := now.Add(-40 * 24 * time.Hour).Truncate(time.Minute).UnixNano()
		h.seed("host_a", &messagingv1.MetricsState{SchemaVersion: 1, HostId: "host_a", ResolutionMs: 1000, RollupWatermarkUnixNano: w,
			NewestSampleUnixNano: now.Add(-29 * 24 * time.Hour).UnixNano(), Containers: []*messagingv1.MetricsState_ContainerRecord{
				{ContainerId: cid(1), LastSeenUnixNano: w + int64(30*time.Second)},
				{ContainerId: cid(2), LastSeenUnixNano: now.Add(-29 * 24 * time.Hour).UnixNano()}}})
		run := h.startRollup(tn, rc, store, nil)
		before := time.Now()
		h.send(markerBatch("host_a", 9))
		gaps := func() uint64 { return run.m.RollupGapWindowsTotal.With("host_a").Value() }
		await(t, 10*time.Second, "the skip-ahead counted", func() bool { return gaps() > 0 })
		after := time.Now()
		lo, hi := horizonAt(before, rc, tn.RollupRetentionGuard), horizonAt(after, rc, tn.RollupRetentionGuard)
		if g := int64(gaps()); g < (lo-w+r-1)/r || g > (hi-w+r-1)/r { //nolint:gosec // G115: a small count
			t.Errorf("gap_windows %d; want ceil((horizon − W)/R) in [%d, %d]", g, (lo-w+r-1)/r, (hi-w+r-1)/r)
		}
		await(t, 10*time.Second, "the watermark past cid 2's last sample", func() bool {
			return h.watermark("host_a") >= now.Add(-29*24*time.Hour).UnixNano()
		})
		ex := store.exportsOf("host_a")
		for _, e := range ex {
			if e.from.UnixNano() < lo-2*r {
				t.Errorf("an export from %v, before the horizon %v − 2R", e.from, time.Unix(0, lo))
			}
		}
		if len(ex) == 0 {
			t.Error("no export after the skip-ahead; want cid 2 rolled from the horizon")
		}
	})
	t.Run("b: a fresh host", func(t *testing.T) {
		h := newHarness(t, nil)
		store := newFakeStore(1000)
		tn, rc := testTuning(), testRollup()
		tn.DurableWait = time.Second
		run := h.startRollup(tn, rc, store, nil)
		t0 := time.Now().Add(-3*time.Hour - 17*time.Second)
		h.send(batchOf("host_a", partOf(1, t0, 30)))
		await(t, 10*time.Second, "the first rollup import", func() bool { return len(store.importsIn(metricstore.Rollup, "host_a")) > 0 })
		if w := h.watermark("host_a"); w != 0 {
			t.Errorf("the document's watermark is %v before the first step is durable; want 0", time.Unix(0, w))
		}
		await(t, 10*time.Second, "the first step durable", func() bool { return h.watermark("host_a") > 0 })
		first := store.exportsOf("host_a")[0].from.UnixMilli()
		if want := ceilR(t0.UnixNano(), r)/int64(time.Millisecond) - 3*time.Minute.Milliseconds() + 1; first != want {
			t.Errorf("the first export starts at %v; want ceilR(t0) − R − 2R + 1ms = %v", time.UnixMilli(first), time.UnixMilli(want))
		}
		if g := run.m.RollupGapWindowsTotal.With("host_a").Value(); g != 0 {
			t.Errorf("gap_windows %d for a fresh host; want 0", g)
		}
	})
	t.Run("c: earlier ingest, no watermark", func(t *testing.T) {
		h := newHarness(t, nil)
		store := newFakeStore(1000)
		tn := testTuning()
		tn.RollupRetentionGuard = time.Minute
		rc := testRollup()
		rc.RawRetention = 4 * time.Hour
		seen := time.Now().Add(-3 * time.Hour).UnixNano()
		h.seed("host_a", &messagingv1.MetricsState{SchemaVersion: 1, HostId: "host_a", ResolutionMs: 1000, NewestSampleUnixNano: seen,
			Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: cid(1), LastSeenUnixNano: seen}}})
		run := h.startRollup(tn, rc, store, nil)
		before := time.Now()
		h.send(markerBatch("host_a", 9))
		await(t, 10*time.Second, "the first export", func() bool { return len(store.exportsOf("host_a")) > 0 })
		after := time.Now()
		first := store.exportsOf("host_a")[0].from.UnixNano()
		lo, hi := horizonAt(before, rc, tn.RollupRetentionGuard)-2*r+int64(time.Millisecond), horizonAt(after, rc, tn.RollupRetentionGuard)-2*r+int64(time.Millisecond)
		if first < lo || first > hi {
			t.Errorf("the first export starts at %v; want the horizon − 2R + 1ms in [%v, %v]", time.Unix(0, first), time.Unix(0, lo), time.Unix(0, hi))
		}
		if g := run.m.RollupGapWindowsTotal.With("host_a").Value(); g != 0 {
			t.Errorf("gap_windows %d from a positioned start; want 0", g)
		}
	})
}

// U6 (AC3; D7) — the watermark reaches a step's end only after a rollup-tier probe started at or
// after the step's last rollup 2xx + W shows the step's epoch; (b) a rollup tier restart between
// the import and that probe writes the step again, counted restarted, and the watermark waits for
// the second import's durability.
func TestRollupWatermarkWaitsForDurability(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			h := newHarness(t, nil)
			store := newFakeStore(1000)
			tn, rc := testTuning(), testRollup()
			tn.DurableWait = time.Second
			var probes []time.Time
			store.set(func(f *fakeStore) {
				f.rollUsageHook = func(_ context.Context, started time.Time) error {
					f.mu.Lock() // the hook runs outside f.mu
					probes = append(probes, started)
					f.mu.Unlock()
					return nil
				}
			})
			pubs := watchWatermark(t, h, "host_a")
			run := h.startRollup(tn, rc, store, nil)
			t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			to := t0.Add(time.Minute).UnixNano()
			h.send(batchOf("host_a", partOf(1, t0, 60)))
			await(t, 10*time.Second, "the step's rollup import", func() bool { return len(store.importsIn(metricstore.Rollup, "host_a")) > 0 })
			if restart {
				store.SetUsage(metricstore.Rollup, metricstore.Usage{StartUnix: 2000})
			}
			await(t, 15*time.Second, "the watermark at the step's end", func() bool { _, ok := pubs.first(to); return ok })
			pub, _ := pubs.first(to)
			ims := store.importsIn(metricstore.Rollup, "host_a")
			want := 1
			if restart {
				want = 2
				if n := run.m.RollupErrorsTotal.With(errRestarted).Value(); n < 1 {
					t.Errorf("rollup_errors{restarted} %d; want the restart counted", n)
				}
			}
			stepImports := 0
			for _, im := range ims {
				if minStamp(im) <= to/int64(time.Millisecond) {
					stepImports++
				}
			}
			if stepImports != want {
				t.Fatalf("%d imports of the step; want %d", stepImports, want)
			}
			due := ims[want-1].at.Add(tn.DurableWait)
			proved := false
			store.set(func(*fakeStore) {
				for _, p := range probes {
					proved = proved || (!p.Before(due) && !p.After(pub))
				}
			})
			if pub.Before(due) || !proved {
				t.Errorf("published %v after the last import's 2xx; want ≥ W (%v) and after a rollup probe started then (%v)",
					pub.Sub(ims[want-1].at), tn.DurableWait, proved)
			}
		})
	}
}

// U7 (AC3, AC4; D12, D25) — (a) with the rollup tier failing, the watermark holds, the failures are
// counted, ingest still acks, and readiness says rollup unavailable with the other checks ok; the
// watermark advances once it recovers; (b) a refused export skips that container, counted, while
// the others are written and the step completes.
func TestRollupStoreFailures(t *testing.T) {
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	to := t0.Add(time.Minute).UnixNano()
	t.Run("a: rollup tier down", func(t *testing.T) {
		h := newHarness(t, nil)
		store := newFakeStore(1000)
		run := h.startRollup(testTuning(), testRollup(), store, nil)
		down := fmt.Errorf("%w: status 503", metricstore.ErrUnavailable)
		store.failRollup(down, "import")
		h.send(batchOf("host_a", partOf(1, t0, 60)))
		await(t, 10*time.Second, "a failed rollup counted", func() bool { return run.m.RollupErrorsTotal.With(errUnavailable).Value() > 0 })
		store.failRollup(down, "import", "usage")
		await(t, 5*time.Second, "readiness rollup unavailable", func() bool { _, c := run.w.Ready(); return c["rollup"] == checkUnavailable })
		h.send(batchOf("host_a", partOf(2, time.Now().Add(-30*time.Second), 2)))
		await(t, 5*time.Second, "ingest acked while the rollup tier is down", func() bool { return run.written("host_a") == 2 })
		ok, checks := run.w.Ready()
		if w := h.watermark("host_a"); w != 0 || ok || checks["nats"] != checkOK || checks["consumer"] != checkOK || checks["store"] != checkOK {
			t.Errorf("rollup tier down: watermark %v, ready %v %v; want 0, not ready, only rollup failing", w, ok, checks)
		}
		store.failRollup(nil)
		await(t, 10*time.Second, "the watermark once the tier recovers", func() bool { return h.watermark("host_a") >= to })
	})
	t.Run("b: a refused export", func(t *testing.T) {
		h := newHarness(t, nil)
		store := newFakeStore(1000)
		refused := false
		store.set(func(f *fakeStore) {
			f.exportHook = func(_ context.Context, scope metricstore.Scope, _, _ time.Time) error {
				f.mu.Lock()
				defer f.mu.Unlock()
				if scope.ContainerID == cid(2) && !refused {
					refused = true
					return fmt.Errorf("%w: over 1000000 samples", metricstore.ErrInvalidRequest)
				}
				return nil
			}
		})
		run := h.startRollup(testTuning(), testRollup(), store, nil)
		h.send(batchOf("host_a", partOf(1, t0, 60), partOf(2, t0, 60)))
		await(t, 10*time.Second, "the watermark past the step", func() bool { return h.watermark("host_a") >= to })
		rolled, _ := rollupState(t, store, "host_a", t0.Add(-time.Minute), time.Unix(0, to), 1)
		skipped, _ := rollupState(t, store, "host_a", t0.Add(-time.Minute), time.Unix(0, to), 2)
		if n := run.m.RollupErrorsTotal.With(errRefused).Value(); n != 1 || len(rolled) == 0 || len(skipped) != 0 {
			t.Errorf("rollup_errors{refused} %d, %d series of cid 1, %d of the refused cid 2; want 1, the others written, none", n, len(rolled), len(skipped))
		}
	})
}

// U8 (AC4; D19) — (a) a batch for a due step's windows still on its way to the raw tier holds the
// step: no export until its import plus RollupVisibleWait, then the step includes it, nothing late;
// (b) a batch reaching the raw tier after its windows were rolled counts exactly its points at or
// below the watermark late, and no window is rewritten.
func TestRollupLateSamples(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	tn := testTuning()
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	w0 := t0.Add(-time.Minute)
	h.seed("host_a", &messagingv1.MetricsState{SchemaVersion: 1, HostId: "host_a", ResolutionMs: 1000, RollupWatermarkUnixNano: w0.UnixNano(),
		NewestSampleUnixNano: t0.Add(2 * time.Minute).UnixNano(),
		Containers:           []*messagingv1.MetricsState_ContainerRecord{{ContainerId: cid(1), LastSeenUnixNano: t0.Add(2 * time.Minute).UnixNano()}}})
	store.failOps(fmt.Errorf("%w: status 503", metricstore.ErrUnavailable), "import")
	run := h.startRollup(tn, testRollup(), store, nil)
	h.send(batchOf("host_a", partOf(1, t0, 60)))
	await(t, 5*time.Second, "the late batch's import retried", func() bool { return run.m.StoreErrorsTotal.With(errUnavailable).Value() >= 3 })
	time.Sleep(500 * time.Millisecond)
	if n := len(store.exportsOf("host_a")); n != 0 {
		t.Fatalf("%d exports while a batch for the step's windows was queued; want none", n)
	}
	store.failOps(nil)
	step := w0.Add(2 * time.Minute)
	await(t, 10*time.Second, "the step written", func() bool { return h.watermark("host_a") >= step.UnixNano() })
	raw, ex := store.importsOf("host_a"), store.exportsOf("host_a")
	if len(raw) == 0 || len(ex) == 0 || ex[0].at.Before(raw[0].at.Add(tn.RollupVisibleWait)) {
		t.Errorf("the step exported before the late batch's import + RollupVisibleWait (%d imports, %d exports)", len(raw), len(ex))
	}
	rolled, want := rollupState(t, store, "host_a", w0, step, 1)
	if len(rolled) == 0 {
		t.Error("the step wrote nothing; want the late batch's samples rolled")
	}
	checkRollup(t, "the step holding the late batch", [][]metricstore.Series{rolled}, want, lvlImported)
	if n := run.m.RollupLateSamplesTotal.With("host_a").Value(); n != 0 {
		t.Errorf("late_samples %d for a batch included in its step; want 0", n)
	}

	await(t, 10*time.Second, "the watermark caught up", func() bool {
		return h.watermark("host_a") >= time.Now().Add(-testRollup().Delay-3*time.Minute).UnixNano()
	})
	wm := time.Unix(0, h.watermark("host_a"))
	before := len(store.importsIn(metricstore.Rollup, "host_a"))
	late := partOf(1, wm.Add(-30*time.Second), 2) // two samples × six series at or below the watermark
	late.Samples = append(late.Samples, sampleRun(time.Now().Add(-10*time.Second), 2)...)
	h.send(batchOf("host_a", late))
	await(t, 5*time.Second, "the late batch acked", func() bool { return run.written("host_a") == 2 })
	if n := run.m.RollupLateSamplesTotal.With("host_a").Value(); n != 2*pointsPer {
		t.Errorf("late_samples %d; want exactly the %d points at or below the watermark", n, 2*pointsPer)
	}
	time.Sleep(300 * time.Millisecond)
	for _, im := range store.importsIn(metricstore.Rollup, "host_a")[before:] {
		if s := minStamp(im); s <= wm.UnixMilli() {
			t.Errorf("a rollup import at %v after the late batch; want no window at or below the watermark rewritten", time.UnixMilli(s))
		}
	}
}

// U9 (AC3; D10, invariant 9) — host A's blocked rollup export stops neither B's nor C's rollup or
// ingest, and the writer never has more than RollupSearchSlots exports in flight; A's watermark
// advances once it unblocks.
func TestRollupHostsIndependentAndSlotBounded(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	tn := testTuning()
	tn.RollupSearchSlots = 2
	release := make(chan struct{})
	store.set(func(f *fakeStore) {
		f.exportHook = func(ctx context.Context, scope metricstore.Scope, _, _ time.Time) error {
			if scope.HostID == "host_a" {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				return nil
			}
			time.Sleep(20 * time.Millisecond) // long enough for B's and C's exports to overlap
			return nil
		}
	})
	run := h.startRollup(tn, testRollup(), store, nil)
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	end := t0.Add(3 * time.Minute).UnixNano()
	for i, host := range []string{"host_a", "host_b", "host_c"} {
		h.send(batchOf(host, partOf(3*i+1, t0, 120), partOf(3*i+2, t0, 120), partOf(3*i+3, t0, 120)))
	}
	for _, host := range []string{"host_b", "host_c"} {
		await(t, 15*time.Second, host+"'s watermark while host_a is blocked", func() bool { return h.watermark(host) >= end })
		h.send(batchOf(host, partOf(20, time.Now().Add(-30*time.Second), 2)))
	}
	await(t, 5*time.Second, "B's and C's new batches acked", func() bool { return run.written("host_b") == 2 && run.written("host_c") == 2 })
	if w := h.watermark("host_a"); w != 0 {
		t.Errorf("host_a's watermark %v while its export is blocked; want 0", time.Unix(0, w))
	}
	close(release)
	await(t, 15*time.Second, "host_a's watermark once released", func() bool { return h.watermark("host_a") >= end })
	store.set(func(f *fakeStore) {
		if f.maxInFlight > tn.RollupSearchSlots || f.maxInFlight < 2 {
			t.Errorf("%d rollup exports in flight at most; want 2 (RollupSearchSlots), reached", f.maxInFlight)
		}
	})
}
