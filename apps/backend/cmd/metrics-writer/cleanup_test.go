package main

import (
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The cleanup cases (spec L2-M1-B04 §10 U2–U5) run on the unit harness with the idle rollup, so a
// seeded watermark stays put, and metricstorefake as both the store and, through fakeDeleter, the
// deleter.

// seedTiers stores one CPU series of each container n of host, one point at at, in both fake tiers.
func seedTiers(t *testing.T, store *fakeStore, host string, at time.Time, ns ...int) {
	t.Helper()
	for _, n := range ns {
		s := []metricstore.Series{{Name: rollupCPU, Scope: metricstore.Scope{HostID: host, ContainerID: cid(n)},
			Samples: []metricstore.Sample{{UnixMilli: at.UnixMilli(), Value: 1}}}}
		for _, tier := range []metricstore.Tier{metricstore.Raw, metricstore.Rollup} {
			if err := store.Store.Import(t.Context(), tier, s); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// held is how many series of container n of host tier holds.
func held(t *testing.T, store *fakeStore, tier metricstore.Tier, host string, n int) int {
	t.Helper()
	s, err := store.Store.Export(t.Context(), tier, metricstore.Scope{HostID: host, ContainerID: cid(n)}, time.Unix(0, 0), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return len(s)
}

// recordIDs is the published document's container ids, sorted.
func recordIDs(st *messagingv1.MetricsState) []string {
	var out []string
	for _, r := range st.GetContainers() {
		out = append(out, r.GetContainerId())
	}
	slices.Sort(out)
	return out
}

func stateWith(host string, w time.Time, recs ...*record) *messagingv1.MetricsState {
	return &messagingv1.MetricsState{SchemaVersion: 1, HostId: host, ResolutionMs: 1000, RollupWatermarkUnixNano: w.UnixNano(), Containers: recs}
}

// U2 (AC1, AC2; D5, D7, D10, D16) — at r = 1h only the removed containers past r whose last window
// is final are deleted, from both tiers; the rollup months their data touches are merged once each,
// none on the raw tier, found by day-step discovery queries; a never-sampled one is dropped with no
// store call; the published document keeps exactly the others.
func TestCleanupRetention(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	now := time.Now()
	w := now.Add(-3 * time.Hour).Truncate(time.Minute)
	removed := now.Add(-2 * time.Hour).UnixNano()
	const a, b, c, d, e, f = 1, 2, 3, 4, 5, 6
	recs := []*record{
		{ContainerId: cid(a), LastSeenUnixNano: w.Add(-5 * time.Minute).UnixNano(), RemovedUnixNano: removed},
		{ContainerId: cid(b), LastSeenUnixNano: w.Add(-time.Minute).UnixNano()},                                                         // live
		{ContainerId: cid(c), LastSeenUnixNano: w.Add(-time.Minute).UnixNano(), RemovedUnixNano: now.Add(-10 * time.Minute).UnixNano()}, // too recent
		{ContainerId: cid(d), LastSeenUnixNano: w.Add(30 * time.Second).UnixNano(), RemovedUnixNano: removed},                           // last window not final
		{ContainerId: cid(e), RemovedUnixNano: removed},                                                                                 // never sampled
		{ContainerId: cid(f), LastSeenUnixNano: w.Add(-10 * time.Minute).UnixNano(), RemovedUnixNano: removed},
	}
	h.seed("host_a", stateWith("host_a", w, recs...))
	seedTiers(t, store, "host_a", w.Add(-time.Hour), a, b, c, d, f)
	fMonths := []time.Time{time.Date(2025, 1, 10, 0, 0, 0, 0, time.UTC), time.Date(2025, 2, 10, 0, 0, 0, 0, time.UTC), time.Date(2025, 3, 10, 0, 0, 0, 0, time.UTC)}
	store.Range = func(_ metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
		if q.Scope.ContainerID != cid(f) {
			return []metricstore.Series{}, nil
		}
		s := metricstore.Series{Name: rollupCPU, Scope: q.Scope}
		for _, m := range fMonths {
			s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: m.UnixMilli(), Value: 1})
		}
		return []metricstore.Series{s}, nil
	}
	want := map[string]bool{}
	for _, m := range append(fMonths, time.Unix(0, ceilR(recs[0].LastSeenUnixNano, int64(time.Minute))),
		time.Unix(0, ceilR(recs[5].LastSeenUnixNano, int64(time.Minute)))) {
		want[m.UTC().Format("2006_01")] = true
	}
	run := h.startClean(testTuning(), idleRollup(), cleanupConfig{RemovedRetention: time.Hour}, store, &fakeDeleter{fakeStore: store}, nil)
	h.send(batchOf("host_a", partOf(b, now.Add(-30*time.Second), 2)))

	merges := func() (out []string) {
		for _, call := range store.Calls() {
			if call.Op == "merge" {
				out = append(out, call.Prefix)
			}
		}
		return out
	}
	await(t, 10*time.Second, "both deletions, their merges and the published drops", func() bool {
		return run.m.CleanupDeletedTotal.With("host_a", reasonRetention).Value() == 2 && len(merges()) >= len(want) &&
			slices.Equal(recordIDs(h.stateOf("host_a")), []string{cid(b), cid(c), cid(d)})
	})
	time.Sleep(300 * time.Millisecond) // six scans more: nothing else is due
	for _, n := range []int{a, f} {
		for _, tier := range []metricstore.Tier{metricstore.Raw, metricstore.Rollup} {
			if got := held(t, store, tier, "host_a", n); got != 0 {
				t.Errorf("container %d still has %d series on the %s tier; want deleted", n, got, tier)
			}
		}
	}
	for _, n := range []int{b, c, d} {
		if held(t, store, metricstore.Raw, "host_a", n) == 0 || held(t, store, metricstore.Rollup, "host_a", n) == 0 {
			t.Errorf("container %d lost series; want it kept on both tiers", n)
		}
	}
	got := map[string]int{}
	for _, call := range store.Calls() {
		if call.Scope.ContainerID == cid(e) || call.Query.Scope.ContainerID == cid(e) {
			t.Errorf("a %s call names the never-sampled container; want none", call.Op)
		}
		switch q := call.Query; call.Op {
		case "merge":
			got[call.Prefix]++
			if call.Tier != metricstore.Rollup {
				t.Errorf("a merge of %s on the %s tier; want the rollup tier only", call.Prefix, call.Tier)
			}
		case "query":
			day := int64(24 * time.Hour / time.Second)
			if call.Tier != metricstore.Rollup || q.Func != metricstore.LastOverTime || q.Name != rollupCPU || q.Window != 24*time.Hour ||
				q.Step != 24*time.Hour || q.Start.Unix()%day != 0 || q.End.Unix()%day != 0 || call.Caller != "cleanup:host_a" {
				t.Errorf("discovery query %+v on %s by %q; want last_over_time of %s on the rollup tier, 24h window and step, day-aligned", q, call.Tier, call.Caller, rollupCPU)
			}
		}
	}
	for m := range want {
		if got[m] != 1 {
			t.Errorf("month %s merged %d times; want once", m, got[m])
		}
	}
	if len(got) != len(want) {
		t.Errorf("merged months %v; want exactly %v", got, want)
	}
}

// U3 (AC2; D12, D27, invariant 9) — a delete failing unavailable is counted, holds the pass with
// backoff and keeps the container's record and series, while the host's batches are still acked;
// the deleter's 401 retries reach store_auth_retries; once the store recovers the container goes.
func TestCleanupFailureHoldsIngestContinues(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	del := &fakeDeleter{fakeStore: store}
	del.retries.Store(2)
	now := time.Now()
	w := now.Add(-3 * time.Hour).Truncate(time.Minute)
	h.seed("host_a", stateWith("host_a", w,
		&record{ContainerId: cid(1), LastSeenUnixNano: w.Add(-5 * time.Minute).UnixNano(), RemovedUnixNano: now.Add(-2 * time.Hour).UnixNano()},
		&record{ContainerId: cid(2), LastSeenUnixNano: w.UnixNano()}))
	seedTiers(t, store, "host_a", w.Add(-time.Hour), 1)
	store.failOps(fmt.Errorf("%w: status 503", metricstore.ErrUnavailable), "delete")
	run := h.startClean(testTuning(), idleRollup(), cleanupConfig{RemovedRetention: time.Hour}, store, del, nil)
	h.send(batchOf("host_a", partOf(2, now.Add(-time.Minute), 2)))
	await(t, 10*time.Second, "failed deletes counted", func() bool { return run.m.CleanupErrorsTotal.With(errUnavailable).Value() >= 3 })
	for i := range 3 {
		h.send(batchOf("host_a", partOf(2, now.Add(time.Duration(i-30)*time.Second), 1)))
	}
	await(t, 10*time.Second, "ingest acked while cleanup fails", func() bool { return run.written("host_a") == 4 })
	await(t, 5*time.Second, "the deleter's auth retries counted", func() bool { return run.m.StoreAuthRetriesTotal.Value() == 2 })
	if !slices.Contains(recordIDs(h.stateOf("host_a")), cid(1)) || held(t, store, metricstore.Raw, "host_a", 1) == 0 ||
		held(t, store, metricstore.Rollup, "host_a", 1) == 0 || run.m.CleanupDeletedTotal.With("host_a", reasonRetention).Value() != 0 {
		t.Fatal("the removed container lost its record or series, or counted deleted, while its deletes fail")
	}
	store.failOps(nil)
	await(t, 10*time.Second, "the deletion once the store recovers", func() bool {
		return run.m.CleanupDeletedTotal.With("host_a", reasonRetention).Value() == 1 && !slices.Contains(recordIDs(h.stateOf("host_a")), cid(1))
	})
	if held(t, store, metricstore.Raw, "host_a", 1)+held(t, store, metricstore.Rollup, "host_a", 1) != 0 {
		t.Error("the removed container's series survive its deletion")
	}
}

// U4 (AC1, AC3; D4, D10, invariant 9) — over the budget, the eligible removed container with the
// oldest removal across both hosts' lanes goes first, one per BudgetSettle, until the tier is under
// it; the fourth is kept, the warning never raised, and every merge is on the rollup tier.
func TestCleanupBudgetOldestFirstAcrossHosts(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	del := &fakeDeleter{fakeStore: store}
	var over atomic.Bool
	const k = 1000 // bytes per rollup series the fake holds
	store.set(func(f *fakeStore) {
		f.rollBytes = func() uint64 {
			if !over.Load() {
				return 0
			}
			return k * uint64(len(store.Stored(metricstore.Rollup)))
		}
	})
	now := time.Now()
	w := now.Add(-3 * time.Hour).Truncate(time.Minute)
	t0 := now.Add(-2 * time.Hour)
	order := map[string]int{} // container id → its removal offset in seconds
	for _, host := range []struct {
		name          string
		live, r1, r2  int
		first, second int
	}{{"host_a", 1, 2, 3, 100, 400}, {"host_b", 11, 12, 13, 200, 300}} {
		rec := func(n, off int) *record {
			order[cid(n)] = off
			return &record{ContainerId: cid(n), LastSeenUnixNano: w.Add(-5 * time.Minute).UnixNano(), RemovedUnixNano: t0.Add(time.Duration(off) * time.Second).UnixNano()}
		}
		h.seed(host.name, stateWith(host.name, w, &record{ContainerId: cid(host.live), LastSeenUnixNano: w.UnixNano()},
			rec(host.r1, host.first), rec(host.r2, host.second)))
		seedTiers(t, store, host.name, w.Add(-time.Hour), host.live, host.r1, host.r2)
	}
	tn := testTuning()
	// Above a lane's longest sleep (1 s), so the spacing proves the settle, not the wake.
	tn.BudgetSettle = 1500 * time.Millisecond
	// Six series: three deletions bring the tier under the budget.
	run := h.startClean(tn, idleRollup(), cleanupConfig{RollupMaxDisk: 3*k + k/2}, store, del, nil)
	h.send(batchOf("host_a", partOf(1, now.Add(-30*time.Second), 2)))
	h.send(batchOf("host_b", partOf(11, now.Add(-30*time.Second), 2)))
	await(t, 5*time.Second, "both lanes loaded", func() bool { return run.written("host_a") == 1 && run.written("host_b") == 1 })
	over.Store(true)

	warned := false
	deletedBy := func(host string) uint64 { return run.m.CleanupDeletedTotal.With(host, reasonBudget).Value() }
	await(t, 20*time.Second, "three budget deletions", func() bool {
		warned = warned || run.m.RollupBudgetExceeded.Value() != 0
		return deletedBy("host_a")+deletedBy("host_b") >= 3
	})
	time.Sleep(tn.BudgetSettle + 1500*time.Millisecond) // past the last settle and a lane's longest sleep
	var offs []int
	rolled := del.deletesIn(metricstore.Rollup)
	for i, x := range rolled {
		offs = append(offs, order[x.scope.ContainerID])
		if i > 0 && x.at.Sub(rolled[i-1].at) < tn.BudgetSettle {
			t.Errorf("budget deletions %d and %d %v apart; want at least BudgetSettle %v", i-1, i, x.at.Sub(rolled[i-1].at), tn.BudgetSettle)
		}
	}
	if !slices.Equal(offs, []int{100, 200, 300}) {
		t.Errorf("rollup deletes in removal order %v; want [100 200 300], 400 kept", offs)
	}
	if deletedBy("host_a") != 1 || deletedBy("host_b") != 2 || warned || run.m.RollupBudgetExceeded.Value() != 0 {
		t.Errorf("deleted{host_a,budget} %d, {host_b,budget} %d, warned %v; want 1, 2, never", deletedBy("host_a"), deletedBy("host_b"), warned)
	}
	if held(t, store, metricstore.Rollup, "host_a", 3) == 0 || !slices.Contains(recordIDs(h.stateOf("host_a")), cid(3)) {
		t.Error("the removal at T+400 was deleted; want it kept once the tier is under budget")
	}
	for _, call := range store.Calls() {
		if call.Op == "merge" && call.Tier != metricstore.Rollup {
			t.Errorf("a merge on the %s tier; want the rollup tier only", call.Tier)
		}
	}
}

// U5 (AC1, AC3; D2) — over the budget with only running containers, nothing is deleted and
// rollup_budget_exceeded is 1, back to 0 once the tier is under it; with no budget (b = 0) an
// eligible removed container and an enormous tier are left alone, and the gauge stays 0.
func TestCleanupBudgetWarns(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	var size atomic.Uint64
	size.Store(2 << 20)
	store.set(func(f *fakeStore) { f.rollBytes = size.Load })
	run := h.startClean(testTuning(), idleRollup(), cleanupConfig{RollupMaxDisk: 1 << 20}, store, &fakeDeleter{fakeStore: store}, nil)
	h.send(batchOf("host_a", partOf(1, time.Now().Add(-30*time.Second), 2)))
	await(t, 10*time.Second, "the budget warning", func() bool { return run.m.RollupBudgetExceeded.Value() == 1 })
	size.Store(1 << 19)
	await(t, 10*time.Second, "the warning cleared", func() bool { return run.m.RollupBudgetExceeded.Value() == 0 })

	h2 := newHarness(t, nil)
	off := newFakeStore(1000)
	off.set(func(f *fakeStore) { f.rollBytes = func() uint64 { return 1 << 60 } })
	now := time.Now()
	w := now.Add(-3 * time.Hour).Truncate(time.Minute)
	h2.seed("host_a", stateWith("host_a", w,
		&record{ContainerId: cid(2), LastSeenUnixNano: w.Add(-5 * time.Minute).UnixNano(), RemovedUnixNano: now.Add(-2 * time.Hour).UnixNano()}))
	seedTiers(t, off, "host_a", w.Add(-time.Hour), 2)
	run2 := h2.startClean(testTuning(), idleRollup(), cleanupConfig{RemovedRetention: 876000 * time.Hour}, off, &fakeDeleter{fakeStore: off}, nil)
	h2.send(batchOf("host_a", partOf(1, now.Add(-30*time.Second), 2)))
	await(t, 5*time.Second, "the batch acked", func() bool { return run2.written("host_a") == 1 })
	time.Sleep(1500 * time.Millisecond)
	for _, s := range []*fakeStore{store, off} {
		for _, call := range s.Calls() {
			if call.Op == "delete" || call.Op == "merge" || call.Op == "query" {
				t.Errorf("a cleanup %s call; want none (only running containers, or no budget)", call.Op)
			}
		}
	}
	if run2.m.RollupBudgetExceeded.Value() != 0 || held(t, off, metricstore.Rollup, "host_a", 2) == 0 {
		t.Error("with no budget: the gauge was set or the removed container deleted; want neither")
	}
}
