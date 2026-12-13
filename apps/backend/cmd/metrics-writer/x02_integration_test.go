//go:build integration

package main

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstoretest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// L2-M1-X02 §6.10 (AC3): the in-process writer against both pinned tiers, at the shipped W with
// scaled cadences, where a live stack cannot show a finished window or a budget pass within minutes.
// B03 H3's tier kills and B04 H2's budget half; retention's evidence is B04's
// TestIntegrationCleanupRetention (A0-D26). W-dependent budgets are in tn.DurableWait terms (D19).

// deleteRecorder is the real deleter with each Delete's tier and container recorded in order.
type deleteRecorder struct {
	metricstore.Deleter
	mu      sync.Mutex
	deletes []string // "<tier> <container id>"
}

func (r *deleteRecorder) Delete(ctx context.Context, tier metricstore.Tier, scope metricstore.Scope) error {
	err := r.Deleter.Delete(ctx, tier, scope)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deletes = append(r.deletes, tier.String()+" "+scope.ContainerID)
	return err
}

func (r *deleteRecorder) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.deletes)
}

// TestIntegrationX02RollupTierKills (spec §10 case 10; B03 H3; D1, D20): the rollup tier killed inside
// a step's durable wait, then the raw tier killed while that step is redone: the watermark is held
// throughout, the restart is counted, ingest goes on, and the ten minutes equal the reference at
// both levels, one point per window. rollup_errors{unavailable} is recorded only (D1, D17).
func TestIntegrationX02RollupTierKills(t *testing.T) {
	tiers, store := rawTier(t)
	t.Cleanup(func() {
		_ = tiers.Rollup.Start(context.Background())
		_ = tiers.Raw.Start(context.Background())
	})
	h := newHarness(t, nil)
	rec := newRecording(t, tiers)
	tn := itTuning()
	run := h.startRollup(tn, testRollup(), rec, nil)
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	rng := rand.New(rand.NewPCG(13, 7)) //nolint:gosec // G404: deterministic test data
	ids := []string{metricstoretest.RandomHex(32), metricstoretest.RandomHex(32), metricstoretest.RandomHex(32)}
	samples := make([][]*messagingv1.ContainerMetrics_Sample, 3)
	for c := range 3 {
		samples[c], _, _ = jittered(rng, t0, c == 0, c == 1)
	}
	publishMinutes(h, "host_x", t0, ids, samples, 2)

	w1, end := t0.Add(4*time.Minute), t0.Add(10*time.Minute)
	await(t, 9*tn.DurableWait, "W1 published", func() bool { return h.watermark("host_x") >= w1.UnixNano() })
	await(t, 30*time.Second, "the second step's points in the rollup tier", func() bool {
		if err := tiers.Rollup.ForceFlush(t.Context()); err != nil {
			t.Fatal(err)
		}
		got, err := store.Export(t.Context(), metricstore.Rollup, metricstore.Scope{HostID: "host_x", ContainerID: ids[0]},
			w1.Add(time.Millisecond), w1.Add(4*time.Minute))
		return err == nil && len(got) > 0
	})
	if w := h.watermark("host_x"); w != w1.UnixNano() {
		t.Fatalf("the watermark is %v when the second step's points became visible; want W1 %v (the kill window missed)", time.Unix(0, w), w1)
	}

	killed := time.Now()
	if err := tiers.Rollup.Kill(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := run.written("host_x")
	b := batchOf("host_x", partOf(1, time.Now().Add(-time.Minute), 3))
	b.Containers[0].ContainerId = metricstoretest.RandomHex(32)
	h.send(b)
	await(t, 3*tn.DurableWait, "a batch acked with the rollup tier down", func() bool { return run.written("host_x") >= before+1 })
	writtenDown := run.written("host_x") - before
	if w := h.watermark("host_x"); w != w1.UnixNano() {
		t.Errorf("the watermark moved to %v with the rollup tier down; want it held at W1 %v", time.Unix(0, w), w1)
	}

	if err := tiers.Raw.Kill(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := tiers.Rollup.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	for hold := time.Now().Add(tn.DurableWait + 5*time.Second); time.Now().Before(hold); time.Sleep(time.Second) {
		if w := h.watermark("host_x"); w != w1.UnixNano() {
			t.Fatalf("the watermark moved to %v while the redo could not export; want it held at W1 %v", time.Unix(0, w), w1)
		}
	}
	if err := tiers.Raw.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	var heldMs int64
	await(t, 9*tn.DurableWait, "the watermark past t0 + 12m", func() bool {
		w := h.watermark("host_x")
		if heldMs == 0 && w > w1.UnixNano() {
			heldMs = time.Since(killed).Milliseconds()
		}
		return w >= t0.Add(12*time.Minute).UnixNano()
	})
	restarted, unavailable := run.m.RollupErrorsTotal.With(errRestarted).Value(), run.m.RollupErrorsTotal.With(errUnavailable).Value()
	if restarted < 1 {
		t.Errorf("rollup_errors{restarted} %d; want ≥ 1 (one per rollup-tier epoch change, D17)", restarted)
	}
	for _, id := range ids {
		compareTiers(t, tiers, store.Client, "host_x", id, t0, end, rec.rollups())
	}
	windows := map[int64]bool{}
	for _, im := range rec.rollups() {
		for _, s := range im {
			for _, p := range s.Samples {
				if s.Name == rollupCPU && s.Scope.HostID == "host_x" && p.UnixMilli > t0.UnixMilli() && p.UnixMilli <= end.UnixMilli() {
					windows[p.UnixMilli] = true
				}
			}
		}
	}
	if len(windows) != 10 {
		t.Errorf("%d distinct windows rolled over the ten minutes; want 10", len(windows))
	}
	verdict := "PASS"
	if t.Failed() {
		verdict = "FAIL"
	}
	t.Logf("record: x02 rollup_kills held_ms=%d rollup_restarted=%d rollup_unavailable=%d written_while_rollup_down=%d windows=%d verdict=%s",
		heldMs, restarted, unavailable, writtenDown, len(windows), verdict)
}

// TestIntegrationX02BudgetOnRealTiers (spec §10 case 11; B04 H2, A0-D26): over a 1-byte budget measured
// by the real rollup tier's Usage.DataBytes, the real deleter removes the two removed containers,
// oldest removal first, from both tiers; their records go, the live one keeps its series, and the
// gauge is raised once no removed container is left.
func TestIntegrationX02BudgetOnRealTiers(t *testing.T) {
	tiers, store := rawTier(t)
	cfg, err := metricstore.FromEnv(tiers.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	deleter, err := metricstore.NewDeleter(cfg, tiers.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	del := &deleteRecorder{Deleter: deleter}
	now := time.Now()
	a, b, c := metricstoretest.RandomHex(32), metricstoretest.RandomHex(32), metricstoretest.RandomHex(32)
	at := now.Add(-2*time.Hour - 5*time.Minute).Truncate(time.Minute) // ≥ 5 min old, minute-aligned (B01 gotcha 8)
	for _, id := range []string{a, b, c} {
		s := []metricstore.Series{{Name: rollupCPU, Scope: metricstore.Scope{HostID: "host_b", ContainerID: id},
			Samples: []metricstore.Sample{{UnixMilli: at.UnixMilli(), Value: 1}, {UnixMilli: at.Add(time.Minute).UnixMilli(), Value: 2},
				{UnixMilli: at.Add(2 * time.Minute).UnixMilli(), Value: 3}}}}
		for _, tier := range []metricstore.Tier{metricstore.Raw, metricstore.Rollup} {
			if err := store.Client.Import(t.Context(), tier, s); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, s := range []*metricstoretest.Store{tiers.Raw, tiers.Rollup} {
		if err := s.ForceFlush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	h := newHarness(t, nil)
	h.seed("host_b", stateWith("host_b", now.Add(-time.Hour).Truncate(time.Minute),
		&record{ContainerId: a, LastSeenUnixNano: now.Add(-3 * time.Hour).UnixNano(), RemovedUnixNano: now.Add(-3*time.Hour + 30*time.Second).UnixNano()},
		&record{ContainerId: b, LastSeenUnixNano: now.Add(-2 * time.Hour).UnixNano(), RemovedUnixNano: now.Add(-2*time.Hour + 30*time.Second).UnixNano()},
		&record{ContainerId: c, LastSeenUnixNano: at.Add(2 * time.Minute).UnixNano()}))
	run := h.startClean(itTuning(), idleRollup(), cleanupConfig{RemovedRetention: 0, RollupMaxDisk: 1}, store, del, nil)
	batch := batchOf("host_b", partOf(1, now.Add(-30*time.Second), 2))
	batch.Containers[0].ContainerId = c
	h.send(batch)

	await(t, 60*time.Second, "A and B deleted by the budget, their records dropped, the gauge raised", func() bool {
		ids := recordIDs(h.stateOf("host_b"))
		return run.m.CleanupDeletedTotal.With("host_b", reasonBudget).Value() == 2 && !slices.Contains(ids, a) && !slices.Contains(ids, b) &&
			run.m.RollupBudgetExceeded.Value() == 1
	})
	order, deletes := "ok", del.seen()
	want := []string{"raw " + a, "rollup " + a, "raw " + b, "rollup " + b}
	if got := slices.DeleteFunc(slices.Clone(deletes), func(s string) bool { return !slices.Contains(want, s) }); !slices.Equal(got, want) {
		order = "wrong"
		t.Errorf("budget deletes %q; want every A delete before any B delete, each on both tiers (D-213)", got)
	}
	if len(deletes) != len(want) {
		t.Errorf("%d deletes; want %d (the live container is never deleted)", len(deletes), len(want))
	}
	for _, reason := range []string{errUnavailable, errAuth, errBusy, errTimeout, errRefused} {
		if n := run.m.CleanupErrorsTotal.With(reason).Value(); n != 0 {
			t.Errorf("cleanup_errors{%s} %d; want 0", reason, n)
		}
	}
	for _, x := range []struct {
		id   string
		keep bool
	}{{a, false}, {b, false}, {c, true}} {
		scope := metricstore.Scope{HostID: "host_b", ContainerID: x.id}
		raw, err1 := store.Export(t.Context(), metricstore.Raw, scope, now.Add(-24*time.Hour), time.Now())
		rolled, err2 := store.Export(t.Context(), metricstore.Rollup, scope, now.Add(-24*time.Hour), time.Now())
		if err1 != nil || err2 != nil {
			t.Fatal(err1, err2)
		}
		if kept := len(raw) > 0 && len(rolled) > 0; kept != x.keep || (!x.keep && (len(raw) > 0 || len(rolled) > 0)) {
			t.Errorf("container %.8s: %d raw and %d rollup series; want kept %v on both tiers", x.id, len(raw), len(rolled), x.keep)
		}
	}
	gauge, dataBytes := run.m.RollupBudgetExceeded.Value(), run.w.rprober.latest().dataBytes
	verdict := "PASS"
	if t.Failed() {
		verdict = "FAIL"
	}
	t.Logf("record: x02 budget data_bytes=%d deleted_budget=%d order=%s gauge=%v verdict=%s",
		dataBytes, run.m.CleanupDeletedTotal.With("host_b", reasonBudget).Value(), order, gauge, verdict)
}
