//go:build integration

package main

import (
	"context"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstoretest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// I1–I2 (L2-M1-B07 §10): a pinned tier SIGKILLed just after the writer declares a write durable —
// a batch acked, a step's watermark advanced — still holds it after the restart (D-214: W = 20 s
// from the store's flush path). Kills follow the observed declaration, never a timer. A missing
// Docker or image skips as "blocked", which is not a pass.

// heldSamples is id's samples in got at stamps, and whether id has exactly pointsPer series each
// holding exactly stamps.
func heldSamples(got []metricstore.Series, id string, stamps []int64) (held int, exact bool) {
	n := 0
	exact = true
	for _, s := range got {
		if s.Scope.ContainerID != id {
			continue
		}
		n++
		ts := make([]int64, len(s.Samples))
		for i, p := range s.Samples {
			ts[i] = p.UnixMilli
			if slices.Contains(stamps, p.UnixMilli) {
				held++
			}
		}
		exact = exact && slices.Equal(ts, stamps)
	}
	return held, exact && n == pointsPer
}

// I1 (AC1, AC3; D7) — the raw tier killed just after each of three batches' acks still holds every
// acked sample: one container whose series already exist, one whose series are new.
func TestIntegrationRawKillAfterAck(t *testing.T) {
	tiers, store := rawTier(t)
	h := newHarness(t, nil)
	tn := itTuning()
	r := h.start(tn, store, nil)
	r.awaitProbe(t)
	existing := metricstoretest.RandomHex(32)
	base := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	var existingStamps []int64
	for k := 1; k <= 3; k++ {
		fresh := metricstoretest.RandomHex(32)
		at := base.Add(time.Duration(k) * 10 * time.Second)
		b := batchOf("host_d", partOf(1, at, 3), partOf(2, at, 3))
		b.Containers[0].ContainerId, b.Containers[1].ContainerId = existing, fresh
		var freshStamps []int64
		for i := range 3 {
			freshStamps = append(freshStamps, at.Add(time.Duration(i)*time.Second).UnixMilli())
		}
		existingStamps = append(existingStamps, freshStamps...)

		n0 := len(store.imports())
		h.send(b)
		await(t, 10*time.Second, "batch's import", func() bool { return len(store.imports()) > n0 })
		t2 := store.imports()[n0]
		await(t, tn.DurableWait+15*time.Second, "batch acked", func() bool { return r.written("host_d") == uint64(k) })
		ackAt := time.Now()
		if ackAt.Sub(t2) < tn.DurableWait {
			t.Fatalf("kill %d: acked %v after the 2xx, before W %v: the test is not exercising the shipped W", k, ackAt.Sub(t2), tn.DurableWait)
		}
		epoch := r.w.prober.latest().epoch
		if err := tiers.Raw.Kill(t.Context()); err != nil {
			t.Fatal(err)
		}
		killAt := time.Now()
		t.Cleanup(func() { _ = tiers.Raw.Start(context.Background()) })
		if err := tiers.Raw.Start(t.Context()); err != nil {
			t.Fatal(err)
		}

		got := exportAll(t, tiers, store.Client, "host_d", existing, fresh)
		heldOld, exactOld := heldSamples(got, existing, existingStamps)
		heldNew, exactNew := heldSamples(got, fresh, freshStamps)
		wantOld, wantNew := pointsPer*len(existingStamps), pointsPer*len(freshStamps)
		if !exactOld {
			t.Errorf("kill %d: container %s (existing series) holds %d of %d acked samples; missing %d", k, existing[:8], heldOld, wantOld, wantOld-heldOld)
		}
		if !exactNew {
			t.Errorf("kill %d: container %s (new series) holds %d of %d acked samples; missing %d", k, fresh[:8], heldNew, wantNew, wantNew-heldNew)
		}
		t.Logf("record: B07 raw kill %d: ack t2+%.2fs, kill t2+%.2fs, existing %d/%d samples, new %d/%d",
			k, ackAt.Sub(t2).Seconds(), killAt.Sub(t2).Seconds(), heldOld, wantOld, heldNew, wantNew)
		// The next import must record the new epoch, or its ack waits a second W (lane.importNext).
		await(t, 10*time.Second, "the raw tier's new epoch probed", func() bool {
			p := r.w.prober.latest()
			return p.ok() && p.epoch != epoch
		})
	}
}

// rollupHeld is the rollup tier's points of id over (from, to] and the reference's count over the
// raw tier's export.
func rollupHeld(t *testing.T, tiers *metricstoretest.Tiers, c *metricstore.Client, host, id string, from, to time.Time) (held, want int) {
	t.Helper()
	for _, s := range []*metricstoretest.Store{tiers.Raw, tiers.Rollup} {
		if err := s.ForceFlush(t.Context()); err != nil { // visibility only (gotcha G3)
			t.Fatal(err)
		}
	}
	scope := metricstore.Scope{HostID: host, ContainerID: id}
	rolled, err1 := c.Export(t.Context(), metricstore.Rollup, scope, from.Add(time.Millisecond), to)
	raw, err2 := c.Export(t.Context(), metricstore.Raw, scope, from.Add(-2*time.Minute+time.Millisecond), to)
	if err1 != nil || err2 != nil {
		t.Fatal(err1, err2)
	}
	for _, s := range rolled {
		held += len(s.Samples)
	}
	return held, len(referenceRollup(raw, from.UnixMilli(), to.UnixMilli(), time.Minute.Milliseconds()))
}

// I2 (AC1, AC3; D7, D-208) — the rollup tier killed just after step 1's watermark advance (new
// rollup series) and just after step 2's (existing ones) still holds every point of every step at
// or below the watermark, equal to the reference at the store level.
func TestIntegrationRollupKillAfterWatermark(t *testing.T) {
	tiers, store := rawTier(t)
	h := newHarness(t, nil)
	rec := newRecording(t, tiers)
	tn := itTuning()
	h.startRollup(tn, testRollup(), rec, nil)
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	rng := rand.New(rand.NewPCG(7, 14)) //nolint:gosec // G404: deterministic test data
	ids := []string{metricstoretest.RandomHex(32), metricstoretest.RandomHex(32)}
	s0, _, _ := jittered(rng, t0, false, false)
	s1, _, _ := jittered(rng, t0, false, true)
	publishMinutes(h, "host_k", t0, ids, [][]*messagingv1.ContainerMetrics_Sample{s0, s1}, -1)
	stepWait := 3*tn.DurableWait + time.Minute
	for k, wk := range []time.Time{t0.Add(4 * time.Minute), t0.Add(8 * time.Minute)} {
		await(t, stepWait, "the step's watermark", func() bool { return h.watermark("host_k") >= wk.UnixNano() })
		if err := tiers.Rollup.Kill(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tiers.Rollup.Start(context.Background()) })
		if err := tiers.Rollup.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		held, want := 0, 0
		for _, id := range ids {
			hd, w := rollupHeld(t, tiers, store.Client, "host_k", id, t0, wk)
			held, want = held+hd, want+w
		}
		t.Logf("record: B07 rollup kill %d: watermark ≥ t0+%dm, rollup points held %d/%d", k+1, int(wk.Sub(t0)/time.Minute), held, want)
		for _, id := range ids {
			compareTiers(t, tiers, store.Client, "host_k", id, t0, wk, rec.rollups())
		}
	}
}
