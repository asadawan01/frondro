//go:build integration

package main

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstoretest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// I1–I2 (L2-M1-B03 §10): the rollup against both pinned tiers (R 1m, delay 1h, 4-minute steps,
// data three hours old), compared with the Go reference over the raw tier's own export at D29's two
// levels: the writer's recorded imports, and the rollup tier's read-back.

// jittered is one container's ten minutes after t0 at 0.95–1.2 s gaps: realistic magnitudes, a
// CPU reset at sample 240 when reset, a memory limit when limit. It returns the largest gap.
func jittered(rng *rand.Rand, t0 time.Time, reset, limit bool) ([]*messagingv1.ContainerMetrics_Sample, time.Duration, time.Time) {
	var out []*messagingv1.ContainerMetrics_Sample
	var maxGap time.Duration
	var resetAt time.Time
	cpu := uint64(5e9)
	ts := t0.Add(500 * time.Millisecond)
	for i := 0; ts.Before(t0.Add(10 * time.Minute)); i++ {
		cpu += uint64(rng.Int64N(6e8)) //nolint:gosec // G115: positive
		if reset && i == 240 {
			cpu, resetAt = 2e7, ts
		}
		s := &messagingv1.ContainerMetrics_Sample{TimestampUnixNano: ts.UnixNano(), CpuUsageNanosecondsTotal: cpu,
			MemoryUsedBytes: 64<<20 + rng.Uint64N(1<<20), NetworkRxBytesTotal: uint64(i) * 1500, NetworkTxBytesTotal: uint64(i) * 700, OnlineCpus: 2} //nolint:gosec // G115: i ≥ 0
		if limit {
			s.MemoryLimitBytes = 1 << 30
		}
		out = append(out, s)
		gap := time.Duration(950+rng.Int64N(251)) * time.Millisecond
		maxGap = max(maxGap, gap)
		ts = ts.Add(gap)
	}
	return out, maxGap, resetAt
}

// publishMinutes sends the samples as ten one-minute batches; container rename (if ≥ 0) is renamed
// from minute 5.
func publishMinutes(h *harness, host string, t0 time.Time, ids []string, samples [][]*messagingv1.ContainerMetrics_Sample, rename int) {
	for k := range 10 {
		lo, hi := t0.Add(time.Duration(k)*time.Minute).UnixNano(), t0.Add(time.Duration(k+1)*time.Minute).UnixNano()
		b := batchOf(host)
		for c, id := range ids {
			name := "c" + id[:6]
			if c == rename && k >= 5 {
				name += "-renamed"
			}
			p := &messagingv1.ContainerMetrics{ContainerId: id, Identity: &messagingv1.ContainerMetrics_Identity{Name: name, ComposeProject: "p"}}
			for _, s := range samples[c] {
				if s.GetTimestampUnixNano() >= lo && s.GetTimestampUnixNano() < hi {
					p.Samples = append(p.Samples, s)
				}
			}
			b.Containers = append(b.Containers, p)
		}
		h.send(b)
	}
}

// importsOf is id's points among the writer's rollup imports, cut to stamps in (from, to].
func importsOf(imports [][]metricstore.Series, id string, from, to time.Time) [][]metricstore.Series {
	var out [][]metricstore.Series
	for _, im := range imports {
		var cut []metricstore.Series
		for _, s := range im {
			part := s
			part.Samples = nil
			for _, p := range s.Samples {
				if s.Scope.ContainerID == id && p.UnixMilli > from.UnixMilli() && p.UnixMilli <= to.UnixMilli() {
					part.Samples = append(part.Samples, p)
				}
			}
			if len(part.Samples) > 0 {
				cut = append(cut, part)
			}
		}
		if len(cut) > 0 {
			out = append(out, cut)
		}
	}
	return out
}

// compareTiers checks id over (from, to] against the reference over the raw tier's export at D29's
// two levels: the writer's recorded imports at lvlImported, then the rollup tier's read-back at
// lvlStored with every stamp on the R grid. Both need the reference's key set.
func compareTiers(t *testing.T, tiers *metricstoretest.Tiers, c *metricstore.Client, host, id string, from, to time.Time, imported [][]metricstore.Series) {
	t.Helper()
	for _, s := range []*metricstoretest.Store{tiers.Raw, tiers.Rollup} {
		if err := s.ForceFlush(t.Context()); err != nil { // visibility only (gotcha 5)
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
		for _, p := range s.Samples {
			if p.UnixMilli%time.Minute.Milliseconds() != 0 {
				t.Errorf("%s: a rollup point at %d, off the 1m grid", s.Name, p.UnixMilli)
			}
		}
	}
	want := referenceRollup(raw, from.UnixMilli(), to.UnixMilli(), time.Minute.Milliseconds())
	if len(want) == 0 {
		t.Fatalf("container %s: the raw tier holds nothing in range", id[:8])
	}
	checkRollup(t, "container "+id[:8], importsOf(imported, id, from, to), want, lvlImported)
	checkRollup(t, "container "+id[:8], [][]metricstore.Series{rolled}, want, lvlStored)
}

// I1 (AC1, AC2; D15, D29, D-181) — three containers' ten minutes (a CPU reset, a limit, a rename)
// rolled through NATS equal the reference over the raw tier at both levels, one point per window on
// the grid; and rate() at step 60 s agrees across the tiers within the data's largest gap ÷ 60 s.
func TestIntegrationRollupEqualsReference(t *testing.T) {
	tiers, store := rawTier(t)
	h := newHarness(t, nil)
	rec := newRecording(t, tiers)
	h.startRollup(itTuning(), testRollup(), rec, nil)
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	rng := rand.New(rand.NewPCG(11, 3)) //nolint:gosec // G404: deterministic test data
	ids := []string{metricstoretest.RandomHex(32), metricstoretest.RandomHex(32), metricstoretest.RandomHex(32)}
	samples := make([][]*messagingv1.ContainerMetrics_Sample, 3)
	gaps := make([]time.Duration, 3)
	var resetAt time.Time
	for c := range 3 {
		var r time.Time
		samples[c], gaps[c], r = jittered(rng, t0, c == 0, c == 1)
		if c == 0 {
			resetAt = r
		}
	}
	publishMinutes(h, "host_r", t0, ids, samples, 2)
	end := t0.Add(10 * time.Minute)
	await(t, 3*time.Minute, "the watermark past the ten minutes", func() bool { return h.watermark("host_r") >= end.UnixNano() })
	for _, id := range ids {
		compareTiers(t, tiers, store.Client, "host_r", id, t0, end, rec.rollups())
	}

	for c, id := range ids[:2] {
		bound := float64(gaps[c]) / float64(time.Minute)
		q := metricstore.RangeQuery{Func: metricstore.Rate, Name: seriesCPU, Scope: metricstore.Scope{HostID: "host_r", ContainerID: id},
			Window: time.Minute, Start: t0.Add(2 * time.Minute), End: end, Step: time.Minute}
		raw, err1 := store.QueryRange(t.Context(), "it", metricstore.Raw, q)
		rolled, err2 := store.QueryRange(t.Context(), "it", metricstore.Rollup, q)
		if err1 != nil || err2 != nil || len(raw) != 1 || len(rolled) != 1 {
			t.Fatalf("container %d: rate on the tiers: %v, %v, %d and %d series; want one each", c, err1, err2, len(raw), len(rolled))
		}
		at := map[int64]float64{}
		for _, p := range raw[0].Samples {
			at[p.UnixMilli] = p.Value
		}
		compared, worst := 0, 0.0
		for _, p := range rolled[0].Samples {
			w, ok := at[p.UnixMilli]
			if !ok || math.Abs(w) <= 1e-6 || (!resetAt.IsZero() && c == 0 && math.Abs(float64(p.UnixMilli-resetAt.UnixMilli())) < 2*float64(time.Minute.Milliseconds())) {
				continue // absent, flat, or a step holding the reset
			}
			compared++
			rel := math.Abs(p.Value-w) / math.Abs(w)
			worst = max(worst, rel)
			if rel > bound {
				t.Errorf("container %d: rate at %v differs by %.4f%%; want ≤ the largest gap ÷ 60 s = %.4f%%", c, time.UnixMilli(p.UnixMilli), 100*rel, 100*bound)
			}
		}
		if compared < 4 {
			t.Errorf("container %d: %d rate steps compared; want the range's", c, compared)
		}
		t.Logf("container %d: rate continuity worst %.4f%% over %d steps, bound %.4f%% (largest gap %v)", c, 100*worst, compared, 100*bound, gaps[c])
	}
}

// I2 (AC1, AC2, AC3; D7, D29) — a writer crashed after its second step's points reached the rollup
// tier but before its watermark moved: the restarted writer imports nothing at or below the
// published W1 and rewrites the step bit-identically; both runs' imports equal the reference at the
// writer level, and the rollup tier holds one point per window equal to it at the store level. The
// seed is rev 1's, which failed bitwise on read-back: the case D29 exists for.
func TestIntegrationRollupCrashWritesOnce(t *testing.T) {
	tiers, store := rawTier(t)
	h := newHarness(t, nil)
	tn, rc := itTuning(), testRollup()
	rec1 := newRecording(t, tiers)
	run1 := h.startRollup(tn, rc, rec1, nil)
	t0 := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	rng := rand.New(rand.NewPCG(5, 8)) //nolint:gosec // G404: deterministic test data
	id := metricstoretest.RandomHex(32)
	s, _, _ := jittered(rng, t0, false, true)
	publishMinutes(h, "host_r", t0, []string{id}, [][]*messagingv1.ContainerMetrics_Sample{s}, -1)
	w1 := t0.Add(4 * time.Minute)
	await(t, 2*time.Minute, "W1 published", func() bool { return h.watermark("host_r") >= w1.UnixNano() })
	scope := metricstore.Scope{HostID: "host_r", ContainerID: id}
	await(t, 30*time.Second, "the second step's points in the rollup tier", func() bool {
		if err := tiers.Rollup.ForceFlush(t.Context()); err != nil {
			t.Fatal(err)
		}
		got, err := store.Export(t.Context(), metricstore.Rollup, scope, w1.Add(time.Millisecond), w1.Add(4*time.Minute))
		return err == nil && len(got) > 0
	})
	if w := h.watermark("host_r"); w != w1.UnixNano() {
		t.Fatalf("the watermark is %v when the second step's points became visible; want W1 %v (the crash window missed)", time.Unix(0, w), w1)
	}
	run1.crash()

	rec2 := newRecording(t, tiers)
	h.startRollup(tn, rc, rec2, nil)
	h.send(markerBatch("host_r", 9))
	end := t0.Add(8 * time.Minute)
	await(t, 2*time.Minute, "the watermark past t0 + 8m", func() bool { return h.watermark("host_r") >= end.UnixNano() })
	for _, im := range rec2.rollups() {
		for _, sr := range im {
			if sr.Samples[0].UnixMilli <= w1.UnixMilli() {
				t.Errorf("the restarted writer imported %s at %v, at or below W1 %v", sr.Name, time.UnixMilli(sr.Samples[0].UnixMilli), w1)
			}
		}
	}
	if len(importsOf(rec1.rollups(), id, w1, end)) == 0 || len(importsOf(rec2.rollups(), id, w1, end)) == 0 {
		t.Error("the second step was not imported by both runs; want it written before the crash and again after")
	}
	compareTiers(t, tiers, store.Client, "host_r", id, t0, end, append(rec1.rollups(), rec2.rollups()...))
}
