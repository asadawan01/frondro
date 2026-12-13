//go:build integration

package main

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstoretest"
)

// mergeRecorder is the real deleter with each ForceMerge's tier and month recorded.
type mergeRecorder struct {
	metricstore.Deleter
	mu     sync.Mutex
	merges []string // "<tier> <YYYY_MM>"
}

func (r *mergeRecorder) ForceMerge(ctx context.Context, tier metricstore.Tier, month time.Time) error {
	err := r.Deleter.ForceMerge(ctx, tier, month)
	prefix, _ := metricstore.PartitionPrefix(month)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.merges = append(r.merges, tier.String()+" "+prefix)
	return err
}

func (r *mergeRecorder) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.merges)
}

// I1 (spec L2-M1-B04 §10; AC1, AC2; D5, D10, D20) — on both pinned tiers, with the real deleter and
// r = 1h: a removed container past r whose last window is final disappears from both tiers, both
// rollup months its data spans are force-merged and no raw month is, its record is dropped, and
// nothing fails; a live container keeps its series.
func TestIntegrationCleanupRetention(t *testing.T) {
	tiers, store := rawTier(t)
	cfg, err := metricstore.FromEnv(tiers.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	real, err := metricstore.NewDeleter(cfg, tiers.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	rec := &mergeRecorder{Deleter: real}
	now := time.Now()
	ids := []string{metricstoretest.RandomHex(32), metricstoretest.RandomHex(32)} // A removed, B live
	// Raw data ≥ 5 min old and minute-aligned (B01 gotchas 1, 8).
	rawAt := now.Add(-2*time.Hour - 5*time.Minute).Truncate(time.Minute)
	rolls := []time.Time{now.Add(-40 * 24 * time.Hour).Truncate(time.Minute), now.Add(-5 * 24 * time.Hour).Truncate(time.Minute)}
	series := func(id string, at ...time.Time) []metricstore.Series {
		s := metricstore.Series{Name: rollupCPU, Scope: metricstore.Scope{HostID: "host_c", ContainerID: id}}
		for i, ts := range at {
			s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: ts.UnixMilli(), Value: float64(i + 1)})
		}
		return []metricstore.Series{s}
	}
	for _, id := range ids {
		if err := store.Client.Import(t.Context(), metricstore.Raw, series(id, rawAt, rawAt.Add(time.Minute), rawAt.Add(2*time.Minute))); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range [][]metricstore.Series{series(ids[0], rolls...), series(ids[1], rolls[1])} {
		if err := store.Client.Import(t.Context(), metricstore.Rollup, s); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []*metricstoretest.Store{tiers.Raw, tiers.Rollup} {
		if err := s.ForceFlush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	lastSeen := rawAt.Add(2 * time.Minute)
	h := newHarness(t, nil)
	h.seed("host_c", stateWith("host_c", now.Add(-time.Hour).Truncate(time.Minute),
		&record{ContainerId: ids[0], LastSeenUnixNano: lastSeen.UnixNano(), RemovedUnixNano: lastSeen.Add(30 * time.Second).UnixNano()},
		&record{ContainerId: ids[1], LastSeenUnixNano: lastSeen.UnixNano()}))
	run := h.startClean(itTuning(), idleRollup(), cleanupConfig{RemovedRetention: time.Hour}, store, rec, nil)
	b := batchOf("host_c", partOf(1, now.Add(-30*time.Second), 2))
	b.Containers[0].ContainerId = ids[1]
	h.send(b)

	months := []string{}
	for _, m := range rolls {
		p, _ := metricstore.PartitionPrefix(m)
		months = append(months, "rollup "+p)
	}
	await(t, 30*time.Second, "A deleted, both its rollup months merged and its record dropped", func() bool {
		merged := rec.seen()
		return run.m.CleanupDeletedTotal.With("host_c", reasonRetention).Value() == 1 &&
			slices.Contains(merged, months[0]) && slices.Contains(merged, months[1]) &&
			!slices.Contains(recordIDs(h.stateOf("host_c")), ids[0])
	})
	for _, m := range rec.seen() {
		if m[:4] == "raw " {
			t.Errorf("a raw-tier merge %q; want the rollup tier only (D10)", m)
		}
	}
	for _, reason := range []string{errUnavailable, errAuth, errBusy, errTimeout, errRefused} {
		if n := run.m.CleanupErrorsTotal.With(reason).Value(); n != 0 {
			t.Errorf("cleanup_errors{%s} %d; want 0", reason, n)
		}
	}
	for i, id := range ids {
		scope := metricstore.Scope{HostID: "host_c", ContainerID: id}
		raw, err1 := store.Export(t.Context(), metricstore.Raw, scope, now.Add(-24*time.Hour), now)
		rolled, err2 := store.Export(t.Context(), metricstore.Rollup, scope, now.Add(-60*24*time.Hour), now)
		if err1 != nil || err2 != nil {
			t.Fatal(err1, err2)
		}
		if gone := len(raw) == 0 && len(rolled) == 0; gone != (i == 0) {
			t.Errorf("container %c: %d raw and %d rollup series; want A gone from both tiers and B kept", 'A'+i, len(raw), len(rolled))
		}
	}
}
