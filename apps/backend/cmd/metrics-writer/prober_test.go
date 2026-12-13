package main

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	"github.com/asadawan01/frondro/packages/metrics"
)

// U14 (AC5, AC8; D13, B01 H1) — the raw tier's ignored-sample counters become too_old/too_new by
// delta, re-baselined without counting on a restart or a counter that went down; a new epoch is
// counted restarted once; the client's auth retries are exported by delta; and a waiter for
// "started at or after t" is answered only by such a probe.
func TestProberAccounting(t *testing.T) {
	store := metricstorefake.New()
	m := metrics.NewMetricsWriter()
	clock := time.Unix(1_795_000_000, 0)
	p := newProber(store, metricstore.Raw, testTuning(), func() time.Time { return clock }, m, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	probe := func(epoch int64, small, big, retries uint64) {
		store.SetUsage(metricstore.Raw, metricstore.Usage{StartUnix: epoch, IgnoredSmallTimestamp: small, IgnoredBigTimestamp: big})
		store.SetAuthRetries(retries)
		p.probe(t.Context())
	}
	check := func(step string, old, nw, restarted, retries uint64) {
		t.Helper()
		got := [4]uint64{m.SamplesDroppedTotal.With(dropTooOld).Value(), m.SamplesDroppedTotal.With(dropTooNew).Value(),
			m.StoreErrorsTotal.With(errRestarted).Value(), m.StoreAuthRetriesTotal.Value()}
		if got != [4]uint64{old, nw, restarted, retries} {
			t.Errorf("%s: too_old, too_new, restarted, auth retries = %v; want %v", step, got, [4]uint64{old, nw, restarted, retries})
		}
	}
	probe(100, 0, 0, 0)
	check("baseline", 0, 0, 0, 0)
	probe(100, 3, 1, 2)
	check("deltas", 3, 1, 0, 2)
	probe(200, 1, 0, 5)
	check("a restart re-baselines", 3, 1, 1, 5)
	probe(200, 0, 0, 5)
	check("a lower counter re-baselines", 3, 1, 1, 5)
	probe(200, 2, 0, 5)
	check("counting from the new baseline", 5, 1, 1, 5)

	ch := make(chan probeResult, 1)
	p.request(clock.Add(time.Second), ch)
	p.probe(t.Context())
	select {
	case r := <-ch:
		t.Fatalf("answered by a probe that started at %v, before the requested time", r.started)
	default:
	}
	clock = clock.Add(time.Second)
	p.probe(t.Context())
	select {
	case r := <-ch:
		if !r.ok() || !r.started.Equal(clock) || r.epoch != 200 {
			t.Errorf("waiter answered with %+v; want the probe started at %v", r, clock)
		}
	default:
		t.Fatal("a qualifying probe did not answer the waiter")
	}
}
