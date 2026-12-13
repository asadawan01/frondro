package main

import (
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/subjects"
)

// U5 (AC1 spoof, AC3, AC6; D22; invariant 8) — a payload naming another host, an undecodable
// payload, a malformed batch and a host past the lane bound are each terminated at once, counted
// under the subject's host and reason, and never imported; a valid batch beside them is acked.
func TestAdmissionTerminatesAndCounts(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore(1000)
	tn := testTuning()
	tn.MaxHosts = 1
	r := h.start(tn, store, nil)
	r.awaitProbe(t)
	t0 := time.Now().Add(-time.Minute)
	h.send(batchOf("host_a", partOf(1, t0, 2)))
	await(t, 5*time.Second, "host_a's valid batch imported", func() bool { return len(store.importsOf("host_a")) == 1 })

	h.publishOn("host_a", batchOf("host_b", partOf(2, t0, 2)))
	subj, _ := subjects.MetricsStats("host_a")
	h.publishRaw(subj, []byte("\xff"))
	bad := batchOf("host_a", partOf(3, t0, 2))
	bad.SchemaVersion = 2
	h.send(bad)
	h.send(batchOf("host_b", partOf(4, t0, 2)))
	for _, c := range []struct {
		host   string
		reason admission.Reason
	}{
		{"host_a", admission.ReasonHostMismatch}, {"host_a", ReasonUndecodable},
		{"host_a", ReasonMalformedBatch}, {"host_b", ReasonHostLimit},
	} {
		await(t, 5*time.Second, string(c.reason)+" counted", func() bool {
			return r.m.BatchesRejectedTotal.With(c.host, string(c.reason)).Value() == 1
		})
	}
	await(t, 5*time.Second, "the valid batch acked", func() bool { return r.written("host_a") == 1 })
	time.Sleep(tn.AckWait + 500*time.Millisecond)
	if info := h.consumerInfo(); info.NumAckPending != 0 || info.NumRedelivered != 0 {
		t.Errorf("ack pending %d, redelivered %d; want every rejection settled at once", info.NumAckPending, info.NumRedelivered)
	}
	for _, c := range store.Calls() {
		for _, s := range c.Series {
			if s.Scope != (metricstore.Scope{HostID: "host_a", ContainerID: cid(1)}) {
				t.Errorf("a rejected batch reached the store: %+v", s.Scope)
			}
		}
	}
}

// U10 (AC5; D4) — batches OBS_METRICS discarded while the writer was down are counted exactly,
// once their horizon passes, from the gap in first-delivery sequences; without a discard none is.
func TestLossFromSequenceGaps(t *testing.T) {
	for _, c := range []struct {
		name      string
		perSubj   int64
		wantLost  uint64
		wantAcked uint64
	}{{"trimmed", 3, 3, 3}, {"control", 0, 0, 6}} {
		h := newHarness(t, func(name string, s *natsjs.StreamConfig) {
			if name == StreamMetrics && c.perSubj > 0 {
				s.MaxMsgsPerSubject = c.perSubj
			}
		})
		tn := testTuning()
		first := h.start(tn, newFakeStore(1000), nil) // the durable exists before the discard (gotcha 3)
		_ = first.w.Stop(t.Context())
		t0 := time.Now().Add(-time.Minute)
		for i := range 6 {
			h.send(batchOf("host_a", partOf(1, t0.Add(time.Duration(i)*time.Second), 1)))
		}
		r := h.start(tn, newFakeStore(1000), nil)
		await(t, 5*time.Second, c.name+": the stream's batches acked", func() bool { return r.written("host_a") == c.wantAcked })
		time.Sleep(tn.AckWait + tn.LossMargin + 3*tn.InfoInterval)
		if got := r.m.BatchesDroppedTotal.Value(); got != c.wantLost || r.written("host_a") != c.wantAcked {
			t.Errorf("%s: batches_dropped %d, written %d; want %d and %d", c.name, got, r.written("host_a"), c.wantLost, c.wantAcked)
		}
	}
}

// U11 (AC5; D4) — start-pending batches the stream removes before the next writer redelivers
// them are counted exactly at its horizon; the rest are written; a restart that removes nothing
// counts none.
func TestLossOfStartPending(t *testing.T) {
	for _, c := range []struct {
		name            string
		extra, wantLost uint64
	}{{"removed", 2, 2}, {"control", 0, 0}} {
		h := newHarness(t, func(name string, s *natsjs.StreamConfig) {
			if name == StreamMetrics {
				s.MaxMsgsPerSubject = 5
			}
		})
		tn := testTuning()
		down := newFakeStore(1000)
		down.failOps(metricstore.ErrUnavailable, "import")
		a := h.start(tn, down, nil)
		t0 := time.Now().Add(-time.Minute)
		for i := range 5 {
			h.send(batchOf("host_a", partOf(1, t0.Add(time.Duration(i)*time.Second), 1)))
		}
		await(t, 5*time.Second, c.name+": five batches pending on A", func() bool { return h.consumerInfo().NumAckPending == 5 })
		a.crash()
		b := h.start(tn, newFakeStore(1000), nil)
		for i := range c.extra {
			h.send(batchOf("host_a", partOf(1, t0.Add(time.Duration(10+i)*time.Second), 1)))
		}
		want := 5 - c.wantLost + c.extra
		await(t, 3*tn.AckWait+5*time.Second, c.name+": the survivors written", func() bool { return b.written("host_a") == want })
		time.Sleep(tn.AckWait + tn.LossMargin + 3*tn.InfoInterval)
		if got := b.m.BatchesDroppedTotal.Value(); got != c.wantLost || b.written("host_a") != want {
			t.Errorf("%s: batches_dropped %d, written %d; want %d and %d", c.name, got, b.written("host_a"), c.wantLost, want)
		}
	}
}
