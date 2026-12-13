package main

import (
	"context"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// U12 (AC6, AC7; D12, D14, D15) — the document keeps maxima (a redelivered older batch lowers
// nothing and moves no gen), resolution_ms follows the newest sample, a marker for an unknown
// container is recorded and survives later samples, a refused item records only markers, B03's
// watermark survives encode unchanged, and the 4096 bound evicts in D15's three tiers, counted;
// a full 4096-record document stays under 512 KiB.
func TestStateDocumentApply(t *testing.T) {
	d := newDocument("host_a", 4096)
	d.load(&messagingv1.MetricsState{SchemaVersion: 1, HostId: "host_a", RollupWatermarkUnixNano: -7_123_456_789_012})
	d.apply([]part{{containerID: cid(1), newestNs: 300}}, 300, 5000)
	g := d.gen
	d.apply([]part{{containerID: cid(1), newestNs: 100}}, 100, 1000)
	if d.gen != g || d.records[cid(1)].GetLastSeenUnixNano() != 300 || d.newestSampleNs != 300 || d.resolutionMs != 5000 {
		t.Errorf("an older redelivery changed the document: gen %d→%d, %+v, newest %d, resolution %d", g, d.gen, d.records[cid(1)], d.newestSampleNs, d.resolutionMs)
	}
	d.apply([]part{{containerID: cid(1), newestNs: 400}}, 400, 2000)
	if d.resolutionMs != 2000 || d.newestSampleNs != 400 {
		t.Errorf("resolution %d, newest %d; want the newest batch's 2000 at 400", d.resolutionMs, d.newestSampleNs)
	}
	d.apply([]part{{containerID: cid(2), removedNs: 900}}, 0, 1000)
	d.apply([]part{{containerID: cid(2), newestNs: 800}, {containerID: cid(2), removedNs: 950}}, 800, 1000)
	if r := d.records[cid(2)]; r.GetRemovedUnixNano() != 900 || r.GetLastSeenUnixNano() != 800 {
		t.Errorf("unknown container's marker then samples: %+v; want removed 900 kept, last_seen 800", r)
	}
	d.apply(markersOnly([]part{{containerID: cid(3), newestNs: 999}, {containerID: cid(4), removedNs: 700}}), 0, 1000)
	if _, ok := d.records[cid(3)]; ok || d.records[cid(4)].GetRemovedUnixNano() != 700 || d.newestSampleNs != 800 {
		t.Errorf("a refused item recorded more than its markers: %v, newest %d", d.records, d.newestSampleNs)
	}
	data, err := d.encode(time.Now())
	var st messagingv1.MetricsState
	if err != nil || proto.Unmarshal(data, &st) != nil || st.GetRollupWatermarkUnixNano() != -7_123_456_789_012 || st.GetHostId() != "host_a" || len(st.GetContainers()) != 3 {
		t.Errorf("encoded document %+v, %v; want the loaded watermark and three records", &st, err)
	}

	e := newDocument("host_a", 4)
	e.loaded = true
	e.apply([]part{{containerID: cid(10), newestNs: 10}, {containerID: cid(20), newestNs: 20}, {containerID: cid(11), newestNs: 5},
		{containerID: cid(11), removedNs: 50}, {containerID: cid(12), removedNs: 40}}, 20, 1000)
	for _, step := range []struct {
		add  part
		gone string
	}{
		{part{containerID: cid(30), newestNs: 30}, cid(12)}, // removed, never sampled
		{part{containerID: cid(40), newestNs: 40}, cid(11)}, // removed
		{part{containerID: cid(50), newestNs: 50}, cid(10)}, // live, oldest last_seen
	} {
		if n, _ := e.apply([]part{step.add}, step.add.newestNs, 1000); n != 1 {
			t.Errorf("adding %s evicted %d; want 1", step.add.containerID[60:], n)
		}
		if _, ok := e.records[step.gone]; ok || len(e.records) != 4 {
			t.Errorf("adding %s: %s survives (%d records); want it evicted in D15's order", step.add.containerID[60:], step.gone[60:], len(e.records))
		}
	}

	full := newDocument("host_with_a_rather_long_identifier_0123456789", 4096)
	full.loaded = true
	var parts []part
	for i := range 4096 {
		parts = append(parts, part{containerID: cid(1 << 40 * (i + 1)), newestNs: 1<<62 + int64(i), removedNs: 1<<62 + int64(i)})
	}
	full.apply(parts, 1<<62, 60000)
	full.rollupWatermarkNs = 1 << 62
	if data, err := full.encode(time.Now()); err != nil || len(data) > 512<<10 || proto.Unmarshal(data, &st) != nil || len(st.GetContainers()) != 4096 {
		t.Errorf("a 4096-record document: %d bytes, %v; want it decoding under 512 KiB", len(data), err)
	}
}

// L2-M1-B04 U6 (AC3; D7, D8) — an eviction at the bound is untracked only when the victim is a
// removed container with stored series; drop bumps gen once and is false for an absent record.
func TestStateEvictionUntrackedAndDrop(t *testing.T) {
	d := newDocument("host_a", 2)
	d.loaded = true
	d.apply([]part{{containerID: cid(1), newestNs: 10}, {containerID: cid(2), removedNs: 50}}, 10, 1000)
	if n, u := d.apply([]part{{containerID: cid(3), newestNs: 30}}, 30, 1000); n != 1 || u != 0 {
		t.Errorf("evicting a removed, never-sampled record: evicted %d, untracked %d; want 1, 0", n, u)
	}
	d.apply([]part{{containerID: cid(3), removedNs: 60}}, 0, 1000)
	if n, u := d.apply([]part{{containerID: cid(4), newestNs: 40}}, 40, 1000); n != 1 || u != 1 || d.records[cid(3)] != nil {
		t.Errorf("evicting a removed, sampled record: evicted %d, untracked %d, %v left; want 1, 1, it gone", n, u, d.records)
	}
	g := d.gen
	if !d.drop(cid(4)) || d.gen != g+1 || d.drop(cid(4)) || d.gen != g+1 {
		t.Errorf("drop: gen %d→%d, %v left; want one bump and false for the absent record", g, d.gen, d.records)
	}
}

// U13 (AC2, AC7; D3, P01 H3) — the document is read once by the direct get (404 → empty; an
// unusable one replaced and counted) and B03's watermark survives the writer's publish; batches
// coalesce into at most two publishes per StateInterval and settle only after one; a refused
// publish (10077) holds the acks, is counted, and recovers when the bucket has room.
func TestStatePublishGatesSettle(t *testing.T) {
	h := newHarness(t, nil)
	t0 := time.Now().Add(-time.Minute)
	pre := func(host string, st *messagingv1.MetricsState) {
		data, _ := proto.Marshal(st)
		key, _ := subjects.MetricsStateSubject(host)
		h.publishRaw(key, data)
	}
	pre("host_a", &messagingv1.MetricsState{SchemaVersion: 1, HostId: "host_a", RollupWatermarkUnixNano: 123_456_789,
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: cid(99), LastSeenUnixNano: 5}}})
	pre("host_b", &messagingv1.MetricsState{SchemaVersion: 1, HostId: "host_x"})
	tn := testTuning()
	tn.StateInterval = time.Second
	store := newFakeStore(1000)
	r := h.start(tn, store, nil)
	r.awaitProbe(t)

	kv, _ := subjects.MetricsStateSubject("host_c")
	pubs, err := h.admin.SubscribeSync(kv)
	if err != nil {
		t.Fatal(err)
	}
	h.send(batchOf("host_a", partOf(1, t0, 2)))
	h.send(batchOf("host_b", partOf(2, t0, 2)))
	h.send(batchOf("host_c", partOf(3, t0, 1)))
	await(t, 5*time.Second, "the first three acks", func() bool {
		return r.written("host_a") == 1 && r.written("host_b") == 1 && r.written("host_c") == 1
	})
	if st := h.stateOf("host_a"); st.GetRollupWatermarkUnixNano() != 123_456_789 || len(st.GetContainers()) != 2 {
		t.Errorf("host_a's document after the publish: %+v; want the loaded watermark and both records", st)
	}
	if st := h.stateOf("host_b"); st.GetHostId() != "host_b" || r.m.StoreErrorsTotal.With(errState).Value() != 1 {
		t.Errorf("host_b's unusable document: replaced by %+v, store_errors{state} %d; want replaced and 1", st, r.m.StoreErrorsTotal.With(errState).Value())
	}
	if _, err := pubs.NextMsg(time.Second); err != nil {
		t.Fatalf("host_c's first publish: %v", err)
	}
	for i := range 20 {
		h.send(batchOf("host_c", partOf(3, t0.Add(time.Duration(i+1)*time.Second), 1)))
	}
	await(t, 5*time.Second, "20 acks behind coalesced publishes", func() bool { return r.written("host_c") == 21 })
	if n, _, _ := pubs.Pending(); n > 2 {
		t.Errorf("%d publishes for 20 batches inside one StateInterval; want at most 2", n)
	}
	if info := h.consumerInfo(); info.NumAckPending != 0 {
		t.Errorf("ack pending %d after the publish; want 0", info.NumAckPending)
	}

	full := newHarness(t, func(name string, c *natsjs.StreamConfig) {
		if name == "KV_OBS_METRICS_STATE" {
			c.MaxBytes = 64
		}
	})
	fr := full.start(testTuning(), newFakeStore(1000), nil)
	fr.awaitProbe(t)
	full.send(batchOf("host_a", partOf(1, t0, 2)))
	await(t, 5*time.Second, "a refused publish counted", func() bool { return fr.m.StoreErrorsTotal.With(errState).Value() >= 2 })
	if fr.written("host_a") != 0 || full.consumerInfo().NumAckPending != 1 {
		t.Errorf("written %d, ack pending %d while the bucket refuses; want 0 and 1", fr.written("host_a"), full.consumerInfo().NumAckPending)
	}
	cfg := committedStream(t, "KV_OBS_METRICS_STATE")
	if _, err := full.js.UpdateStream(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	await(t, 5*time.Second, "the ack once the bucket has room", func() bool { return fr.written("host_a") == 1 })
}
