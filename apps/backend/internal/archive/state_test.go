package archive

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// docs records every state document published, per host, with when it arrived.
type docs struct {
	mu  sync.Mutex
	got map[string][]*messagingv1.ArchiveState
	at  map[string][]time.Time
}

func (h *harness) watchDocs() *docs {
	d := &docs{got: map[string][]*messagingv1.ArchiveState{}, at: map[string][]time.Time{}}
	sub, err := h.admin.Subscribe(subjects.ArchiveStateAll, func(m *nats.Msg) {
		var st messagingv1.ArchiveState
		if proto.Unmarshal(m.Data, &st) == nil {
			d.mu.Lock()
			d.got[st.GetHostId()] = append(d.got[st.GetHostId()], &st)
			d.at[st.GetHostId()] = append(d.at[st.GetHostId()], time.Now())
			d.mu.Unlock()
		}
	})
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = sub.Unsubscribe() })
	return d
}

func (d *docs) last(host string) *messagingv1.ArchiveState {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := len(d.got[host]); n > 0 {
		return d.got[host][n-1]
	}
	return nil
}

func recordOf(st *messagingv1.ArchiveState, container string) *messagingv1.ArchiveState_ContainerRecord {
	for _, r := range st.GetContainers() {
		if r.GetContainerId() == container {
			return r
		}
	}
	return nil
}

// seedDocument writes a host's document as a previous run left it.
func (h *harness) seedDocument(st *messagingv1.ArchiveState) {
	h.t.Helper()
	key, err := subjects.ArchiveStateSubject(st.GetHostId())
	if err != nil {
		h.t.Fatal(err)
	}
	h.publish(key, st)
}

// U9 (AC6; A08 D4, D19) — a removal time appears only in a document published after the
// container's earlier lines were acked; a later marker never moves it, also across a restart
// (the stored document is read first); a marker for an unknown container is acked and counted.
func TestRemovalMarkers(t *testing.T) {
	h, store := newHarness(t, nil), newFakeStore()
	d := h.watchDocs()
	h.seedDocument(&messagingv1.ArchiveState{SchemaVersion: 1, HostId: "host_b", Containers: []*messagingv1.ArchiveState_ContainerRecord{
		{ContainerId: cid(2), FirstArchivedUnixNano: 10, LastArchivedUnixNano: 20, RemovedUnixNano: 50,
			Stdout: &messagingv1.ArchiveState_Cursor{TimestampUnixNano: 20}}}})
	r := h.start(testConfig(), store, nil)
	lines := entries(100, 3, stdout)
	h.send(batch("host_a", cid(1), lines))
	h.send(marker("host_a", cid(1), 1000))
	h.send(marker("host_a", cid(1), 2000))
	h.send(marker("host_a", cid(9), 3000))
	h.send(marker("host_b", cid(2), 70))
	await(t, 10*time.Second, "every marker acked", func() bool {
		return h.consumerInfo().NumAckPending == 0 && d.last("host_b") != nil && recordOf(d.last("host_a"), cid(1)).GetRemovedUnixNano() != 0
	})
	d.mu.Lock()
	for _, st := range d.got["host_a"] {
		if rec := recordOf(st, cid(1)); rec.GetRemovedUnixNano() != 0 && rec.GetStdout().GetTimestampUnixNano() != 102 {
			t.Errorf("a document with the removal time has stdout cursor %v; want the lines acked first (102)", rec.GetStdout())
		}
	}
	d.mu.Unlock()
	if got := recordOf(d.last("host_a"), cid(1)).GetRemovedUnixNano(); got != 1000 {
		t.Errorf("removed_unix_nano %d; want the first marker's 1000", got)
	}
	if recordOf(d.last("host_a"), cid(9)) != nil || r.m.RejectedTotal.With("host_a", ReasonUnknownContainer).Value() != 1 {
		t.Errorf("unknown container: record %v, counted %d; want no record and 1", recordOf(d.last("host_a"), cid(9)),
			r.m.RejectedTotal.With("host_a", ReasonUnknownContainer).Value())
	}
	if rec := recordOf(d.last("host_b"), cid(2)); rec.GetRemovedUnixNano() != 50 || rec.GetFirstArchivedUnixNano() != 10 {
		t.Errorf("after a restart: %v; want the stored removal 50 and first_archived 10 kept", rec)
	}
}

// U10 (AC6; D4, D17) — the stored document's unseen and removed records survive the merge; a
// dirty document is published at most once per StateInterval; over its bound, removed records
// are trimmed first with one Warn; a bucket refusal is counted and published once room is made.
func TestStateDocument(t *testing.T) {
	t.Run("merge_and_interval", func(t *testing.T) {
		h, store := newHarness(t, nil), newFakeStore()
		d := h.watchDocs()
		h.seedDocument(&messagingv1.ArchiveState{SchemaVersion: 1, HostId: "host_a", Containers: []*messagingv1.ArchiveState_ContainerRecord{
			{ContainerId: cid(1), FirstArchivedUnixNano: 5, LastArchivedUnixNano: 6},
			{ContainerId: cid(2), FirstArchivedUnixNano: 7, LastArchivedUnixNano: 8, RemovedUnixNano: 9}}})
		cfg := testConfig()
		cfg.StateInterval = 400 * time.Millisecond
		r := h.start(cfg, store, nil)
		for i := range 20 {
			h.send(batch("host_a", cid(3), entries(int64(1000+i*10), 2, stdout)))
			time.Sleep(50 * time.Millisecond)
		}
		await(t, 10*time.Second, "all acked and published", func() bool {
			return r.settled("host_a") == 40 && recordOf(d.last("host_a"), cid(3)).GetLastArchivedUnixNano() == 1191
		})
		st := d.last("host_a")
		if recordOf(st, cid(1)).GetFirstArchivedUnixNano() != 5 || recordOf(st, cid(2)).GetRemovedUnixNano() != 9 || len(st.GetContainers()) != 3 {
			t.Errorf("merged document %v; want the unseen and removed records kept", st)
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		at := d.at["host_a"][1:] // [0] is the seed
		for i := 1; i < len(at); i++ {
			if gap := at[i].Sub(at[i-1]); gap < cfg.StateInterval-50*time.Millisecond {
				t.Errorf("publishes %d and %d only %v apart; want at least %v", i-1, i, gap, cfg.StateInterval)
			}
		}
	})
	t.Run("trim_removed_first", func(t *testing.T) {
		h, store := newHarness(t, nil), newFakeStore()
		d := h.watchDocs()
		seed := &messagingv1.ArchiveState{SchemaVersion: 1, HostId: "host_a"}
		for i := range 10 {
			seed.Containers = append(seed.Containers, &messagingv1.ArchiveState_ContainerRecord{ContainerId: cid(100 + i), RemovedUnixNano: int64(1 + i)},
				&messagingv1.ArchiveState_ContainerRecord{ContainerId: cid(200 + i), LastArchivedUnixNano: int64(1 + i)})
		}
		h.seedDocument(seed)
		one, _ := proto.Marshal(&messagingv1.ArchiveState_ContainerRecord{ContainerId: cid(1), LastArchivedUnixNano: 1})
		r := h.start(testConfig(), store, func(a *Archiver) { a.docBytes = 14*(len(one)+2) + 32 })
		h.send(batch("host_a", cid(1), entries(1000, 2, stdout)))
		h.send(batch("host_a", cid(2), entries(2000, 2, stdout)))
		await(t, 10*time.Second, "the trimmed document", func() bool {
			return r.settled("host_a") == 4 && recordOf(d.last("host_a"), cid(2)) != nil
		})
		st := d.last("host_a")
		for i := range 10 {
			if recordOf(st, cid(200+i)) == nil {
				t.Errorf("live record %d trimmed while removed ones remain", i)
			}
		}
		if recordOf(st, cid(100)) != nil || recordOf(st, cid(109)) == nil {
			t.Errorf("removed records kept: oldest %v, newest %v; want the oldest removal trimmed first", recordOf(st, cid(100)) != nil, recordOf(st, cid(109)) != nil)
		}
		if n := r.log.count("records trimmed"); n != 1 {
			t.Errorf("%d trim warnings; want 1 per minute", n)
		}
	})
	t.Run("bucket_refusal_retried", func(t *testing.T) {
		h := newHarness(t, func(c *natsjs.StreamConfig) {
			if c.Name == "KV_OBS_ARCHIVE_STATE" {
				c.MaxBytes = 64
			}
		})
		store, d := newFakeStore(), h.watchDocs()
		r := h.start(testConfig(), store, nil)
		h.send(batch("host_a", cid(1), entries(1000, 2, stdout)))
		await(t, 10*time.Second, "a refused publish", func() bool { return r.m.StoreErrorsTotal.With("state").Value() > 0 })
		cfg := committedStream(t, "KV_OBS_ARCHIVE_STATE")
		if _, err := h.js.UpdateStream(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
		await(t, 10*time.Second, "the document once room is made", func() bool { return recordOf(d.last("host_a"), cid(1)) != nil })
	})
}
