package archive

import (
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// U3 (AC1, AC2; D2; card test 3) — the archiver crashes after writing some batches and before
// acking any; batch N+1 is published while it is down. On restart the fence holds the first pull,
// so the redelivered batches are written (or recognised as stored) before N+1: every key is
// posted exactly once and in order. No state document observed ever runs ahead of the store.
func TestRestartAfterACrashBetweenWriteAndAck(t *testing.T) {
	h, store := newHarness(t, nil), newFakeStore()
	mk := markKey{cid(1), "stdout"}
	var mu sync.Mutex
	var ahead []string
	sub, err := h.admin.Subscribe(subjects.ArchiveStateAll, func(m *nats.Msg) {
		var st messagingv1.ArchiveState
		if proto.Unmarshal(m.Data, &st) != nil {
			return
		}
		newest, ok := store.storedNewest("host_a", mk)
		for _, r := range st.GetContainers() {
			c := r.GetStdout()
			if c != nil && (!ok || keyLess(newest, logstore.Key{TimeUnixNano: c.GetTimestampUnixNano(), Ord: logstore.OrdOf(c.GetOrdinal(), 0)})) {
				mu.Lock()
				ahead = append(ahead, r.GetContainerId())
				mu.Unlock()
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Unsubscribe() }()

	cfg := testConfig()
	cfg.FlushBytes = 1 // one batch per write
	cfg.DurableWait = 2 * time.Second
	writes := 0
	store.onWrite = func(string) { // the fourth write never returns before the crash
		if writes++; writes == 4 {
			store.gates["host_a"] = make(chan struct{})
		}
	}
	var all []*messagingv1.ArchiveLogEntry
	first := h.start(cfg, store, nil)
	for i := range 10 {
		es := entries(int64(1000+i*10), 3, stdout)
		all = append(all, es...)
		h.send(batch("host_a", cid(1), es))
	}
	await(t, 5*time.Second, "four writes", func() bool { return len(store.postedKeys("host_a", mk)) == 12 })
	first.crash()
	if n := h.consumerInfo().NumAckPending; n != 10 {
		t.Fatalf("%d pending after the crash; want all 10 unacked", n)
	}
	store.set(func(f *fakeStore) { f.onWrite = nil; delete(f.gates, "host_a") })
	nPlus1 := entries(5000, 3, stdout)
	h.send(batch("host_a", cid(1), nPlus1))

	r := h.start(cfg, store, nil)
	if ok, checks := r.a.Ready(); ok || checks["consumer"] != checkStarting {
		t.Errorf("during the fence: ready %v, %v; want the consumer starting", ok, checks)
	}
	await(t, 20*time.Second, "all 11 acked", func() bool { return r.settled("host_a") == 33 })
	exactlyOnceInOrder(t, "posted", store.postedKeys("host_a", mk), keysOf(append(all, nPlus1...)))
	await(t, 5*time.Second, "the last document", func() bool { return !r.a.snapshotLanes()[0].doc.dirty })
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(ahead) > 0 {
		t.Errorf("%d state documents named a cursor beyond the store's newest", len(ahead))
	}
}
