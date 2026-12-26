package archive

import (
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const stdout = messagingv1.LogEntry_STREAM_STDOUT

// U4 (AC1, AC4; invariant 9; card test 4) — while host A's store writes are held shut with 400
// batches behind them, host B's 20 are written and acked; once A's gate opens, A's are written
// exactly once and in order. The window (2048) is never the limit: no lane, buffer, mark, timer
// or write is shared.
func TestFloodedHostDoesNotStallAnother(t *testing.T) {
	h := newHarness(t, nil)
	store := newFakeStore()
	store.shut("host_a")
	r := h.start(testConfig(), store, nil)
	var aKeys, bKeys []*messagingv1.ArchiveLogEntry
	for i := range 400 {
		es := entries(int64(1_000_000+i*10), 3, stdout)
		aKeys = append(aKeys, es...)
		h.send(batch("host_a", cid(1), es))
	}
	await(t, 10*time.Second, "host A's first write to reach the shut gate", func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return len(store.ops) > 0
	})
	for i := range 20 {
		es := entries(int64(2_000_000+i*10), 3, stdout)
		bKeys = append(bKeys, es...)
		h.send(batch("host_b", cid(2), es))
	}
	await(t, 10*time.Second, "host B's 20 batches acked while A is shut", func() bool {
		return r.m.LinesWrittenTotal.With("host_b").Value() == 60
	})
	if n := r.m.LinesWrittenTotal.With("host_a").Value(); n != 0 {
		t.Fatalf("host A had %d lines acked through a shut gate", n)
	}
	exactlyOnceInOrder(t, "host B", store.postedKeys("host_b", markKey{cid(2), "stdout"}), keysOf(bKeys))

	store.open("host_a")
	await(t, 20*time.Second, "host A's 400 batches acked", func() bool {
		return r.m.LinesWrittenTotal.With("host_a").Value() == 1200
	})
	exactlyOnceInOrder(t, "host A", store.postedKeys("host_a", markKey{cid(1), "stdout"}), keysOf(aKeys))
	// The writer counts a batch when it sends the ack; the server takes it a moment later.
	await(t, 10*time.Second, "the server to take every ack", func() bool { return h.consumerInfo().NumAckPending == 0 })
	if info := h.consumerInfo(); info.NumAckPending != 0 || info.NumRedelivered != 0 {
		t.Errorf("consumer: %d pending, %d redelivered; want 0 and 0", info.NumAckPending, info.NumRedelivered)
	}
}

// U2 (AC2; card test 2) — three containers × 20 batches through a store outage of 3 × AckWait:
// fully down, writes refused as a read-only store's 429, or one body stored and an error
// returned. Nothing is acked during the outage and nothing redelivers (InProgress); afterwards
// every key is posted exactly once, in key order.
func TestStoreOutageHoldsThenWritesInOrder(t *testing.T) {
	cfg := testConfig()
	cfg.AckWait = 1500 * time.Millisecond
	outage := 3 * cfg.AckWait
	for _, mode := range []string{"down", "read_only_429", "stored_but_error"} {
		t.Run(mode, func(t *testing.T) {
			h := newHarness(t, nil)
			store := newFakeStore()
			switch mode {
			case "down":
				store.down = true
			case "read_only_429":
				store.readOnly = true
				store.writeErr = func(string) (bool, error) { return false, errUnavailable429 }
			case "stored_but_error":
				failed := false
				store.writeErr = func(string) (bool, error) {
					if failed {
						return true, nil
					}
					failed = true
					return true, errUnavailable429
				}
			}
			r := h.start(cfg, store, nil)
			want := map[markKey][]*messagingv1.ArchiveLogEntry{}
			for i := range 20 {
				for c := 1; c <= 3; c++ {
					es := entries(int64(c*1_000_000+i*10), 4, stdout)
					want[markKey{cid(c), "stdout"}] = append(want[markKey{cid(c), "stdout"}], es...)
					h.send(batch("host_a", cid(c), es))
				}
			}
			if mode != "stored_but_error" {
				time.Sleep(outage)
				if info := h.consumerInfo(); info.NumAckPending != 60 || info.NumRedelivered != 0 {
					t.Fatalf("during the outage: %d pending, %d redelivered; want 60 held and none redelivered", info.NumAckPending, info.NumRedelivered)
				}
				store.set(func(f *fakeStore) { f.down, f.writeErr, f.readOnly = false, nil, false })
			}
			await(t, 20*time.Second, "every batch acked", func() bool { return r.settled("host_a") == 240 })
			for mk, es := range want {
				exactlyOnceInOrder(t, mk.container[60:], store.postedKeys("host_a", mk), keysOf(es))
			}
			await(t, 10*time.Second, "the server to take every ack", func() bool { return h.consumerInfo().NumAckPending == 0 })
			if info := h.consumerInfo(); info.NumAckPending != 0 || info.NumRedelivered != 0 {
				t.Errorf("after: %d pending, %d redelivered; want 0 and 0", info.NumAckPending, info.NumRedelivered)
			}
			if r.m.StoreErrorsTotal.With("unavailable").Value() == 0 {
				t.Error("archive_store_errors_total{reason=unavailable} did not move")
			}
		})
	}
}

// U5 (AC2; D6) — the ack rule: a batch is acked only after its 2xx, DurableWait and a probe
// started after that showing the epoch it was written under. A store restart that lost the newest
// rows re-posts only those; a failing prober holds every ack; a restart between groups is
// reconciled before the next post.
func TestAckWaitsForADurableUnchangedEpoch(t *testing.T) {
	mk := markKey{cid(1), "stdout"}
	posted := func(store *fakeStore, n int) func() bool {
		return func() bool { return len(store.postedKeys("host_a", mk)) >= n }
	}
	t.Run("not_before_the_durable_wait", func(t *testing.T) {
		h, store := newHarness(t, nil), newFakeStore()
		cfg := testConfig()
		cfg.DurableWait = time.Second
		r := h.start(cfg, store, nil)
		h.send(batch("host_a", cid(1), entries(100, 3, stdout)))
		await(t, 5*time.Second, "the post", posted(store, 3))
		time.Sleep(cfg.DurableWait - 200*time.Millisecond)
		if n := h.consumerInfo().NumAckPending; n != 1 {
			t.Fatalf("%d pending %v after the 2xx; want the batch still unacked", n, cfg.DurableWait-200*time.Millisecond)
		}
		await(t, 5*time.Second, "the ack", func() bool { return r.settled("host_a") == 3 })
	})
	t.Run("restart_mid_wait_loses_the_newest", func(t *testing.T) {
		h, store := newHarness(t, nil), newFakeStore()
		cfg := testConfig()
		cfg.DurableWait = 1500 * time.Millisecond
		r := h.start(cfg, store, nil)
		x1, x2 := entries(100, 3, stdout), entries(200, 3, stdout)
		h.send(batch("host_a", cid(1), x1))
		await(t, 5*time.Second, "x1's post", posted(store, 3))
		time.Sleep(300 * time.Millisecond)
		h.send(batch("host_a", cid(1), x2))
		await(t, 5*time.Second, "x2's post", posted(store, 6))
		store.crash(200 * time.Millisecond) // x2's rows were in memory only
		await(t, 15*time.Second, "both acked", func() bool { return r.settled("host_a") == 6 })
		want := append(append(keysOf(x1), keysOf(x2)...), keysOf(x2)...)
		exactlyOnceInOrder(t, "x1 once, x2 twice", store.postedKeys("host_a", mk), want)
		if got, _ := store.storedNewest("host_a", mk); got != keysOf(x2)[2] {
			t.Errorf("the store's newest is %+v after the reconcile; want x2's last line", got)
		}
	})
	t.Run("failing_prober_holds_the_ack", func(t *testing.T) {
		h, store := newHarness(t, nil), newFakeStore()
		cfg := testConfig()
		r := h.start(cfg, store, nil)
		h.send(batch("host_a", cid(1), entries(100, 3, stdout)))
		await(t, 5*time.Second, "the post", posted(store, 3))
		store.set(func(f *fakeStore) { f.probeErr = true })
		time.Sleep(cfg.DurableWait + time.Second)
		if n := h.consumerInfo().NumAckPending; n != 1 {
			t.Fatalf("%d pending with the prober failing; want the batch held", n)
		}
		store.set(func(f *fakeStore) { f.probeErr = false })
		await(t, 5*time.Second, "the ack after the prober recovers", func() bool { return r.settled("host_a") == 3 })
	})
	t.Run("restart_between_groups_reconciles_first", func(t *testing.T) {
		h, store := newHarness(t, nil), newFakeStore()
		cfg := testConfig()
		cfg.DurableWait = time.Second
		r := h.start(cfg, store, nil)
		x1, x2 := entries(100, 3, stdout), entries(200, 3, stdout)
		h.send(batch("host_a", cid(1), x1))
		await(t, 5*time.Second, "x1's post", posted(store, 3))
		store.set(func(f *fakeStore) { f.ops = nil })
		store.crash(0)
		h.send(batch("host_a", cid(1), x2))
		await(t, 15*time.Second, "both acked", func() bool { return r.settled("host_a") == 6 })
		store.mu.Lock()
		ops := append([]string(nil), store.ops...)
		store.mu.Unlock()
		if len(ops) < 2 || ops[0] != "newest:host_a" {
			t.Errorf("store calls after the restart: %v; want a Newest before the next write", ops)
		}
		exactlyOnceInOrder(t, "x1 and x2", store.postedKeys("host_a", mk), append(keysOf(x1), keysOf(x2)...))
	})
}

// U6 (AC2; D2(c), F5, F8) — a copy of a sequence the lane holds is never written and the original
// is acked once; after a NATS restart drops the acks, the copies that come back are acked in turn
// with no row posted.
func TestCopiesAreNeverWrittenTwice(t *testing.T) {
	mk := markKey{cid(1), "stdout"}
	t.Run("copy_of_a_held_sequence", func(t *testing.T) {
		h, store := newHarness(t, nil), newFakeStore()
		cfg := testConfig()
		cfg.AckWait = time.Second
		store.shut("host_a")
		r := h.start(cfg, store, func(a *Archiver) { a.noProgress.Store(true) })
		es := entries(100, 3, stdout)
		h.send(batch("host_a", cid(1), es))
		await(t, 10*time.Second, "a redelivered copy while the post is held", func() bool { return h.consumerInfo().NumRedelivered > 0 })
		store.open("host_a")
		await(t, 10*time.Second, "the ack", func() bool { return h.consumerInfo().NumAckPending == 0 && r.settled("host_a") == 3 })
		exactlyOnceInOrder(t, "posted", store.postedKeys("host_a", mk), keysOf(es))
		if d := r.m.DuplicatesDroppedTotal.With("host_a").Value(); d != 0 {
			t.Errorf("%d duplicates counted; a copy of a held sequence is dropped before it is built", d)
		}
	})
	t.Run("acks_lost_to_a_nats_restart", func(t *testing.T) {
		h, store := newHarness(t, nil), newFakeStore()
		cfg := testConfig()
		cfg.DurableWait = 500 * time.Millisecond
		r := h.start(cfg, store, nil)
		es := entries(100, 3, stdout)
		h.send(batch("host_a", cid(1), es))
		await(t, 5*time.Second, "the post", func() bool { return len(store.postedKeys("host_a", mk)) == 3 })
		h.restart(time.Second) // down across the ack
		await(t, 20*time.Second, "the copy acked", func() bool {
			return r.m.DuplicatesDroppedTotal.With("host_a").Value() >= 3 && h.consumerInfo().NumAckPending == 0
		})
		exactlyOnceInOrder(t, "posted", store.postedKeys("host_a", mk), keysOf(es))
	})
}
