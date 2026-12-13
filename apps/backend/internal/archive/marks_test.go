package archive

import (
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

// U7 (AC5; D9, D10) — spec §6.3's table for an entry against a seeded mark; one Newest per
// stream per run; an idle mark is evicted and re-seeds with the current gap generation, and a
// mark whose container has unacked items is never evicted.
func TestMarks(t *testing.T) {
	seeded := &mark{set: true, key: logstore.Key{TimeUnixNano: 100, Stream: "stdout", Ord: logstore.OrdOf(5, 2)}}
	complete := &mark{set: true, key: logstore.Key{TimeUnixNano: 100, Stream: "stdout", Ord: logstore.OrdOf(5, 999)}}
	for _, c := range []struct {
		name    string
		m       *mark
		t       int64
		ord     uint32
		send    bool
		fromSub uint16
	}{
		{"earlier time", seeded, 99, 9, false, 0},
		{"same time, lower ordinal", seeded, 100, 4, false, 0},
		{"equal, line complete", complete, 100, 5, false, 0},
		{"equal, stored to sub 2", seeded, 100, 5, true, 3},
		{"higher ordinal", seeded, 100, 6, true, 0},
		{"later time", seeded, 101, 0, true, 0},
		{"no stored line", &mark{}, 1, 0, true, 0},
	} {
		if send, from := c.m.decide(c.t, c.ord); send != c.send || from != c.fromSub {
			t.Errorf("%s: send %v from %d; want %v from %d", c.name, send, from, c.send, c.fromSub)
		}
	}

	now := time.Now()
	s := newMarkStore(2)
	k1, k2, k3 := markKey{cid(1), "stdout"}, markKey{cid(2), "stdout"}, markKey{cid(3), "stdout"}
	s.seeded(k1, logstore.Key{}, false, 7, now.Add(-time.Minute))
	s.seeded(k2, logstore.Key{}, false, 7, now)
	s.unacked[cid(2)] = 1
	s.seeded(k3, logstore.Key{}, false, 7, now) // over the cap: evicts k1, the idle one
	if _, kept := s.m[k1]; kept || len(s.m) != 2 {
		t.Fatalf("after a third mark at cap 2: k1 kept %v, %d marks; want k1 evicted", kept, len(s.m))
	}
	if m := s.seeded(k1, logstore.Key{}, false, 7, now); m.gen != 7 {
		t.Errorf("re-seeded after eviction with gen %d; want the current 7", m.gen)
	}
	if _, kept := s.m[k2]; !kept {
		t.Error("a mark with an unacked item was evicted")
	}
	if m := s.seeded(markKey{cid(4), "stdout"}, logstore.Key{}, false, 7, now); m.gen != 0 {
		t.Errorf("first sight with gen %d; want 0", m.gen)
	}

	h, store := newHarness(t, nil), newFakeStore()
	r := h.start(testConfig(), store, nil)
	for i := range 5 {
		h.send(batch("host_a", cid(1), entries(int64(100+i*10), 2, stdout)))
		want := uint64(2 * (i + 1)) //nolint:gosec // G115: a small count
		await(t, 5*time.Second, "each batch", func() bool { return r.settled("host_a") == want })
	}
	store.mu.Lock()
	n := store.newest["host_a/"+cid(1)+"/stdout"]
	store.mu.Unlock()
	if n != 1 {
		t.Errorf("%d Newest reads for one stream in one run; want 1", n)
	}
}
