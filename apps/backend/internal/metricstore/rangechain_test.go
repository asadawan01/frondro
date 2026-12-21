package metricstore_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The chain fixture over reader_test's 10-point grid (rollup at(0..4), raw at(5..9)): the newer
// member B starts inside at(7)'s window, off a step multiple, so B owns at(7..9) (the straddling
// point included) and the older A, rScope, owns at(0..6) (spec L2-M4-B10 D3).
var (
	bScope = metricstore.Scope{HostID: rScope.HostID, ContainerID: strings.Repeat("cd", 32)}
	bSince = at(6).Add(17 * time.Minute)
	chain2 = []metricstore.Member{{Scope: bScope, Since: bSince}, {Scope: rScope}}
	value  = map[string]float64{rScope.ContainerID: 1, bScope.ContainerID: 2}
)

func recOf(id string, lastSeen int64) *messagingv1.MetricsState_ContainerRecord {
	return &messagingv1.MetricsState_ContainerRecord{ContainerId: id, LastSeenUnixNano: lastSeen}
}

// everywhere answers the member's constant at every grid point, whatever the query's bounds, so a
// value the reader places outside the member's owned range would show.
func everywhere(_ metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
	var ss []metricstore.Sample
	for i := range 10 {
		ss = append(ss, metricstore.Sample{UnixMilli: at(i).UnixMilli(), Value: value[q.Scope.ContainerID]})
	}
	return []metricstore.Series{{Scope: q.Scope, Samples: ss}}, nil
}

func chainSetup(t *testing.T, bLastSeen int64) (*metricstorefake.Store, *metricstorefake.State, *metricstore.Reader) {
	t.Helper()
	store, st := metricstorefake.New(), metricstorefake.NewState()
	st.Set(rScope.HostID, doc(1000, rW, recOf(rScope.ContainerID, 1), recOf(bScope.ContainerID, bLastSeen)))
	store.Range = everywhere
	return store, st, newReader(t, store, st)
}

// T7 (AC3) — one grid, one owner per point, one member's scope per query over its owned points;
// the step and times are Range's for the same arguments; fully-read pieces merge to two segments.
func TestRangeChainOwnership(t *testing.T) {
	store, _, rd := chainSetup(t, 1)
	h, err := rd.RangeChain(t.Context(), "alice", chain2, at(-1), at(9), 10)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range h.MemoryBytesAvg {
		want := 1.0
		if i >= 7 {
			want = 2
		}
		if !v.OK || v.V != want {
			t.Errorf("memAvg[%d] = %+v; want %v (A owns at(0..6), B at(7..9))", i, v, want)
		}
	}
	owned := map[string][2]time.Time{rScope.ContainerID: {at(0), at(6)}, bScope.ContainerID: {at(7), at(9)}}
	for _, c := range store.Calls() {
		o := owned[c.Scope.ContainerID]
		if c.Scope.HostID != rScope.HostID || c.Query.Start.Before(o[0]) || c.Query.End.After(o[1]) {
			t.Errorf("%s query %s..%s for %s; want inside its owned %v..%v", c.Tier, c.Query.Start, c.Query.End, c.Scope.ContainerID[:4], o[0], o[1])
		}
	}
	one, err := rd.Range(t.Context(), "alice", bScope, at(-1), at(9), 10)
	if err != nil {
		t.Fatal(err)
	}
	if h.Step != one.Step || !slices.EqualFunc(h.Times, one.Times, time.Time.Equal) {
		t.Errorf("step %v times %v; want Range's %v %v", h.Step, h.Times, one.Step, one.Times)
	}
	if len(h.Segments) != 2 || h.Segments[0].Tier != metricstore.Rollup || !h.Segments[0].To.Equal(rW) ||
		h.Segments[1].Tier != metricstore.Raw || !h.Segments[1].From.Equal(rW) || !h.Segments[1].To.Equal(at(9)) {
		t.Errorf("segments %+v; want today's rollup then raw", h.Segments)
	}
}

// T8 (AC3; invariants 5, 9) — members are read one after another, newest first, with at most one
// query in flight per tier.
func TestRangeChainSequential(t *testing.T) {
	store, _, rd := chainSetup(t, 1)
	var (
		mu       sync.Mutex
		events   []string
		inflight = map[metricstore.Tier]int{}
		peak     = 0
	)
	store.Range = func(tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
		mu.Lock()
		events = append(events, "start "+q.Scope.ContainerID[:2])
		inflight[tier]++
		peak = max(peak, inflight[tier])
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		inflight[tier]--
		events = append(events, "end "+q.Scope.ContainerID[:2])
		mu.Unlock()
		return everywhere(tier, q)
	}
	if _, err := rd.RangeChain(t.Context(), "alice", chain2, at(-1), at(9), 10); err != nil {
		t.Fatal(err)
	}
	firstA, lastB := slices.Index(events, "start ab"), -1
	for i, e := range events {
		if e == "end cd" {
			lastB = i
		}
	}
	if firstA < 0 || lastB < 0 || firstA < lastB || peak != 1 {
		t.Errorf("events %v peak %d; want every B query ended before A's first, one in flight per tier", events, peak)
	}
}

// T9, T10 (AC5; D8, D9) — partial and failed chains, and unrecorded members.
func TestRangeChainPartial(t *testing.T) {
	busyFor := func(id string) func(metricstore.Tier, metricstore.RangeQuery) ([]metricstore.Series, error) {
		return func(tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
			if id == "" || q.Scope.ContainerID == id {
				return nil, fmt.Errorf("pool: %w", metricstore.ErrBusy)
			}
			return everywhere(tier, q)
		}
	}
	t.Run("T9_all_busy", func(t *testing.T) {
		store, _, rd := chainSetup(t, 1)
		store.Range = busyFor("")
		if _, err := rd.RangeChain(t.Context(), "alice", chain2, at(-1), at(9), 10); !errors.Is(err, metricstore.ErrBusy) {
			t.Errorf("err %v; want ErrBusy when every read was busy", err)
		}
	})
	t.Run("T9_older_busy", func(t *testing.T) {
		store, _, rd := chainSetup(t, 1)
		store.Range = busyFor(rScope.ContainerID)
		h, err := rd.RangeChain(t.Context(), "alice", chain2, at(-1), at(9), 10)
		if err != nil {
			t.Fatalf("err %v; want success: the newer member was read", err)
		}
		s := h.Segments
		if len(s) != 3 || !errors.Is(s[0].Err, metricstore.ErrBusy) || !errors.Is(s[1].Err, metricstore.ErrBusy) || s[1].Tier != metricstore.Raw ||
			!s[1].To.Equal(at(6)) || s[2].Err != nil || !s[2].From.Equal(at(6)) || !s[2].To.Equal(at(9)) {
			t.Errorf("segments %+v; want rollup busy, raw busy (rW, at(6)], raw ok (at(6), at(9)]", s)
		}
		if h.MemoryBytesAvg[6].OK || !h.MemoryBytesAvg[7].OK {
			t.Errorf("memAvg %v; want A's points null, B's read", h.MemoryBytesAvg)
		}
	})
	t.Run("T10_newest_unrecorded", func(t *testing.T) {
		store, _, rd := chainSetup(t, 0)
		h, err := rd.RangeChain(t.Context(), "alice", chain2, at(-1), at(9), 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range store.Calls() {
			if c.Scope == bScope {
				t.Errorf("queried the unrecorded member: %+v", c)
			}
		}
		if !h.MemoryBytesAvg[6].OK || h.MemoryBytesAvg[7].OK || h.MemoryBytesAvg[9].OK {
			t.Errorf("memAvg %v; want A's points, B's null", h.MemoryBytesAvg)
		}
	})
	t.Run("T10_none_recorded", func(t *testing.T) {
		store, st, rd := chainSetup(t, 0)
		st.Set(rScope.HostID, doc(1000, rW, recOf(bScope.ContainerID, 0)))
		if _, err := rd.RangeChain(t.Context(), "alice", chain2, at(-1), at(9), 10); !errors.Is(err, metricstore.ErrNotRecorded) || len(store.Calls()) != 0 {
			t.Errorf("err %v, %d queries; want ErrNotRecorded and none", err, len(store.Calls()))
		}
	})
}

// T11 (AC3; invariant 8, D5) — the member guard fires before any I/O.
func TestRangeChainGuard(t *testing.T) {
	other := metricstore.Scope{HostID: "host_02", ContainerID: strings.Repeat("ef", 32)}
	many := make([]metricstore.Member, metricstore.MaxMembers+1)
	for i := range many {
		many[i] = metricstore.Member{Scope: metricstore.Scope{HostID: rScope.HostID, ContainerID: fmt.Sprintf("%064x", i+1)},
			Since: rNow.Add(-time.Duration(i) * time.Hour)}
	}
	for name, ms := range map[string][]metricstore.Member{
		"two hosts":      {{Scope: bScope, Since: bSince}, {Scope: other}},
		"33 members":     many,
		"since not down": {{Scope: bScope, Since: bSince}, {Scope: metricstore.Scope{HostID: rScope.HostID, ContainerID: other.ContainerID}, Since: bSince}, {Scope: rScope}},
	} {
		store, st, rd := chainSetup(t, 1)
		if _, err := rd.RangeChain(t.Context(), "alice", ms, at(-1), at(9), 10); !errors.Is(err, metricstore.ErrInvalidRequest) ||
			st.Reads() != 0 || len(store.Calls()) != 0 {
			t.Errorf("%s: err %v, %d state reads, %d queries; want ErrInvalidRequest and no I/O", name, err, st.Reads(), len(store.Calls()))
		}
	}
}
