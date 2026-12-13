package metricstore_test

import (
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

var (
	rNow   = time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	rW     = rNow.Add(-25 * time.Hour) // the watermark
	rFirst = rW.Add(-4 * time.Hour)    // 10 h at 10 points: step 1 h, points rFirst..rW rollup, then 5 raw
	rScope = metricstore.Scope{HostID: "host_01", ContainerID: strings.Repeat("ab", 32)}
)

// at is grid point i of the 10-point fixture range.
func at(i int) time.Time { return rFirst.Add(time.Duration(i) * time.Hour) }

func pts(kv ...float64) []metricstore.Sample { // index, value pairs
	var out []metricstore.Sample
	for i := 0; i+1 < len(kv); i += 2 {
		out = append(out, metricstore.Sample{UnixMilli: at(int(kv[i])).UnixMilli(), Value: kv[i+1]})
	}
	return out
}

func doc(resMs uint32, w time.Time, recs ...*messagingv1.MetricsState_ContainerRecord) *messagingv1.MetricsState {
	return &messagingv1.MetricsState{HostId: rScope.HostID, UpdatedUnixNano: 1, ResolutionMs: resMs, RollupWatermarkUnixNano: w.UnixNano(), Containers: recs}
}

func rec(lastSeen, removed int64) *messagingv1.MetricsState_ContainerRecord {
	return &messagingv1.MetricsState_ContainerRecord{ContainerId: rScope.ContainerID, LastSeenUnixNano: lastSeen, RemovedUnixNano: removed}
}

func newReader(t *testing.T, store *metricstorefake.Store, st *metricstorefake.State) *metricstore.Reader {
	t.Helper()
	r, err := metricstore.NewReader(store, st, metricstore.ReaderConfig{RawRetention: 30 * 24 * time.Hour, RollupResolution: time.Minute,
		Now: func() time.Time { return rNow }})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// T2 (AC3, AC2; D2, D24) — a two-segment chart issues exactly §6.4's typed queries per tier, each
// pinned to the request's scope and caller, Window == Step, from the segment's first to its last
// point; the tiers run concurrently with at most one query in flight per tier.
func TestReaderRangeQueries(t *testing.T) {
	store, st := metricstorefake.New(), metricstorefake.NewState()
	st.Set(rScope.HostID, doc(1000, rW, rec(rNow.UnixNano(), 0)))
	var (
		mu       sync.Mutex
		inflight = map[metricstore.Tier]int{}
		peak     = map[metricstore.Tier]int{}
		both     = make(chan struct{})
		once     sync.Once
	)
	store.Range = func(tier metricstore.Tier, _ metricstore.RangeQuery) ([]metricstore.Series, error) {
		mu.Lock()
		inflight[tier]++
		peak[tier] = max(peak[tier], inflight[tier])
		if inflight[metricstore.Raw] > 0 && inflight[metricstore.Rollup] > 0 {
			once.Do(func() { close(both) })
		}
		mu.Unlock()
		select { // hold until both tiers are in flight: sequential tiers would wait out the timeout
		case <-both:
		case <-time.After(2 * time.Second):
		}
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		inflight[tier]--
		mu.Unlock()
		return nil, nil
	}
	if _, err := newReader(t, store, st).Range(t.Context(), "alice", rScope, at(-1), at(9), 10); err != nil {
		t.Fatal(err)
	}
	select {
	case <-both:
	default:
		t.Error("the two tiers never had a query in flight together")
	}
	if peak[metricstore.Raw] != 1 || peak[metricstore.Rollup] != 1 {
		t.Errorf("peak in flight raw %d rollup %d; want 1 per tier", peak[metricstore.Raw], peak[metricstore.Rollup])
	}
	want := map[metricstore.Tier][]string{
		metricstore.Rollup: {"rate container_cpu_usage_seconds_total", "max_over_time container_cpu_usage_peak_percent",
			"avg_over_time container_memory_working_set_bytes:avg", "max_over_time container_memory_working_set_bytes:max",
			"last_over_time container_spec_memory_limit_bytes", "rate container_network_receive_bytes_total",
			"rate container_network_transmit_bytes_total", "last_over_time container_online_cpus"},
		metricstore.Raw: {"rate container_cpu_usage_seconds_total", "rollup_rate container_cpu_usage_seconds_total",
			"max_over_time container_cpu_usage_peak_percent", "avg_over_time container_memory_working_set_bytes",
			"max_over_time container_memory_working_set_bytes", "max_over_time container_memory_working_set_peak_bytes",
			"last_over_time container_spec_memory_limit_bytes", "rate container_network_receive_bytes_total",
			"rate container_network_transmit_bytes_total", "last_over_time container_online_cpus"},
	}
	bounds := map[metricstore.Tier][2]time.Time{metricstore.Rollup: {at(0), at(4)}, metricstore.Raw: {at(5), at(9)}}
	got := map[metricstore.Tier][]string{}
	for _, c := range store.Calls() {
		q := c.Query
		got[c.Tier] = append(got[c.Tier], q.Func.String()+" "+q.Name)
		if c.Op != "query" || c.Caller != "alice" || q.Scope != rScope || q.Window != time.Hour || q.Step != time.Hour ||
			!q.Start.Equal(bounds[c.Tier][0]) || !q.End.Equal(bounds[c.Tier][1]) {
			t.Errorf("%s call %+v; want alice, the scope, window = step = 1h, %v..%v", c.Tier, c, bounds[c.Tier][0], bounds[c.Tier][1])
		}
	}
	for tier, w := range want {
		if !slices.Equal(got[tier], w) {
			t.Errorf("%s queries %q; want exactly %q", tier, got[tier], w)
		}
	}
}

// T3 (AC3; D2, D9, D24–D26) — Range's outcomes over the 10-point two-segment fixture.
func TestReaderRangeOutcomes(t *testing.T) {
	data := map[metricstore.Tier]map[string][]metricstore.Series{
		metricstore.Rollup: {
			"rate container_cpu_usage_seconds_total":               {{Samples: pts(0, 0.1, 1, 0.2)}},
			"max_over_time container_cpu_usage_peak_percent":       {{Samples: pts(0, 33)}},
			"avg_over_time container_memory_working_set_bytes:avg": {{Samples: pts(0, 100)}},
			"max_over_time container_memory_working_set_bytes:max": {{Samples: pts(0, 150)}},
			"last_over_time container_spec_memory_limit_bytes":     {{Samples: pts(0, 512, 2, 7)}, {Samples: pts(2, 9, 3, 4)}}, // a rename: two label sets
			"rate container_network_receive_bytes_total":           {{Samples: pts(0, math.NaN(), 1, math.Inf(1))}},
			"last_over_time container_online_cpus":                 {{Samples: pts(0, 2)}},
		},
		metricstore.Raw: {
			"rate container_cpu_usage_seconds_total":           {{Samples: pts(5, 0.5)}},
			"rollup_rate container_cpu_usage_seconds_total":    {{Samples: pts(5, 0.75)}},
			"max_over_time container_cpu_usage_peak_percent":   {{Samples: pts(5, 80)}},
			"avg_over_time container_memory_working_set_bytes": {{Samples: pts(6, 200)}},
			"max_over_time container_memory_working_set_bytes": {{Samples: pts(6, 150)}},
			"rate container_network_receive_bytes_total": {{Samples: append(pts(9, 1200.5),
				metricstore.Sample{UnixMilli: at(8).Add(30 * time.Minute).UnixMilli(), Value: 9})}}, // off the grid: dropped
		},
	}
	const N = -1 // null
	full := map[string][]float64{
		"cpuAvg": {10, 20, N, N, N, 50, N, N, N, N},
		"cpuMax": {33, 20, N, N, N, 80, N, N, N, N}, // 20: no candidate, the avg; 80: peak 80 > RateMax 75 > avg 50
		"memAvg": {100, N, N, N, N, N, 200, N, N, N},
		"memMax": {150, N, N, N, N, N, 200, N, N, N}, // 200: a raw max below its avg is the avg
		"limit":  {512, N, 9, 4, N, N, N, N, N, N},
		"rx":     {N, N, N, N, N, N, N, N, N, 1200.5}, // NaN and +Inf are null
		"tx":     {N, N, N, N, N, N, N, N, N, N},
		"cpus":   {2, N, N, N, N, N, N, N, N, N},
	}
	rollupDown := map[string][]float64{"cpuAvg": {N, N, N, N, N, 50, N, N, N, N}}
	for _, c := range []struct {
		name       string
		doc        *messagingv1.MetricsState
		stateErr   error
		fail       map[metricstore.Tier]error
		err        error
		queries    map[metricstore.Tier]int
		want       map[string][]float64
		rollupDown bool
	}{
		{"a two tiers", doc(1000, rW, rec(1, 0)), nil, nil, nil, map[metricstore.Tier]int{metricstore.Rollup: 8, metricstore.Raw: 10}, full, false},
		{"b rollup down", doc(1000, rW, rec(1, 0)), nil, map[metricstore.Tier]error{metricstore.Rollup: metricstore.ErrUnavailable}, nil,
			map[metricstore.Tier]int{metricstore.Rollup: 1, metricstore.Raw: 10}, rollupDown, true},
		{"c both down", doc(1000, rW, rec(1, 0)), nil, map[metricstore.Tier]error{metricstore.Rollup: metricstore.ErrUnavailable,
			metricstore.Raw: metricstore.ErrAuth}, metricstore.ErrUnavailable, nil, nil, false},
		{"d raw busy", doc(1000, rW, rec(1, 0)), nil, map[metricstore.Tier]error{metricstore.Raw: metricstore.ErrBusy}, metricstore.ErrBusy, nil, nil, false},
		{"h no document", nil, nil, nil, metricstore.ErrNotRecorded, map[metricstore.Tier]int{}, nil, false},
		{"h no record", doc(1000, rW), nil, nil, metricstore.ErrNotRecorded, map[metricstore.Tier]int{}, nil, false},
		{"h no sample", doc(1000, rW, rec(0, 5)), nil, nil, metricstore.ErrNotRecorded, map[metricstore.Tier]int{}, nil, false},
		{"h state down", nil, errors.New("direct get: timeout"), nil, metricstore.ErrStateUnavailable, map[metricstore.Tier]int{}, nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			store, st := metricstorefake.New(), metricstorefake.NewState()
			if c.doc != nil {
				st.Set(rScope.HostID, c.doc)
			}
			st.Fail(rScope.HostID, c.stateErr)
			store.Fail = func(op string, tier metricstore.Tier) error { return c.fail[tier] }
			store.Range = func(tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
				var out []metricstore.Series
				for _, s := range data[tier][q.Func.String()+" "+q.Name] {
					s.Scope, s.Samples = q.Scope, slices.Clone(s.Samples)
					out = append(out, s)
				}
				return out, nil
			}
			h, err := newReader(t, store, st).Range(t.Context(), "alice", rScope, at(-1), at(9), 10)
			if c.err != nil || err != nil {
				if !errors.Is(err, c.err) {
					t.Fatalf("err %v; want %v", err, c.err)
				}
			}
			n := map[metricstore.Tier]int{}
			for _, call := range store.Calls() {
				n[call.Tier]++
			}
			if c.queries != nil && (n[metricstore.Raw] != c.queries[metricstore.Raw] || n[metricstore.Rollup] != c.queries[metricstore.Rollup]) {
				t.Errorf("queries %v; want %v", n, c.queries)
			}
			if c.want == nil {
				return
			}
			if len(h.Segments) != 2 || h.Segments[0].Tier != metricstore.Rollup || !h.Segments[0].From.Equal(at(-1)) ||
				!h.Segments[0].To.Equal(rW) || !h.Segments[1].From.Equal(rW) || !h.Segments[1].To.Equal(at(9)) ||
				(h.Segments[0].Err != nil) != c.rollupDown || h.Segments[1].Err != nil || len(h.Times) != 10 || !h.Times[3].Equal(at(3)) {
				t.Errorf("segments %+v times %v; want rollup (%v, %v] then raw to %v", h.Segments, h.Times, at(-1), rW, at(9))
			}
			cols := map[string][]metricstore.Value{"cpuAvg": h.CPUPercentAvg, "cpuMax": h.CPUPercentMax, "memAvg": h.MemoryBytesAvg,
				"memMax": h.MemoryBytesMax, "limit": h.MemoryLimitBytes, "rx": h.NetworkRxBytesPerSecond, "tx": h.NetworkTxBytesPerSecond, "cpus": h.OnlineCPUs}
			for name, want := range c.want {
				got := cols[name]
				for i, w := range want {
					if len(got) != 10 || got[i].OK != (w != N) || (w != N && got[i].V != w) {
						t.Errorf("%s = %v; want %v (-1 = null)", name, got, want)
						break
					}
				}
			}
		})
	}
}

// L2-M2-B08 T2 (AC2 c–e, AC4, AC1; D1, D6, D9) — a read ending at now: E = now − 30 s, every query
// ends at the last grid point ≤ E with latency_offset pinned, and a point after E stays null even
// when the store answers it; Held's queries are not pinned.
func TestReaderSettledEdge(t *testing.T) {
	store, st := metricstorefake.New(), metricstorefake.NewState()
	st.Set(rScope.HostID, doc(1000, rW, rec(rNow.UnixNano(), 0)))
	store.Range = func(_ metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
		if q.Func != metricstore.AvgOverTime || q.Name != "container_memory_working_set_bytes" {
			return nil, nil
		}
		s := metricstore.Series{Scope: q.Scope}
		for j := range 60 { // past q.End: a store that answers unsettled points
			s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: q.Start.Add(time.Duration(j) * q.Step).UnixMilli(), Value: float64(j + 1)})
		}
		return []metricstore.Series{s}, nil
	}
	r := newReader(t, store, st)
	h, err := r.Range(t.Context(), "alice", rScope, rNow.Add(-2*time.Minute), rNow, 60)
	if err != nil {
		t.Fatal(err)
	}
	if h.Step != 2*time.Second || len(h.Times) != 60 || !h.Times[59].Equal(rNow) || !h.Settled.Equal(rNow.Add(-30*time.Second)) {
		t.Fatalf("step %v, %d times, settled %v; want 2s, 60 ending %v, settled %v", h.Step, len(h.Times), h.Settled, rNow, rNow.Add(-30*time.Second))
	}
	if len(h.Segments) != 1 || h.Segments[0].Tier != metricstore.Raw || !h.Segments[0].From.Equal(rNow.Add(-2*time.Minute)) ||
		!h.Segments[0].To.Equal(rNow) || h.Segments[0].Err != nil {
		t.Errorf("segments %+v; want one raw (%v, %v], no error", h.Segments, rNow.Add(-2*time.Minute), rNow)
	}
	for i, v := range h.MemoryBytesAvg {
		if settled := i < 45; v.OK != settled || (settled && v.V != float64(i+1)) {
			t.Errorf("memory avg[%d] = %+v; want %d for i < 45, null after the settled edge", i, v, i+1)
		}
	}
	calls := store.Calls()
	if len(calls) != 10 {
		t.Fatalf("%d queries; want the 10 raw column queries", len(calls))
	}
	for _, c := range calls {
		q := c.Query
		if c.Tier != metricstore.Raw || !q.Start.Equal(rNow.Add(-118*time.Second)) || !q.End.Equal(rNow.Add(-30*time.Second)) ||
			q.Window != 2*time.Second || q.Step != 2*time.Second || !q.PinLatencyOffset {
			t.Errorf("query %+v; want raw, %v..%v, window = step = 2s, latency_offset pinned", c, rNow.Add(-118*time.Second), rNow.Add(-30*time.Second))
		}
	}
	if _, err := r.Held(t.Context(), "admin", rScope); err != nil {
		t.Fatal(err)
	}
	held := store.Calls()[10:]
	if len(held) != 2 || held[0].Query.PinLatencyOffset || held[1].Query.PinLatencyOffset {
		t.Errorf("Held's queries %+v; want two, neither pinned", held)
	}
}

// T4 (AC6; D5, §6.5) — Record finds the container's record; Held asks each tier one 366-day
// last_over_time at ⌈last_seen⌉₁d, with no query when there is nothing to anchor it.
func TestReaderRecordAndHeld(t *testing.T) {
	lastSeen := time.Date(2026, 11, 20, 13, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name    string
		doc     *messagingv1.MetricsState
		found   bool
		rec     metricstore.ContainerRecord
		series  map[metricstore.Tier]bool
		fail    error
		held    bool
		err     error
		queries int
	}{
		{"absent", doc(1000, rW), false, metricstore.ContainerRecord{}, nil, nil, false, nil, 0},
		{"removal marker only", doc(1000, rW, rec(0, 7)), true, metricstore.ContainerRecord{RemovedUnixNano: 7}, nil, nil, false, nil, 0},
		{"live, nothing stored", doc(1000, rW, rec(lastSeen.UnixNano(), 0)), true, metricstore.ContainerRecord{LastSeenUnixNano: lastSeen.UnixNano()}, nil, nil, false, nil, 2},
		{"removed, rollup only", doc(1000, rW, rec(lastSeen.UnixNano(), 9)), true, metricstore.ContainerRecord{LastSeenUnixNano: lastSeen.UnixNano(), RemovedUnixNano: 9},
			map[metricstore.Tier]bool{metricstore.Rollup: true}, nil, true, nil, 2},
		{"busy", doc(1000, rW, rec(lastSeen.UnixNano(), 9)), true, metricstore.ContainerRecord{LastSeenUnixNano: lastSeen.UnixNano(), RemovedUnixNano: 9},
			nil, metricstore.ErrBusy, false, metricstore.ErrBusy, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			store, st := metricstorefake.New(), metricstorefake.NewState()
			st.Set(rScope.HostID, c.doc)
			store.Fail = func(string, metricstore.Tier) error { return c.fail }
			store.Range = func(tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
				if !c.series[tier] {
					return nil, nil
				}
				return []metricstore.Series{{Scope: q.Scope, Samples: []metricstore.Sample{{UnixMilli: q.End.UnixMilli(), Value: 1}}}}, nil
			}
			r := newReader(t, store, st)
			got, found, err := r.Record(t.Context(), rScope)
			if err != nil || found != c.found || got != c.rec {
				t.Errorf("Record = %+v, %v, %v; want %+v, %v", got, found, err, c.rec, c.found)
			}
			held, err := r.Held(t.Context(), "admin", rScope)
			if held != c.held || !errors.Is(err, c.err) || (c.err == nil && err != nil) {
				t.Errorf("Held = %v, %v; want %v, %v", held, err, c.held, c.err)
			}
			calls := store.Calls()
			if len(calls) != c.queries {
				t.Fatalf("%d queries %+v; want %d", len(calls), calls, c.queries)
			}
			anchor := time.Date(2026, 11, 21, 0, 0, 0, 0, time.UTC)
			for i, call := range calls {
				q := call.Query
				if call.Tier != []metricstore.Tier{metricstore.Raw, metricstore.Rollup}[i] || q.Func != metricstore.LastOverTime ||
					q.Name != "container_cpu_usage_seconds_total" || q.Window != 366*24*time.Hour || q.Step != 24*time.Hour ||
					!q.Start.Equal(anchor) || !q.End.Equal(anchor) || q.Scope != rScope || call.Caller != "admin" {
					t.Errorf("Held query %d %+v; want raw then rollup, last_over_time of the CPU counter, 366d at 1d, at %v", i, call, anchor)
				}
			}
		})
	}
}
