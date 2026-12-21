package mcp

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The month fixture's clock (spec L2-M2-B06 §10): the rollup watermark is now − 25 h, so a month at
// 60 points is 58 twelve-hour rollup points and 2 raw (spec L2-M2-B08 D2).
var (
	mNow = time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	mW   = mNow.Add(-25 * time.Hour)
)

// withMetrics gives the fixture a real metricstore.Reader over the fakes, on scope §5.1's tier
// defaults with its clock at now, as cmd/server wires it (spec L2-M2-B05 D30). Call it in setup.
func withMetrics(t *testing.T, f *toolFixture, now time.Time) (*metricstorefake.Store, *metricstorefake.State) {
	t.Helper()
	store, state := metricstorefake.New(), metricstorefake.NewState()
	r, err := metricstore.NewReader(store, state, metricstore.ReaderConfig{RawRetention: 30 * 24 * time.Hour,
		RollupResolution: time.Minute, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	f.cfg.MetricsHistory = r
	return store, state
}

// answer makes store reply from data, keyed "<tier> <func> <name>", with value j at q.Start + j·q.Step.
func answer(store *metricstorefake.Store, data map[string]map[int]float64) {
	store.Range = func(tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
		s := metricstore.Series{Scope: q.Scope}
		for j, v := range data[tier.String()+" "+q.Func.String()+" "+q.Name] {
			s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: q.Start.Add(time.Duration(j) * q.Step).UnixMilli(), Value: v})
		}
		return []metricstore.Series{s}, nil
	}
}

// recorded is hostID's metrics document recording id, with the rollup watermark at mW.
func recorded(hostID, id string, removed int64) *messagingv1.MetricsState {
	return &messagingv1.MetricsState{HostId: hostID, UpdatedUnixNano: 1, ResolutionMs: 1000, RollupWatermarkUnixNano: mW.UnixNano(),
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: id, LastSeenUnixNano: mW.UnixNano(), RemovedUnixNano: removed}}}
}

// monthData's values are binary-exact (gotcha 5); rollup j is point j, raw j is point 58 + j.
var monthData = map[string]map[int]float64{
	"rollup rate container_cpu_usage_seconds_total":               {0: 0.25, 10: 0.5},
	"rollup max_over_time container_cpu_usage_peak_percent":       {10: 80},
	"rollup avg_over_time container_memory_working_set_bytes:avg": {0: 104857600, 10: 314572800},
	"rollup max_over_time container_memory_working_set_bytes:max": {10: 419430400},
	"rollup rate container_network_receive_bytes_total":           {0: 1000},
	"rollup last_over_time container_online_cpus":                 {0: 2},
	"raw rate container_cpu_usage_seconds_total":                  {0: 0.75},
	"raw rollup_rate container_cpu_usage_seconds_total":           {0: 0.875},
	"raw avg_over_time container_memory_working_set_bytes":        {0: 209715200},
	"raw max_over_time container_memory_working_set_bytes":        {0: 262144000},
	"raw last_over_time container_spec_memory_limit_bytes":        {0: 536870912},
	"raw rate container_network_receive_bytes_total":              {0: 3000},
}

// monthCall is a month to now at 60 points, by name and with no host: the lookup form and D16's until.
var monthCall = map[string]any{"container": "web", "since": "2026-10-26T10:00:00Z", "points": 60}

// dayArgs is a valid 10-hour range around mW plus extra.
func dayArgs(extra map[string]any) map[string]any {
	args := map[string]any{"since": "2026-11-24T04:00:00Z", "until": "2026-11-24T14:00:00Z"}
	for k, v := range extra {
		args[k] = v
	}
	return args
}

type metricsFixture struct {
	*toolFixture
	store *metricstorefake.Store
	state *metricstorefake.State
}

// monthServer is the month fixture: h1 lists web, whose history is recorded and answers monthData,
// and the server's clock reads mNow. setup runs last, before the server starts.
func monthServer(t *testing.T, setup func(m *metricsFixture)) *metricsFixture {
	t.Helper()
	m := &metricsFixture{}
	newToolServer(t, func(f *toolFixture) {
		m.toolFixture = f
		m.store, m.state = withMetrics(t, f, mNow)
		f.cfg.Now = func() time.Time { return mNow }
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", running, "")}
		m.state.Set("h1", recorded("h1", webID, 0))
		answer(m.store, monthData)
		if setup != nil {
			setup(m)
		}
	})
	return m
}

// lastCall is the newest "mcp tool call" record, failing unless there is exactly want of them.
func (m *metricsFixture) lastCall(t *testing.T, want int) map[string]any {
	t.Helper()
	recs := m.logs.toolCalls(t)
	if len(recs) != want {
		t.Fatalf("%d mcp tool call records; want %d", len(recs), want)
	}
	return recs[want-1]
}

// untouched fails if anything read the metrics state, a store or an agent (AC3, AC6; D20).
func (m *metricsFixture) untouched(t *testing.T, what string) {
	t.Helper()
	if r, c, a := m.state.Reads(), m.store.Calls(), m.agent.take(); r != 0 || len(c) != 0 || len(a) != 0 {
		t.Errorf("%s: %d state reads, store calls %v, agent calls %v; want none", what, r, c, a)
	}
}

func f64(v float64) *float64 { return &v }

func allNull(p historyPoint) bool {
	return p.CPUPercent == nil && p.CPUPercentMax == nil && p.MemoryBytes == nil && p.MemoryBytesMax == nil &&
		p.NetworkRxBytesPerSecond == nil && p.NetworkTxBytesPerSecond == nil
}

func equalPtr(a, b *float64) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }

func equalSummary(a, b *metricSummary) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

// T1 — a month fits in 64 KiB with D9's summaries (a), and the widest reply, 60 points of 24-byte
// values with a 255-byte name and an unsearched host, still does (b) (AC1, AC2; §6.5, §6.9). Under
// the floor grid a month at 60 is 12 h steps ending at the last one ≤ until (L2-M2-B08 T8; D2).
func TestStatsHistoryMonth(t *testing.T) {
	t.Run("a_month_correct_summaries", func(t *testing.T) {
		m := monthServer(t, nil)
		res := m.call(t, toolGetContainerStatsHistory, monthCall)
		var out statsHistoryOut
		res.ok(t, "a month", &out)
		seg := func(from, to, tier string) historySegment {
			return historySegment{From: from, To: to, StepSeconds: 43200, Tier: tier, Status: segmentOK}
		}
		if out.HostID != "h1" || out.ContainerID != webID || out.ContainerName != "web" || out.StepSeconds != 43200 ||
			out.From != "2026-10-26T00:00:00Z" || out.To != "2026-11-25T00:00:00Z" || out.Coverage != 0.05 ||
			!slices.Equal(out.Segments, []historySegment{seg("2026-10-26T00:00:00Z", "2026-11-24T00:00:00Z", "rollup"),
				seg("2026-11-24T00:00:00Z", "2026-11-25T00:00:00Z", "raw")}) {
			t.Errorf("envelope %s; want h1's web, 12 h steps over (10-26, 11-25], rollup then raw, coverage 0.05", res.structured)
		}
		for _, s := range []struct {
			name      string
			got, want *metricSummary
		}{
			{"cpuPercent", out.CPUPercent, &metricSummary{Latest: 75, Min: 25, Avg: 50, Max: 87.5}},
			{"memoryBytes", out.MemoryBytes, &metricSummary{Latest: 209715200, Min: 104857600, Avg: 209715200, Max: 419430400}},
			{"networkRxBytesPerSecond", out.NetworkRxBytesPerSecond, &metricSummary{Latest: 3000, Min: 1000, Avg: 2000, Max: 3000}},
			{"networkTxBytesPerSecond", out.NetworkTxBytesPerSecond, nil},
		} {
			if !equalSummary(s.got, s.want) {
				t.Errorf("%s: %+v; want %+v", s.name, s.got, s.want)
			}
		}
		if !equalPtr(out.MemoryLimitBytes, f64(536870912)) || !equalPtr(out.OnlineCpus, f64(2)) {
			t.Errorf("memoryLimitBytes %v, onlineCpus %v; want 536870912 and 2", out.MemoryLimitBytes, out.OnlineCpus)
		}
		if len(out.Points) != 60 || out.Points[0].Time != "2026-10-26T12:00:00Z" || !allNull(out.Points[1]) ||
			!allNull(out.Points[59]) || !equalPtr(out.Points[0].CPUPercentMax, f64(25)) {
			t.Errorf("points %+v; want 60 from 10-26T12:00, points 1 and 59 null, point 0's cpuPercentMax 25 (gotcha 7)", out.Points)
		}
		if !strings.Contains(string(res.structured), `"unsearched":[]`) || len(res.structured) > maxReplyBytes {
			t.Errorf("%d bytes, unsearched in %s; want [] within %d", len(res.structured), res.structured, maxReplyBytes)
		}
		if rec := m.lastCall(t, 1); rec["outcome"] != outcomeOK {
			t.Errorf("log record %v; want outcome ok", rec)
		}
	})

	t.Run("b_the_widest_reply", func(t *testing.T) {
		name := strings.Repeat("n", maxContainerArg)
		m := monthServer(t, func(m *metricsFixture) {
			m.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, name, running, "")}
			m.agent.errs["h2"] = errOffline
			m.store.Range = func(_ metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
				v := -1.2345678901234567e+300 // 24 bytes of JSON, the widest a float64 is
				if q.Name == "container_cpu_usage_seconds_total" {
					v = -1.2345678901234567e+298 // × 100 on read
				}
				s := metricstore.Series{Scope: q.Scope}
				for at := q.Start; !at.After(q.End); at = at.Add(q.Step) {
					s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: at.UnixMilli(), Value: v})
				}
				return []metricstore.Series{s}, nil
			}
		})
		res := m.call(t, toolGetContainerStatsHistory, map[string]any{"container": name, "since": "2026-10-26T00:00:00Z",
			"until": "2026-11-25T00:00:00Z", "points": 60})
		var out statsHistoryOut
		res.ok(t, "the widest reply", &out)
		t.Logf("the widest reply: %d bytes of %d", len(res.structured), maxReplyBytes)
		seg := func(from, to, tier string) historySegment {
			return historySegment{From: from, To: to, StepSeconds: 43200, Tier: tier, Status: segmentOK}
		}
		if len(out.Points) != 60 || out.Coverage != 1 || len(out.Unsearched) != 1 || len(res.structured) > maxReplyBytes ||
			!slices.Equal(out.Segments, []historySegment{seg("2026-10-26T00:00:00Z", "2026-11-24T00:00:00Z", "rollup"),
				seg("2026-11-24T00:00:00Z", "2026-11-25T00:00:00Z", "raw")}) {
			t.Errorf("%d points, segments %+v, unsearched %v, %d bytes; want 60 (58 rollup, 2 raw), h2 unsearched, within %d",
				len(out.Points), out.Segments, out.Unsearched, len(res.structured), maxReplyBytes)
		}
		if rec := m.lastCall(t, 1); rec["outcome"] != outcomePartial {
			t.Errorf("log record %v; want outcome partial", rec)
		}
	})
}

// L2-M2-B08 T7 (AC5 a, b, AC1; D13, D14) — a range ending at now returns its settled points only,
// with to, coverage, the summaries and the segments over them (a); a range with none is a success
// with the trail note and nothing else, after the state read and with no store query (b).
func TestStatsHistorySettledEdge(t *testing.T) {
	mem := map[int]float64{}
	for j := range 30 {
		if j != 13 {
			mem[j] = 1048576 * float64(j+1)
		}
	}
	for _, r := range []struct {
		name  string
		args  map[string]any
		check func(t *testing.T, m *metricsFixture, res callResult)
	}{
		{"a_trimmed", map[string]any{"container": "web", "since": "2026-11-25T09:55:00Z", "points": 30},
			func(t *testing.T, _ *metricsFixture, res callResult) {
				var out statsHistoryOut
				res.ok(t, "trimmed", &out)
				if out.StepSeconds != 10 || len(out.Points) != 27 || out.Points[26].Time != "2026-11-25T09:59:30Z" ||
					out.From != "2026-11-25T09:55:00Z" || out.To != "2026-11-25T09:59:30Z" || out.Coverage != 0.963 ||
					!slices.Equal(out.Segments, []historySegment{{From: "2026-11-25T09:55:00Z", To: "2026-11-25T09:59:30Z",
						StepSeconds: 10, Tier: "raw", Status: segmentOK}}) {
					t.Errorf("reply %s; want 27 points at 10 s over (09:55:00, 09:59:30], coverage 0.963, one raw segment to 09:59:30", res.structured)
				}
				if !equalSummary(out.MemoryBytes, &metricSummary{Latest: 28311552, Min: 1048576, Avg: 14680064, Max: 28311552}) || out.CPUPercent != nil {
					t.Errorf("memoryBytes %+v, cpuPercent %+v; want the settled points' summary and no CPU (its only value is unsettled)",
						out.MemoryBytes, out.CPUPercent)
				}
			}},
		{"b_no_settled_point", map[string]any{"container": "web", "since": "2026-11-25T09:59:40Z", "points": 10},
			func(t *testing.T, m *metricsFixture, res callResult) {
				var out map[string]any
				res.ok(t, "no settled point", &out)
				keys := slices.Sorted(maps.Keys(out))
				if !slices.Equal(keys, []string{"containerId", "containerName", "hostId", "note", "stepSeconds", "unsearched"}) ||
					out["stepSeconds"] != float64(2) || out["note"] != historyTrailNote || !strings.Contains(string(res.structured), `"unsearched":[]`) {
					t.Errorf("reply %s; want exactly the note reply at a 2 s step", res.structured)
				}
				if c, reads := m.store.Calls(), m.state.Reads(); len(c) != 0 || reads != 1 {
					t.Errorf("store calls %v, %d state reads; want none and 1", c, reads)
				}
			}},
	} {
		t.Run(r.name, func(t *testing.T) {
			m := monthServer(t, func(m *metricsFixture) {
				answer(m.store, map[string]map[int]float64{"raw avg_over_time container_memory_working_set_bytes": mem,
					"raw rate container_cpu_usage_seconds_total": {28: 0.5}})
			})
			res := m.call(t, toolGetContainerStatsHistory, r.args)
			r.check(t, m, res)
			if rec := m.lastCall(t, 1); rec["outcome"] != outcomeOK {
				t.Errorf("log record %v; want outcome ok", rec)
			}
		})
	}
}

// T2 — authorization by denial in both forms: a hidden host is host_not_found and a hidden
// container named directly is container_not_found, with no state, store or agent read (AC1, AC3;
// D3, D20; invariant 11).
func TestStatsHistoryHidden(t *testing.T) {
	for _, r := range []struct {
		name, deny, code, text string
		args                   map[string]any
	}{
		{"a_lookup_hidden_host", "h2", codeHostNotFound, "", dayArgs(map[string]any{"container": "web", "host": "h2"})},
		{"b_direct_hidden_host", "h2", codeHostNotFound, "", dayArgs(map[string]any{"container": webID, "host": "h2"})},
		{"c_direct_hidden_container", webID, codeContainerNotFound, "container_not_found: no container you may view matches",
			dayArgs(map[string]any{"container": webID, "host": "h1"})},
	} {
		t.Run(r.name, func(t *testing.T) {
			m := monthServer(t, func(m *metricsFixture) {
				m.state.Set("h2", recorded("h2", webID, 0))
				m.authz.deny[r.deny] = true
			})
			res := m.call(t, toolGetContainerStatsHistory, r.args)
			res.refused(t, r.name, r.code)
			if (r.text != "" && res.text != r.text) || strings.Contains(res.raw, webID) {
				t.Errorf("%s: %s; want %q and no container id", r.name, res.raw, r.text)
			}
			m.untouched(t, r.name)
		})
	}
}

// T3 — the direct form: a removed container on an offline host, named by host and upper-case full
// id, is read with no agent request, as the token's owner, lower-case and nameless (AC4; D3, D13).
func TestStatsHistoryDirectOffline(t *testing.T) {
	rmID := hexID("cd", 'c')
	m := monthServer(t, func(m *metricsFixture) {
		m.status.states["h2"] = offlineState()
		m.agent.errs["h2"] = errOffline
		m.state.Set("h2", recorded("h2", rmID, mW.UnixNano()))
		answer(m.store, map[string]map[int]float64{"rollup rate container_cpu_usage_seconds_total": {0: 0.25}})
	})
	res := m.call(t, toolGetContainerStatsHistory, dayArgs(map[string]any{"container": strings.ToUpper(rmID), "host": "h2"}))
	var out statsHistoryOut
	res.ok(t, "the direct form", &out)
	if out.HostID != "h2" || out.ContainerID != rmID || strings.Contains(string(res.structured), `"containerName"`) ||
		!equalSummary(out.CPUPercent, &metricSummary{Latest: 25, Min: 25, Avg: 25, Max: 25}) {
		t.Errorf("reply %s; want h2's %s, lower case, with its recorded CPU and no containerName key", res.structured, rmID)
	}
	if a := m.agent.take(); len(a) != 0 {
		t.Errorf("agent calls %v; want none in the direct form", a)
	}
	calls := m.store.Calls()
	if len(calls) == 0 || slices.ContainsFunc(calls, func(c metricstorefake.Call) bool { return c.Caller != "admin" }) {
		t.Errorf("store calls %+v; want some, every one as the token owner admin", calls)
	}
}

// T4 — reader failures map to their codes, busy is retried exactly once, and a down raw tier is a
// partial success; every call writes one record naming the tool (AC5; D4, D5, D11).
func TestStatsHistoryFailures(t *testing.T) {
	queryFails := func(err error, only metricstore.Tier) func(string, metricstore.Tier) error {
		return func(op string, tier metricstore.Tier) error {
			if op == "query" && (only == 0 || tier == only) {
				return err
			}
			return nil
		}
	}
	for _, r := range []struct {
		name  string
		setup func(m *metricsFixture)
		code  string // "" → a success with outcome partial
		check func(t *testing.T, m *metricsFixture, res callResult)
	}{
		{"a_not_recorded", func(m *metricsFixture) {
			m.state.Set("h1", &messagingv1.MetricsState{HostId: "h1", UpdatedUnixNano: 1, ResolutionMs: 1000, RollupWatermarkUnixNano: mW.UnixNano()})
		}, codeMetricsDisabled, func(t *testing.T, m *metricsFixture, _ callResult) {
			if c := m.store.Calls(); len(c) != 0 {
				t.Errorf("store calls %v; want none for a container with no record", c)
			}
		}},
		{"b_every_segment_down", func(m *metricsFixture) {
			m.store.Fail = queryFails(fmt.Errorf("%w: refused", metricstore.ErrUnavailable), 0)
		}, codeMetricsUnavailable, nil},
		{"c_busy", func(m *metricsFixture) {
			m.store.Fail = queryFails(metricstore.ErrBusy, 0)
		}, codeBusy, func(t *testing.T, m *metricsFixture, res callResult) {
			if !strings.Contains(res.text, "your share of the metric stores' reads") || m.state.Reads() != 2 {
				t.Errorf("text %q after %d Range attempts; want the metric stores' busy text after exactly 2", res.text, m.state.Reads())
			}
		}},
		{"d_raw_down", func(m *metricsFixture) {
			m.store.Fail = queryFails(fmt.Errorf("%w: refused", metricstore.ErrUnavailable), metricstore.Raw)
		}, "", func(t *testing.T, _ *metricsFixture, res callResult) {
			var out statsHistoryOut
			res.ok(t, "raw down", &out)
			if len(out.Segments) != 2 || out.Segments[0].Status != segmentOK || out.Segments[1].Tier != "raw" ||
				out.Segments[1].Status != segmentUnavailable || len(out.Points) != 60 || !allNull(out.Points[58]) ||
				!allNull(out.Points[59]) || out.Coverage != 0.033 || out.CPUPercent == nil || out.CPUPercent.Latest != 50 {
				t.Errorf("reply %s; want rollup ok, raw unavailable, points 58-59 null, coverage 0.033, cpu latest 50", res.structured)
			}
		}},
	} {
		t.Run(r.name, func(t *testing.T) {
			m := monthServer(t, r.setup)
			res := m.call(t, toolGetContainerStatsHistory, monthCall)
			outcome := r.code
			if r.code == "" {
				outcome = outcomePartial
			} else {
				res.refused(t, r.name, r.code)
			}
			if r.check != nil {
				r.check(t, m, res)
			}
			if rec := m.lastCall(t, 1); rec["tool"] != toolGetContainerStatsHistory || rec["outcome"] != outcome {
				t.Errorf("log record %v; want tool %s, outcome %s", rec, toolGetContainerStatsHistory, outcome)
			}
		})
	}
}

// T5 — points outside 10–60 and a range over 366 days are refused with their fixed texts before
// anything is resolved or read (AC6; D1, D12, D20).
func TestStatsHistoryArguments(t *testing.T) {
	m := monthServer(t, nil)
	until := mNow.Truncate(24 * time.Hour)
	for _, r := range []struct {
		name string
		args map[string]any
		text string
	}{
		{"a_points_9", dayArgs(map[string]any{"points": 9}), "invalid_arguments: points must be 10 to 60"},
		{"b_points_61", dayArgs(map[string]any{"points": 61}), "invalid_arguments: points must be 10 to 60"},
		{"c_367_days", map[string]any{"since": until.Add(-367 * 24 * time.Hour).Format(time.RFC3339), "until": until.Format(time.RFC3339)},
			"invalid_arguments: since must be before until, and at most 366 days before it"},
	} {
		r.args["container"], r.args["host"] = "web", "h1"
		res := m.call(t, toolGetContainerStatsHistory, r.args)
		if !res.isError || res.text != r.text {
			t.Errorf("%s: %s; want %q", r.name, res.raw, r.text)
		}
		m.untouched(t, r.name)
	}
	m.reg.mu.Lock()
	defer m.reg.mu.Unlock()
	if m.reg.calls != 0 || len(m.authz.seen()) != 0 {
		t.Errorf("%d registry calls, authz checks %v; want nothing resolved", m.reg.calls, m.authz.seen())
	}
}

// The chain fixture (spec L2-M4-B10 §10 T21–T23): on h1, web (created 11:17 on 11-24) and its linked
// predecessor (created 06:30, inside dayArgs' range), both recorded; the store answers CPU 0.25 for
// the predecessor only, so every value in a reply is the predecessor's.
var (
	olderWebID   = hexID("12", '1')
	webCreated   = time.Date(2026, 11, 24, 11, 17, 0, 0, time.UTC)
	olderCreated = time.Date(2026, 11, 24, 6, 30, 0, 0, time.UTC)
)

func chainServer(t *testing.T, archive bool, setup func(m *metricsFixture)) *metricsFixture {
	t.Helper()
	return monthServer(t, func(m *metricsFixture) {
		if archive {
			withArchive(t, m.toolFixture)
			rec := func(id string, created, last time.Time) *messagingv1.ArchiveState_ContainerRecord {
				return historytest.Record(id, historytest.Container("web", "p", "web", 1, false, created.UnixNano()), created.UnixNano()+1, last.UnixNano(), 0)
			}
			m.state2().Put("h1", rec(webID, webCreated, webCreated.Add(time.Hour)), rec(olderWebID, olderCreated, webCreated.Add(-time.Minute)))
		}
		doc := recorded("h1", webID, 0)
		doc.Containers = append(doc.Containers, &messagingv1.MetricsState_ContainerRecord{ContainerId: olderWebID, LastSeenUnixNano: 1})
		m.state.Set("h1", doc)
		m.store.Range = func(_ metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
			s := metricstore.Series{Scope: q.Scope}
			if q.Scope.ContainerID == olderWebID && q.Name == "container_cpu_usage_seconds_total" {
				for at := q.Start; !at.After(q.End); at = at.Add(q.Step) {
					s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: at.UnixMilli(), Value: 0.25})
				}
			}
			return []metricstore.Series{s}, nil
		}
		if setup != nil {
			setup(m)
		}
	})
}

// state2 is the archive's state fake (the metrics fixture's state is the metrics document's).
func (m *metricsFixture) state2() *historytest.State { return m.toolFixture.state }

// scopes is the distinct container ids the store was queried for.
func (m *metricsFixture) scopes() []string {
	var out []string
	for _, c := range m.store.Calls() {
		if !slices.Contains(out, c.Scope.ContainerID) {
			out = append(out, c.Scope.ContainerID)
		}
	}
	return out
}

// T21 (AC7, AC1; D3, D13) — by default the reply follows the chain: containers newest first with
// their spans, startReason, and coverage and the summaries over the predecessor's points.
func TestStatsHistoryChainMCP(t *testing.T) {
	m := chainServer(t, true, nil)
	res := m.call(t, toolGetContainerStatsHistory, dayArgs(map[string]any{"container": "web"}))
	var out statsHistoryOut
	res.ok(t, "chain", &out)
	str := func(p *string) string {
		if p == nil {
			return "null"
		}
		return *p
	}
	var cs []string
	for _, c := range out.Containers {
		cs = append(cs, c.ContainerID[:2]+" "+str(c.From)+" "+str(c.To))
	}
	covered := 0
	for _, p := range out.Points {
		at, _ := time.Parse(time.RFC3339, p.Time)
		if (p.CPUPercent != nil) != !at.After(webCreated) {
			t.Errorf("point %s cpu %v; want the predecessor's value exactly where it owns the point", p.Time, p.CPUPercent)
		}
		if p.CPUPercent != nil {
			covered++
		}
	}
	want := []string{"ab 2026-11-24T11:17:00Z null", "12 2026-11-24T06:30:00Z 2026-11-24T11:17:00Z"}
	if !slices.Equal(cs, want) || out.StartReason != "container-start" || covered == 0 || covered == len(out.Points) ||
		out.Coverage != math.Round(1000*float64(covered)/float64(len(out.Points)))/1000 ||
		!equalSummary(out.CPUPercent, &metricSummary{Latest: 25, Min: 25, Avg: 25, Max: 25}) {
		t.Errorf("reply %s; want containers %q, container-start, coverage %d/%d and CPU 25 from the predecessor", res.structured, want, covered, len(out.Points))
	}
}

// T22, T23 (AC7, AC1; D10, D11) — chain=false, a container the archive does not know, the archive
// off and the archive unreadable all give today's reply: no chain key, only the path scope queried.
func TestStatsHistoryChainOffMCP(t *testing.T) {
	for _, r := range []struct {
		name    string
		archive bool
		args    map[string]any
		setup   func(m *metricsFixture)
	}{
		{"T22a_chain_false", true, map[string]any{"container": "web", "chain": false}, nil},
		{"T22b_not_archived", true, map[string]any{"container": "web"}, func(m *metricsFixture) { m.state2().Put("h1") }},
		{"T23a_archive_off", false, map[string]any{"container": "web"}, nil},
		{"T23b_archive_unreadable", true, map[string]any{"container": "web"}, func(m *metricsFixture) { m.stateErr["h1"] = errors.New("direct get: timeout") }},
	} {
		t.Run(r.name, func(t *testing.T) {
			m := chainServer(t, r.archive, r.setup)
			res := m.call(t, toolGetContainerStatsHistory, dayArgs(r.args))
			var out statsHistoryOut
			res.ok(t, r.name, &out)
			for _, k := range []string{`"containers"`, `"startReason"`, `"candidates"`} {
				if strings.Contains(string(res.structured), k) {
					t.Errorf("reply carries %s: %s", k, res.structured)
				}
			}
			if s := m.scopes(); !slices.Equal(s, []string{webID}) || out.CPUPercent != nil {
				t.Errorf("queried %d ids, cpu %+v; want only web's, which has no data", len(s), out.CPUPercent)
			}
			if rec := m.lastCall(t, 1); rec["outcome"] != outcomeOK {
				t.Errorf("log record %v; want outcome ok", rec)
			}
		})
	}
}
