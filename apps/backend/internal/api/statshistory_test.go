package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The stats-history fixture's clock: W = now − 25 h, so 10 h at 10 points around W is two
// segments, rollup 05:00–09:00 and raw 10:00–14:00.
var (
	sNow = time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	sW   = sNow.Add(-25 * time.Hour)
)

// newMetricsReader is a real Reader over the fakes, its tier rule on scope §5.1's defaults.
func newMetricsReader(t *testing.T, store *metricstorefake.Store, st *metricstorefake.State) *metricstore.Reader {
	t.Helper()
	r, err := metricstore.NewReader(store, st, metricstore.ReaderConfig{RawRetention: 30 * 24 * time.Hour, RollupResolution: time.Minute,
		Now: func() time.Time { return sNow }})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

type statsHistoryFixture struct {
	*resourceFixture
	store *metricstorefake.Store
	state *metricstorefake.State
}

// newStatsHistoryFixture records containerID on host_01 (resolution 1 s, watermark sW) and answers
// queries from data, keyed "<tier> <func> <name>" with index/value pairs on the 10-point grid.
func newStatsHistoryFixture(t *testing.T, data map[string][]float64) *statsHistoryFixture {
	t.Helper()
	f := &statsHistoryFixture{resourceFixture: newResourceFixture(t), store: metricstorefake.New(), state: metricstorefake.NewState()}
	f.state.Set("host_01", &messagingv1.MetricsState{HostId: "host_01", UpdatedUnixNano: 1, ResolutionMs: 1000, RollupWatermarkUnixNano: sW.UnixNano(),
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: containerID, LastSeenUnixNano: sW.UnixNano()}}})
	f.store.Range = func(tier metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
		kv := data[tier.String()+" "+q.Func.String()+" "+q.Name]
		if kv == nil {
			return nil, nil
		}
		s := metricstore.Series{Scope: q.Scope}
		for i := 0; i+1 < len(kv); i += 2 {
			s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: sW.Add(time.Duration(kv[i]-4) * time.Hour).UnixMilli(), Value: kv[i+1]})
		}
		return []metricstore.Series{s}, nil
	}
	f.deps.MetricsHistory = newMetricsReader(t, f.store, f.state)
	return f
}

func statsPath(host, id, query string) string {
	return "/api/v1/hosts/" + host + "/containers/" + id + "/stats/history?" + query
}

const statsQuery = "from=2026-11-24T04:00:00Z&to=2026-11-24T14:00:00Z&points=10"

// logLines are the non-request lines of a fixture's log.
func logLines(logs string) []map[string]any {
	var out []map[string]any
	for _, raw := range strings.Split(logs, "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(raw), &m) == nil && m["msg"] != "http request" {
			out = append(out, m)
		}
	}
	return out
}

// T8 (AC4, AC3; §6.10, D25) — the stats-history route through the real route table: the exact body
// with its two segments and nulls; a down tier is an "unavailable" segment with one line; whole-
// request outcomes map to their codes and lines; nothing reaches the state or the stores before the
// registry; a cancelled client gets nothing.
func TestStatsHistoryRoute(t *testing.T) {
	data := map[string][]float64{
		"rollup rate container_cpu_usage_seconds_total":               {0, 0.125},
		"rollup avg_over_time container_memory_working_set_bytes:avg": {0, 104857600},
		"rollup last_over_time container_online_cpus":                 {0, 2},
		"raw rate container_cpu_usage_seconds_total":                  {5, 0.5},
		"raw rollup_rate container_cpu_usage_seconds_total":           {5, 0.75},
		"raw last_over_time container_spec_memory_limit_bytes":        {9, 536870912},
		"raw rate container_network_receive_bytes_total":              {5, 1200.5},
	}
	times := make([]string, 10)
	for i := range times {
		times[i] = `"` + sW.Add(time.Duration(i-4)*time.Hour).Format(time.RFC3339) + `"`
	}
	n := func(vals ...string) string { // 10 values, null unless given as index=value
		out := make([]string, 10)
		for i := range out {
			out[i] = "null"
		}
		for _, v := range vals {
			var i int
			var s string
			_, _ = fmt.Sscanf(strings.Replace(v, "=", " ", 1), "%d %s", &i, &s)
			out[i] = s
		}
		return "[" + strings.Join(out, ",") + "]"
	}
	segs := func(rollup, raw string) string {
		return `[{"from":"2026-11-24T04:00:00Z","to":"2026-11-24T09:00:00Z","stepSeconds":3600,"tier":"rollup","status":"` + rollup + `"},` +
			`{"from":"2026-11-24T09:00:00Z","to":"2026-11-24T14:00:00Z","stepSeconds":3600,"tier":"raw","status":"` + raw + `"}]`
	}
	body := func(rollup string, cpuAvg, cpuMax, memAvg, memMax, cpus string) string {
		return `{"version":1,"from":"2026-11-24T04:00:00Z","to":"2026-11-24T14:00:00Z","stepSeconds":3600,"segments":` + segs(rollup, "ok") +
			`,"times":[` + strings.Join(times, ",") + `],"cpuPercent":{"avg":` + cpuAvg + `,"max":` + cpuMax + `},"memoryBytes":{"avg":` + memAvg +
			`,"max":` + memMax + `},"memoryLimitBytes":` + n("9=536870912") + `,"networkRxBytesPerSecond":` + n("5=1200.5") +
			`,"networkTxBytesPerSecond":` + n() + `,"onlineCpus":` + cpus + `}`
	}
	errBody := func(code string) string { return `{"version":1,"error":"` + code + `"}` }
	short := "0123456789ab"
	for _, r := range []struct {
		name         string
		path         string
		nilReader    bool
		stateErr     error
		noRecord     bool
		fail         map[metricstore.Tier]error
		status       int
		body         string
		reads, calls int
		lines        []string // "LEVEL msg[ tier]"
	}{
		{name: "a two segments", path: statsPath("host_01", containerID, statsQuery), status: 200, reads: 1, calls: 18,
			body: body("ok", n("0=12.5", "5=50"), n("0=12.5", "5=75"), n("0=104857600"), n("0=104857600"), n("0=2"))},
		{name: "b rollup down", path: statsPath("host_01", containerID, statsQuery), fail: map[metricstore.Tier]error{metricstore.Rollup: metricstore.ErrUnavailable},
			status: 200, reads: 1, calls: 11, body: body("unavailable", n("5=50"), n("5=75"), n(), n(), n()),
			lines: []string{"WARN " + msgMetricsSegmentUnavailable + " rollup"}},
		{name: "c all down", path: statsPath("host_01", containerID, statsQuery), fail: map[metricstore.Tier]error{metricstore.Rollup: metricstore.ErrUnavailable,
			metricstore.Raw: metricstore.ErrQueryTimeout}, status: 503, body: errBody("metrics_unavailable"), reads: 1, calls: 2,
			lines: []string{"WARN " + msgMetricsHistoryUnavailable}},
		{name: "d busy", path: statsPath("host_01", containerID, statsQuery), fail: map[metricstore.Tier]error{metricstore.Raw: metricstore.ErrBusy},
			status: 503, body: errBody("busy"), reads: 1, calls: 9},
		{name: "e credentials refused", path: statsPath("host_01", containerID, statsQuery), fail: map[metricstore.Tier]error{metricstore.Rollup: metricstore.ErrAuth,
			metricstore.Raw: metricstore.ErrAuth}, status: 503, body: errBody("metrics_unavailable"), reads: 1, calls: 2,
			lines: []string{"ERROR " + msgMetricsAuthRefused}},
		{name: "f state down", path: statsPath("host_01", containerID, statsQuery), stateErr: metricstore.ErrStateUnavailable,
			status: 503, body: errBody("metrics_unavailable"), reads: 1, lines: []string{"WARN " + msgMetricsHistoryUnavailable}},
		{name: "g no record", path: statsPath("host_01", containerID, statsQuery), noRecord: true, status: 404, body: errBody("metrics_disabled"), reads: 1},
		{name: "g no document", path: statsPath("host_02", containerID, statsQuery), status: 404, body: errBody("metrics_disabled"), reads: 1},
		{name: "h unregistered host", path: statsPath("host_09", containerID, statsQuery), status: 404, body: errBody("host_not_found")},
		{name: "i short container id", path: statsPath("host_01", short, statsQuery), status: 400, body: errBody("invalid_container_id")},
		{name: "j nil reader", path: statsPath("host_01", containerID, statsQuery), nilReader: true, status: 500, body: errBody("internal_error")},
	} {
		f := newStatsHistoryFixture(t, data)
		if r.noRecord {
			f.state.Set("host_01", &messagingv1.MetricsState{HostId: "host_01", UpdatedUnixNano: 1})
		}
		f.state.Fail("host_01", r.stateErr)
		f.store.Fail = func(_ string, tier metricstore.Tier) error { return r.fail[tier] }
		if r.nilReader {
			f.deps.MetricsHistory = nil
		}
		res, got := serve(newHandler(f.deps, protectedRoutes(f.deps)), http.MethodGet, r.path, "", "", f.cookie)
		if res.StatusCode != r.status || strings.TrimSpace(got) != r.body || res.Header.Get("Cache-Control") != "no-store" {
			t.Errorf("%s: %d %s (Cache-Control %q)\nwant %d %s, no-store", r.name, res.StatusCode, got, res.Header.Get("Cache-Control"), r.status, r.body)
		}
		if reads, calls := f.state.Reads(), len(f.store.Calls()); reads != r.reads || calls != r.calls {
			t.Errorf("%s: %d state reads, %d store calls; want %d, %d", r.name, reads, calls, r.reads, r.calls)
		}
		var lines []string
		for _, l := range logLines(f.logs.String()) {
			s := fmt.Sprint(l["level"], " ", l["msg"])
			if tier, ok := l[keyMetricsTier]; ok {
				s += fmt.Sprint(" ", tier)
			}
			lines = append(lines, s)
			if l["host_id"] != r.path[len("/api/v1/hosts/"):len("/api/v1/hosts/")+7] || l["container_id"] == nil || l["error"] == nil {
				t.Errorf("%s: line %v lacks the ids or the error", r.name, l)
			}
		}
		if strings.Join(lines, "|") != strings.Join(r.lines, "|") {
			t.Errorf("%s: lines %q; want %q", r.name, lines, r.lines)
		}
	}

	// k: a client that goes away mid-request gets nothing written.
	f := newStatsHistoryFixture(t, data)
	ctx, cancel := context.WithCancel(context.Background())
	f.store.Fail = func(string, metricstore.Tier) error { cancel(); return context.Canceled }
	req := httptest.NewRequest(http.MethodGet, statsPath("host_01", containerID, statsQuery), nil).WithContext(ctx)
	req.AddCookie(f.cookie)
	rec := httptest.NewRecorder()
	newHandler(f.deps, protectedRoutes(f.deps)).ServeHTTP(rec, req)
	if rec.Body.Len() != 0 {
		t.Errorf("k cancelled: wrote %d %q; want nothing", rec.Code, rec.Body.String())
	}
}

// T9 (AC4, AC1; D10) — every bound is refused with its own code, first failing key in order, before
// any state or store read, and never clamped: the reader gets the given points and range.
func TestStatsHistoryBoundsRejected(t *testing.T) {
	f := newStatsHistoryFixture(t, nil)
	f.state.Set("host_01", &messagingv1.MetricsState{HostId: "host_01", UpdatedUnixNano: 1, ResolutionMs: 1000, // W 0: raw only
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: containerID, LastSeenUnixNano: 1}}})
	h := newHandler(f.deps, protectedRoutes(f.deps))
	const from, to = "2026-11-24T00:00:00Z", "2026-11-24T02:46:40Z" // 10,000 s from midnight
	q := func(kv ...string) string {
		v := url.Values{}
		for i := 0; i+1 < len(kv); i += 2 {
			v.Set(kv[i], kv[i+1])
		}
		return v.Encode()
	}
	for _, r := range []struct{ query, code string }{
		{q("to", to), "invalid_from"}, {q("from", "abc", "to", to), "invalid_from"}, {q("from", "1969-12-31T23:59:59Z", "to", to), "invalid_from"},
		{q("from", from, "to", "abc"), "invalid_to"},
		{q("from", from, "to", to, "points", "9"), "invalid_points"}, {q("from", from, "to", to, "points", "1001"), "invalid_points"},
		{q("from", from, "to", to, "points", "abc"), "invalid_points"}, {q("from", from, "to", to, "points", "+10"), "invalid_points"},
		{q("from", from, "to", to, "points", "10.0"), "invalid_points"},
		{q("from", from, "to", from), "invalid_range"}, {q("from", to, "to", from), "invalid_range"},
		{q("from", "2025-11-22T23:59:59Z", "to", "2026-11-24T00:00:00Z"), "invalid_range"}, // 366 d + 1 s
		{q("from", "x", "to", to, "points", "1"), "invalid_from"},                          // the first failing key
	} {
		res, body := serve(h, http.MethodGet, statsPath("host_01", containerID, r.query), "", "", f.cookie)
		if want := `{"version":1,"error":"` + r.code + `"}`; res.StatusCode != 400 || strings.TrimSpace(body) != want {
			t.Errorf("%s: %d %s; want 400 %s", r.query, res.StatusCode, body, want)
		}
	}
	if reads, calls := f.state.Reads(), len(f.store.Calls()); reads != 0 || calls != 0 {
		t.Fatalf("refused queries made %d state reads and %d store calls; want none", reads, calls)
	}
	// L2-M2-B08 T11 (AC2 f; D4) — a range holding no step multiple at the host's 2 s floor is refused
	// after the state read, with no store call.
	res, body := serve(h, http.MethodGet, statsPath("host_01", containerID, q("from", "2026-11-24T00:00:01Z", "to", "2026-11-24T00:00:01.5Z")), "", "", f.cookie)
	if res.StatusCode != 400 || strings.TrimSpace(body) != `{"version":1,"error":"invalid_range"}` {
		t.Errorf("a sub-step range: %d %s; want 400 invalid_range", res.StatusCode, body)
	}
	if reads, calls := f.state.Reads(), len(f.store.Calls()); reads != 1 || calls != 0 {
		t.Fatalf("a sub-step range made %d state reads and %d store calls; want 1 and none", reads, calls)
	}
	for _, r := range []struct { // the step multiples in (from, to] (L2-M2-B08 T10; D2)
		query string
		step  time.Duration
		n     int
	}{
		{q("from", from, "to", to, "points", "10"), 30 * time.Minute, 5},
		{q("from", from, "to", to, "points", "1000"), 10 * time.Second, 1000},
		{q("from", from, "to", to), time.Minute, 166},                                                              // points absent: 300
		{q("from", "2025-11-23T00:00:00Z", "to", "2026-11-24T00:00:00Z", "points", "10"), 37 * 24 * time.Hour, 10}, // exactly 366 d: 37 d fits at the floor count
	} {
		res, body := serve(h, http.MethodGet, statsPath("host_01", containerID, r.query), "", "", f.cookie)
		var got struct {
			StepSeconds int64    `json:"stepSeconds"`
			Times       []string `json:"times"`
		}
		if res.StatusCode != 200 || json.Unmarshal([]byte(body), &got) != nil || got.StepSeconds != int64(r.step/time.Second) || len(got.Times) != r.n {
			t.Errorf("%s: %d step %d, %d points; want 200 at %v with %d points: %s", r.query, res.StatusCode, got.StepSeconds, len(got.Times), r.step, r.n, body)
		}
	}
}

// T10 (AC4, AC1; invariant 3) — an offline host's history is served with no agent request and no
// liveness read.
func TestStatsHistoryServedForOfflineHost(t *testing.T) {
	f := newStatsHistoryFixture(t, map[string][]float64{"raw rate container_cpu_usage_seconds_total": {5, 0.5}})
	f.status.script(map[string]agents.State{"host_01": {Status: agents.StatusOffline}}, nil)
	f.agent.script(agentScript{err: fmt.Errorf("an agent request on the history route")})
	res, body := serve(newHandler(f.deps, protectedRoutes(f.deps)), http.MethodGet, statsPath("host_01", containerID, statsQuery), "", "", f.cookie)
	if res.StatusCode != 200 || !strings.Contains(body, `"avg":[null,null,null,null,null,50,`) {
		t.Errorf("offline host: %d %s; want 200 with the stored history", res.StatusCode, body)
	}
	if calls, asked := f.agent.take(), f.status.take(); len(calls) != 0 || len(asked) != 0 {
		t.Errorf("the history route made agent calls %v and liveness reads %v; want none", calls, asked)
	}
}
