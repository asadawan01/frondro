//go:build integration

package api

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstoretest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The metrics history against both pinned metric tiers (spec L2-M2-B05 §10 T13, T14; D17): series go
// in through the real Client, the metrics state is the in-memory fake (natsstate's T7 covers the
// NATS read), and every request runs through the real route table with a real session. One pair of
// tiers per test binary, removed by history_integration_test.go's TestMain; a missing Docker or
// image skips as blocked, which is not a pass.

var itMetrics struct {
	once    sync.Once
	tiers   *metricstoretest.Tiers
	blocked string
	err     error
}

type metricsRig struct {
	*historyFixture
	client *metricstore.Client
	del    metricstore.Deleter
	state  *metricstorefake.State
	h      http.Handler
}

func newMetricsRig(t *testing.T) *metricsRig {
	t.Helper()
	itMetrics.once.Do(func() {
		itMetrics.tiers, itMetrics.blocked, itMetrics.err = metricstoretest.Start(docker, "b05-metrics-it")
	})
	switch {
	case itMetrics.blocked != "":
		t.Skip("blocked: " + itMetrics.blocked)
	case itMetrics.err != nil:
		t.Fatalf("starting the metric stores: %v", itMetrics.err)
	}
	cfg, err := metricstore.FromEnv(itMetrics.tiers.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	g := &metricsRig{historyFixture: newHistoryFixture(t, 1000, 0), state: metricstorefake.NewState()}
	if g.client, err = metricstore.New(cfg); err != nil {
		t.Fatal(err)
	}
	if g.del, err = metricstore.NewDeleter(cfg, itMetrics.tiers.KeyFile); err != nil {
		t.Fatal(err)
	}
	reader, err := metricstore.NewReader(g.client, g.state, metricstore.ReaderConfig{RawRetention: 30 * 24 * time.Hour, RollupResolution: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	g.deps.Authorizer, g.deps.HistoryDelete = authz.AllowAuthenticated(), &fakeDeleter{}
	g.deps.MetricsHistory, g.deps.MetricsDelete = reader, g.del
	g.h = newHandler(g.deps, protectedRoutes(g.deps))
	return g
}

// load imports series on tier, flushes, and waits until an export of scope shows want samples.
func (g *metricsRig) load(t *testing.T, tier metricstore.Tier, scope metricstore.Scope, series []metricstore.Series) {
	t.Helper()
	want := 0
	for _, s := range series {
		want += len(s.Samples)
	}
	if err := g.client.Import(t.Context(), tier, series); err != nil {
		t.Fatal(err)
	}
	store := map[metricstore.Tier]*metricstoretest.Store{metricstore.Raw: itMetrics.tiers.Raw, metricstore.Rollup: itMetrics.tiers.Rollup}[tier]
	if err := store.ForceFlush(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := 0
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if got = g.exported(t, tier, scope); got == want {
			return
		}
	}
	t.Fatalf("%s shows %d samples of %d", tier, got, want)
}

func (g *metricsRig) exported(t *testing.T, tier metricstore.Tier, scope metricstore.Scope) int {
	t.Helper()
	ss, err := g.client.Export(t.Context(), tier, scope, time.Unix(1, 0), time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, s := range ss {
		n += len(s.Samples)
	}
	return n
}

// synth is a deterministic container at about 1 s with jitter 900–1,100 ms: a CPU counter at
// 0.15–0.35 CPU, memory around 100 MB, network 1000 and 300 B/s, a 512 MiB limit, 2 CPUs.
type synth struct {
	at               []time.Time
	cpu, mem, rx, tx []float64
	maxGap           time.Duration
}

func newSynth(from, to time.Time, seed uint64) synth {
	rng := rand.New(rand.NewPCG(seed, 2)) //nolint:gosec // G404: a fixed seed makes the series reproducible; nothing secret
	var s synth
	var cpu, rx, tx float64
	for t, prev := from, from; !t.After(to); prev, t = t, t.Add(time.Duration(900+rng.IntN(201))*time.Millisecond) {
		dt := t.Sub(prev).Seconds()
		cpu += (0.25 + 0.1*math.Sin(float64(t.Unix())/600)) * dt
		rx, tx = rx+1000*dt, tx+300*dt
		s.at, s.cpu, s.rx, s.tx = append(s.at, t), append(s.cpu, cpu), append(s.rx, rx), append(s.tx, tx)
		s.mem = append(s.mem, 1e8+1e7*math.Sin(float64(t.Unix())/300))
		s.maxGap = max(s.maxGap, t.Sub(prev))
	}
	return s
}

func series(name string, scope metricstore.Scope, at []time.Time, v func(i int) float64) metricstore.Series {
	s := metricstore.Series{Name: name, Scope: scope, Labels: map[string]string{"container_name": "b05-it"}}
	for i, t := range at {
		s.Samples = append(s.Samples, metricstore.Sample{UnixMilli: t.UnixMilli(), Value: v(i)})
	}
	return s
}

func (s synth) raw(scope metricstore.Scope) []metricstore.Series {
	return []metricstore.Series{
		series("container_cpu_usage_seconds_total", scope, s.at, func(i int) float64 { return s.cpu[i] }),
		series("container_memory_working_set_bytes", scope, s.at, func(i int) float64 { return s.mem[i] }),
		series("container_spec_memory_limit_bytes", scope, s.at, func(int) float64 { return 512 << 20 }),
		series("container_network_receive_bytes_total", scope, s.at, func(i int) float64 { return s.rx[i] }),
		series("container_network_transmit_bytes_total", scope, s.at, func(i int) float64 { return s.tx[i] }),
		series("container_online_cpus", scope, s.at, func(int) float64 { return 2 }),
	}
}

// rollup is B03's eight points per 1-minute window (t − 60 s, t] ending at or before w: the counters,
// limit and CPUs last, memory avg and max, and the "prev" CPU peak in percent.
func (s synth) rollup(scope metricstore.Scope, w time.Time) []metricstore.Series {
	var ends []time.Time
	cols := make([][]float64, 8)
	for t := s.at[0].Truncate(time.Minute).Add(time.Minute); !t.After(w); t = t.Add(time.Minute) {
		var idx []int
		for i, at := range s.at {
			if at.After(t.Add(-time.Minute)) && !at.After(t) {
				idx = append(idx, i)
			}
		}
		if len(idx) == 0 {
			continue
		}
		last, sum, mx, peak := idx[len(idx)-1], 0.0, 0.0, 0.0
		for _, i := range idx {
			sum, mx = sum+s.mem[i], max(mx, s.mem[i])
			if i > 0 {
				peak = max(peak, (s.cpu[i]-s.cpu[i-1])/s.at[i].Sub(s.at[i-1]).Seconds()*100)
			}
		}
		ends = append(ends, t)
		for c, v := range []float64{s.cpu[last], peak, sum / float64(len(idx)), mx, 512 << 20, s.rx[last], s.tx[last], 2} {
			cols[c] = append(cols[c], v)
		}
	}
	var out []metricstore.Series
	for c, name := range []string{"container_cpu_usage_seconds_total", "container_cpu_usage_peak_percent", "container_memory_working_set_bytes:avg",
		"container_memory_working_set_bytes:max", "container_spec_memory_limit_bytes", "container_network_receive_bytes_total",
		"container_network_transmit_bytes_total", "container_online_cpus"} {
		out = append(out, series(name, scope, ends, func(i int) float64 { return cols[c][i] }))
	}
	return out
}

type itHistory struct {
	StepSeconds int64 `json:"stepSeconds"`
	Segments    []struct {
		From, To, Tier, Status string
	} `json:"segments"`
	Times      []string `json:"times"`
	CPUPercent struct {
		Avg, Max []*float64
	} `json:"cpuPercent"`
	MemoryBytes struct {
		Avg, Max []*float64
	} `json:"memoryBytes"`
	MemoryLimitBytes        []*float64 `json:"memoryLimitBytes"`
	NetworkRxBytesPerSecond []*float64 `json:"networkRxBytesPerSecond"`
	NetworkTxBytesPerSecond []*float64 `json:"networkTxBytesPerSecond"`
	OnlineCpus              []*float64 `json:"onlineCpus"`
}

func (g *metricsRig) history(t *testing.T, id string, from, to time.Time, points string) itHistory {
	t.Helper()
	res, body := serve(g.h, http.MethodGet, statsPath("host_01", id, "from="+from.Format(time.RFC3339)+"&to="+to.Format(time.RFC3339)+"&points="+points),
		"", "", g.cookie)
	var h itHistory
	if res.StatusCode != http.StatusOK || json.Unmarshal([]byte(body), &h) != nil {
		t.Fatalf("history: %d %.500s", res.StatusCode, body)
	}
	return h
}

// full requires every point of every column non-null, and a max never below its avg.
func (h itHistory) full(t *testing.T, name string) {
	t.Helper()
	for col, vs := range map[string][]*float64{"cpu avg": h.CPUPercent.Avg, "cpu max": h.CPUPercent.Max, "mem avg": h.MemoryBytes.Avg,
		"mem max": h.MemoryBytes.Max, "limit": h.MemoryLimitBytes, "rx": h.NetworkRxBytesPerSecond, "tx": h.NetworkTxBytesPerSecond, "cpus": h.OnlineCpus} {
		if len(vs) != len(h.Times) {
			t.Errorf("%s: %s has %d values for %d times", name, col, len(vs), len(h.Times))
		}
		for i, v := range vs {
			if v == nil {
				t.Errorf("%s: %s is null at %s (point %d of %d)", name, col, h.Times[i], i, len(vs))
				break
			}
		}
	}
	for i := range h.Times {
		if a, m := h.CPUPercent.Avg[i], h.CPUPercent.Max[i]; a != nil && m != nil && *m < *a {
			t.Errorf("%s: CPU max %v below avg %v at %s", name, *m, *a, h.Times[i])
		}
	}
}

// T13 (AC1, AC2; D3, D-181, D21–D23) — a range across the seam returns uniform arrays with two
// contiguous segments split at the watermark, no missing point in any column, and a rollup CPU avg
// that agrees with the raw tier's own rate() at the same points within one sample gap ÷ step
// (never asserted equal); a range older than the raw retention reads the rollup tier alone.
func TestStatsHistoryAcrossTiersIntegration(t *testing.T) {
	g := newMetricsRig(t)
	end := time.Now().UTC().Truncate(10 * time.Minute).Add(-10 * time.Minute)
	from, w := end.Add(-3*time.Hour), end.Add(-90*time.Minute)
	id := metricstoretest.RandomHex(32)
	scope := metricstore.Scope{HostID: "host_01", ContainerID: id}
	recent := newSynth(from.Add(-5*time.Minute), end, 1)
	old0 := time.Now().UTC().Add(-60 * 24 * time.Hour).Truncate(time.Hour)
	old := newSynth(old0.Add(-5*time.Minute), old0.Add(time.Hour), 2)
	g.load(t, metricstore.Raw, scope, recent.raw(scope))
	g.load(t, metricstore.Rollup, scope, append(recent.rollup(scope, w), old.rollup(scope, old0.Add(time.Hour))...))
	g.state.Set("host_01", &messagingv1.MetricsState{HostId: "host_01", UpdatedUnixNano: end.UnixNano(), ResolutionMs: 1000,
		NewestSampleUnixNano: end.UnixNano(), RollupWatermarkUnixNano: w.UnixNano(),
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: id, LastSeenUnixNano: end.UnixNano()}}})

	for _, c := range []struct {
		points string
		step   time.Duration
	}{{"300", time.Minute}, {"30", 10 * time.Minute}} {
		h := g.history(t, id, from, end, c.points)
		name := "points=" + c.points
		n, k := int(end.Sub(from)/c.step), int(w.Sub(from)/c.step)
		seg := h.Segments
		if h.StepSeconds != int64(c.step/time.Second) || len(h.Times) != n || len(seg) != 2 || seg[0].Tier != "rollup" || seg[1].Tier != "raw" ||
			seg[0].To != w.Format(time.RFC3339) || seg[1].From != seg[0].To || seg[1].To != end.Format(time.RFC3339) ||
			seg[0].Status != "ok" || seg[1].Status != "ok" {
			t.Fatalf("%s: step %ds, %d times, segments %+v; want %v, %d points, rollup to %v then raw to %v", name, h.StepSeconds, len(h.Times), seg, c.step, n, w, end)
		}
		h.full(t, name)
		raw, err := g.client.QueryRange(t.Context(), "it", metricstore.Raw, metricstore.RangeQuery{Func: metricstore.Rate,
			Name: "container_cpu_usage_seconds_total", Scope: scope, Window: c.step, Step: c.step, Start: from.Add(c.step), End: w})
		if err != nil || len(raw) != 1 {
			t.Fatalf("%s: the raw tier's own rate(): %v, %v", name, raw, err)
		}
		bound, compared, worst := recent.maxGap.Seconds()/c.step.Seconds(), 0, 0.0
		for _, p := range raw[0].Samples {
			i := int(time.UnixMilli(p.UnixMilli).Sub(from)/c.step) - 1
			if i < 0 || i >= k || h.CPUPercent.Avg[i] == nil {
				continue
			}
			rel := math.Abs(*h.CPUPercent.Avg[i]-p.Value*100) / (p.Value * 100)
			worst, compared = max(worst, rel), compared+1
			if rel > bound {
				t.Errorf("%s: rollup CPU avg %v vs raw %v at %s: %.4f%% apart, over maxGap ÷ step = %.4f%%", name,
					*h.CPUPercent.Avg[i], p.Value*100, h.Times[i], rel*100, bound*100)
			}
		}
		if compared != k {
			t.Errorf("%s: compared %d rollup points with the raw tier, want all %d", name, compared, k)
		}
		t.Logf("%s: worst rollup-vs-raw CPU avg %.4f%% against a bound of %.4f%% (max gap %v)", name, worst*100, bound*100, recent.maxGap)
	}

	h := g.history(t, id, old0, old0.Add(time.Hour), "300")
	if h.StepSeconds != 60 || len(h.Times) != 60 || len(h.Segments) != 1 || h.Segments[0].Tier != "rollup" || h.Segments[0].Status != "ok" {
		t.Fatalf("60 days ago: step %ds, %d times, segments %+v; want rollup only at 60 s, 60 points", h.StepSeconds, len(h.Times), h.Segments)
	}
	h.full(t, "60 days ago")
}

// T14 (AC6, AC1; D4–D6) — the admin delete against both pinned tiers: GET reports the series, DELETE
// answers 202 naming both stores, the container's export is empty on both tiers at once, another
// container's is untouched (the delete is pinned to the scope), and GET then reports none.
func TestAdminDeleteBothTiersIntegration(t *testing.T) {
	g := newMetricsRig(t)
	c, d := metricstoretest.RandomHex(32), metricstoretest.RandomHex(32)
	start := time.Now().UTC().Truncate(time.Minute).Add(-70 * time.Minute)
	at := []time.Time{start, start.Add(time.Minute), start.Add(2 * time.Minute)}
	for _, id := range []string{c, d} {
		scope := metricstore.Scope{HostID: "host_01", ContainerID: id}
		s := []metricstore.Series{
			series("container_cpu_usage_seconds_total", scope, at, func(i int) float64 { return float64(10 * i) }),
			series("container_memory_working_set_bytes", scope, at, func(int) float64 { return 1e8 }),
		}
		g.load(t, metricstore.Raw, scope, s)
		g.load(t, metricstore.Rollup, scope, s)
	}
	last := at[2].UnixNano()
	g.state.Set("host_01", &messagingv1.MetricsState{HostId: "host_01", UpdatedUnixNano: last, ResolutionMs: 1000, Containers: []*messagingv1.MetricsState_ContainerRecord{
		{ContainerId: c, LastSeenUnixNano: last, RemovedUnixNano: last + 1}, {ContainerId: d, LastSeenUnixNano: last}}})
	path := "/api/v1/admin/hosts/host_01/containers/" + c + "/logs"
	status := func() string {
		res, body := serve(g.h, http.MethodGet, path, "", "", g.cookie)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("GET: %d %s", res.StatusCode, body)
		}
		return strings.TrimSpace(body)
	}
	if got := status(); got != `{"version":1,"state":"none","logs":"none","metrics":"present"}` {
		t.Errorf("GET before: %s; want metrics present", got)
	}
	before := map[metricstore.Tier]int{}
	for _, tier := range []metricstore.Tier{metricstore.Raw, metricstore.Rollup} {
		before[tier] = g.exported(t, tier, metricstore.Scope{HostID: "host_01", ContainerID: d})
	}
	res, body := serve(g.h, http.MethodDelete, path, "", "", g.cookie)
	if res.StatusCode != http.StatusAccepted || strings.TrimSpace(body) != `{"version":1,"state":"none","logs":"not_recorded","metrics":"deleted"}` {
		t.Fatalf("DELETE: %d %s; want 202 naming both stores", res.StatusCode, body)
	}
	for _, tier := range []metricstore.Tier{metricstore.Raw, metricstore.Rollup} {
		if n := g.exported(t, tier, metricstore.Scope{HostID: "host_01", ContainerID: c}); n != 0 {
			t.Errorf("%s still exports %d samples of the deleted container", tier, n)
		}
		if n := g.exported(t, tier, metricstore.Scope{HostID: "host_01", ContainerID: d}); n != before[tier] || n == 0 {
			t.Errorf("%s exports %d samples of the other container, want its %d", tier, n, before[tier])
		}
	}
	if got := status(); got != `{"version":1,"state":"none","logs":"none","metrics":"none"}` {
		t.Errorf("GET after: %s; want metrics none", got)
	}
}
