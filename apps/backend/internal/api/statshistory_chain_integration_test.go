//go:build integration

package api

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstoretest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// queryLog is a reverse proxy in front of one tier that records every query_range form's query.
type queryLog struct {
	mu      sync.Mutex
	queries []string
}

func (l *queryLog) proxy(t *testing.T, target string) string {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	rp := httputil.NewSingleHostReverseProxy(u)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(b)), int64(len(b))
		if v, err := url.ParseQuery(string(b)); err == nil && v.Has("query") {
			l.mu.Lock()
			l.queries = append(l.queries, v.Get("query"))
			l.mu.Unlock()
		}
		rp.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// chainSamples is one container sampled every 10 s over [from, to]: CPU at cpu cores, network at rx
// and 0.3·rx B/s, memory around mem, a fixed limit and CPU count.
func chainSamples(scope metricstore.Scope, from, to time.Time, cpu, rx, mem, limit, cpus float64) []metricstore.Series {
	var at []time.Time
	for t := from; !t.After(to); t = t.Add(10 * time.Second) {
		at = append(at, t)
	}
	el := func(i int) float64 { return at[i].Sub(from).Seconds() }
	return []metricstore.Series{
		series("container_cpu_usage_seconds_total", scope, at, func(i int) float64 { return cpu * el(i) }),
		series("container_memory_working_set_bytes", scope, at, func(i int) float64 { return mem + mem/100*math.Sin(float64(i)/7) }),
		series("container_spec_memory_limit_bytes", scope, at, func(int) float64 { return limit }),
		series("container_network_receive_bytes_total", scope, at, func(i int) float64 { return rx * el(i) }),
		series("container_network_transmit_bytes_total", scope, at, func(i int) float64 { return 0.3 * rx * el(i) }),
		series("container_online_cpus", scope, at, func(int) float64 { return cpus }),
	}
}

// T19, T20 (AC6, AC1; spec L2-M4-B10 D2–D4, D14) — two linked containers across a recreate at R,
// read over 24 h at 300 points through the real route against both pinned tiers: one grid whose
// every value is its owner's window aggregate of that container's exported samples (the window
// containing R is the newer's), and a query log holding only selectors pinned to one member.
func TestStatsHistoryChainIntegration(t *testing.T) {
	g := newMetricsRig(t)
	raw, rollup := &queryLog{}, &queryLog{}
	cfg, err := metricstore.FromEnv(itMetrics.tiers.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	cfg.RawURL, cfg.RollupURL = raw.proxy(t, cfg.RawURL), rollup.proxy(t, cfg.RollupURL)
	proxied, err := metricstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := metricstore.NewReader(proxied, g.state, metricstore.ReaderConfig{RawRetention: 30 * 24 * time.Hour, RollupResolution: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	g.deps.MetricsHistory = reader
	g.h = newHandler(g.deps, protectedRoutes(g.deps))

	now := time.Now().UTC()
	step := 5 * time.Minute
	to := now.Truncate(step).Add(-step)
	from := to.Add(-24 * time.Hour)
	recreate := now.Add(-6 * time.Hour).Truncate(step).Add(137 * time.Second)
	a := metricstore.Scope{HostID: "host_01", ContainerID: metricstoretest.RandomHex(32)}
	b := metricstore.Scope{HostID: "host_01", ContainerID: metricstoretest.RandomHex(32)}
	aStart, bEnd := now.Add(-30*time.Hour).Truncate(time.Second), now.Add(-2*time.Minute)
	g.load(t, metricstore.Raw, a, chainSamples(a, aStart, recreate.Add(-3*time.Second), 0.2, 1000, 1e8, 512<<20, 2))
	g.load(t, metricstore.Raw, b, chainSamples(b, recreate.Add(time.Second), bEnd, 0.6, 3000, 1.1e9, 1<<30, 4))
	g.state.Set("host_01", &messagingv1.MetricsState{HostId: "host_01", UpdatedUnixNano: bEnd.UnixNano(), ResolutionMs: 10_000,
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: a.ContainerID, LastSeenUnixNano: recreate.UnixNano()},
			{ContainerId: b.ContainerID, LastSeenUnixNano: bEnd.UnixNano()}}})
	g.historyFixture.state.Put("host_01", archived(b.ContainerID, recreate, bEnd), archived(a.ContainerID, aStart, recreate.Add(-time.Second)))

	res, body := serve(g.h, http.MethodGet, statsPath("host_01", b.ContainerID, "from="+from.Format(time.RFC3339)+"&to="+to.Format(time.RFC3339)+"&points=300"),
		"", "", g.cookie)
	var h struct {
		itHistory
		Containers []struct {
			ContainerID string  `json:"containerId"`
			From        *string `json:"from"`
		} `json:"containers"`
		StartReason *string `json:"startReason"`
	}
	if res.StatusCode != http.StatusOK || json.Unmarshal([]byte(body), &h) != nil {
		t.Fatalf("history: %d %.500s", res.StatusCode, body)
	}
	if len(h.Containers) != 2 || h.Containers[0].ContainerID != b.ContainerID || h.Containers[1].ContainerID != a.ContainerID ||
		h.Containers[0].From == nil || *h.Containers[0].From != recreate.Format(time.RFC3339Nano) || h.StartReason != nil ||
		h.StepSeconds != int64(step/time.Second) || len(h.Times) != 288 {
		t.Fatalf("containers %+v startReason %v step %d, %d times; want [B from R, A], no reason, 300 s, 288 points", h.Containers, h.StartReason, h.StepSeconds, len(h.Times))
	}
	h.full(t, "chain")

	exported := map[string][]metricstore.Sample{} // memory samples per container, as the store holds them
	for _, s := range []metricstore.Scope{a, b} {
		ss, err := g.client.Export(t.Context(), metricstore.Raw, s, aStart.Add(-time.Hour), now)
		if err != nil {
			t.Fatal(err)
		}
		for _, x := range ss {
			if x.Name == "container_memory_working_set_bytes" {
				exported[s.ContainerID] = x.Samples
			}
		}
	}
	type rates struct{ cpu, rx, limit, cpus float64 }
	want := map[string]rates{a.ContainerID: {20, 1000, 512 << 20, 2}, b.ContainerID: {60, 3000, 1 << 30, 4}}
	near := func(got *float64, w, rel float64) bool {
		return got != nil && math.Abs(*got-w) <= rel*math.Max(1, math.Abs(w))
	}
	straddled := 0
	for i, ts := range h.Times {
		at, _ := time.Parse(time.RFC3339, ts)
		owner := a.ContainerID
		if at.After(recreate) {
			owner = b.ContainerID
		}
		straddle := at.After(recreate) && !at.Add(-step).After(recreate)
		var sum, peak float64
		n := 0
		for _, s := range exported[owner] {
			if s.UnixMilli > at.Add(-step).UnixMilli() && s.UnixMilli <= at.UnixMilli() {
				sum, peak, n = sum+s.Value, max(peak, s.Value), n+1
			}
		}
		w := want[owner]
		ok := n > 0 && near(h.MemoryBytes.Avg[i], sum/float64(n), 1e-9) && near(h.MemoryBytes.Max[i], peak, 1e-9) &&
			near(h.MemoryLimitBytes[i], w.limit, 0) && near(h.OnlineCpus[i], w.cpus, 0)
		if !straddle { // the straddling window holds only part of the newer's counter run
			ok = ok && near(h.CPUPercent.Avg[i], w.cpu, 0.01) && near(h.NetworkRxBytesPerSecond[i], w.rx, 0.01) &&
				near(h.NetworkTxBytesPerSecond[i], 0.3*w.rx, 0.01)
		} else {
			straddled++
		}
		if !ok {
			t.Errorf("point %d at %s (owner %.4s, %d samples): mem avg %v max %v limit %v cpus %v cpu %v rx %v; want mean %v max %v and %+v",
				i, ts, owner, n, val(h.MemoryBytes.Avg[i]), val(h.MemoryBytes.Max[i]), val(h.MemoryLimitBytes[i]), val(h.OnlineCpus[i]),
				val(h.CPUPercent.Avg[i]), val(h.NetworkRxBytesPerSecond[i]), sum/float64(max(n, 1)), peak, w)
		}
	}
	if straddled != 1 {
		t.Errorf("%d grid windows contain the recreate; want 1", straddled)
	}

	t.Run("T20_query_log", func(t *testing.T) {
		sel := regexp.MustCompile(`\{[^}]*\}`)
		pinned := map[string]string{}
		for _, s := range []metricstore.Scope{a, b} {
			pinned[`{host_id="host_01",container_id="`+s.ContainerID+`"}`] = s.ContainerID
		}
		queried := map[string]bool{}
		all := append(slices.Clone(raw.queries), rollup.queries...)
		for _, q := range all {
			ids := map[string]bool{}
			for _, m := range sel.FindAllString(q, -1) {
				id, ok := pinned[m]
				if !ok {
					t.Errorf("query %q holds selector %q, not one member's {host_id, container_id}", q, m)
				}
				ids[id] = true
			}
			if len(ids) != 1 {
				t.Errorf("query %q names %d ids; want exactly one", q, len(ids))
			}
			for id := range ids {
				queried[id] = true
			}
		}
		if len(all) == 0 || !queried[a.ContainerID] || !queried[b.ContainerID] || len(queried) != 2 {
			t.Errorf("%d queries over %d ids; want both members queried and no other", len(all), len(queried))
		}
	})
}

func val(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}
