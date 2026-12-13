package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const metricsStatusPath = "/api/v1/admin/metrics/status"

// countingState counts the state reads in flight, each held 20 ms.
type countingState struct {
	metricstore.StateSource
	mu             sync.Mutex
	inflight, peak int
}

func (c *countingState) MetricsState(ctx context.Context, h string) (*messagingv1.MetricsState, error) {
	c.mu.Lock()
	c.inflight++
	c.peak = max(c.peak, c.inflight)
	c.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	c.mu.Lock()
	c.inflight--
	c.mu.Unlock()
	return c.StateSource.MetricsState(ctx, h)
}

// T11 (AC5; D7, D12, §6.11) — the Metrics status route: with every source up, the exact body, its
// figures and all five warnings derived here; each source failing on its own marks only its section
// or row, with one line naming the source; the four publisher states; at most 16 state reads in
// flight over 20 hosts; nil sources are 500.
func TestMetricsStatusRoute(t *testing.T) {
	type fixture struct {
		*authFixture
		store  *metricstorefake.Store
		state  *metricstorefake.State
		src    *MetricsStatusSources
		agents statusAgents
	}
	build := func(t *testing.T, registered ...persistence.Host) *fixture {
		f := &fixture{authFixture: newAuthFixture(t, authz.AllowAuthenticated()), store: metricstorefake.New(), state: metricstorefake.NewState()}
		if registered == nil {
			registered = []persistence.Host{{HostID: "host_c", Name: "Gamma"}, {HostID: "host_a", Name: "Alpha"}}
		}
		f.store.SetUsage(metricstore.Raw, metricstore.Usage{DataBytes: 100, FreeBytes: 5000, FloorBytes: 1000, ReadOnly: true,
			StartUnix: sNow.Add(-2 * time.Hour).Unix(), Retention: "30d"})
		f.store.SetUsage(metricstore.Rollup, metricstore.Usage{DataBytes: 2000, FreeBytes: 1500, FloorBytes: 1000, Retention: "100y"})
		f.state.Set("host_a", &messagingv1.MetricsState{HostId: "host_a", UpdatedUnixNano: 1, ResolutionMs: 1000,
			NewestSampleUnixNano: sNow.Add(-4500 * time.Millisecond).UnixNano(), RollupWatermarkUnixNano: sW.UnixNano(),
			Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: "a"}, {ContainerId: "b"}}})
		f.agents = statusAgents{
			"host_a": {HostID: "host_a", ReceivedAt: tHeartbeat, Metrics: agents.MetricsPublisher{Reported: true, ResolutionMs: 1000, BatchesPublishedTotal: 10}},
			"host_c": {HostID: "host_c", ReceivedAt: tHeartbeat},
		}
		f.src = &MetricsStatusSources{Usage: f.store, State: f.state, RollupMaxDisk: 1000,
			Stream: func(context.Context) (jetstream.StreamFill, error) {
				return jetstream.StreamFill{Bytes: 1234, Msgs: 5, MaxBytes: 256 << 20, MaxAge: 12 * time.Hour}, nil
			},
			Writer: func(context.Context) (metricstore.WriterStatus, error) {
				return metricstore.WriterStatus{BudgetExceeded: true, GapWindows: map[string]uint64{"host_a": 4}}, nil
			},
			AuthRetries: func() (uint64, uint64) { return 3, 1 }}
		f.deps.Hosts, f.deps.AgentRecords, f.deps.MetricsStatus = hosts.NewRegistry(statusHosts(registered)), f.agents, f.src
		return f
	}
	get := func(t *testing.T, f *fixture) (int, string, metricsStatusBody, []string) {
		t.Helper()
		ms := &metricsStatusHandlers{log: f.deps.Logger, hosts: f.deps.Hosts, agents: f.deps.AgentRecords, src: f.deps.MetricsStatus,
			now: func() time.Time { return sNow }}
		h := newHandler(f.deps, []apiRoute{{"GET " + metricsStatusPath, http.HandlerFunc(ms.status)}}) // the admin scope: adminGuard
		res, raw := serve(h, http.MethodGet, metricsStatusPath, "", "", sessionFor(t, f.sessions, "admin"))
		var b metricsStatusBody
		_ = json.Unmarshal([]byte(raw), &b)
		var sources []string
		for _, l := range logLines(f.logs.String()) {
			if l["msg"] == msgMetricsSourceUnavailable {
				sources = append(sources, fmt.Sprint(l[keyArchiveSource], l["host_id"]))
			}
		}
		return res.StatusCode, strings.TrimSpace(raw), b, sources
	}

	t.Run("a all ok", func(t *testing.T) {
		code, raw, _, sources := get(t, build(t))
		want := `{"version":1,"generatedAt":"2026-11-25T10:00:00Z","tiers":{` +
			`"raw":{"status":"ok","dataBytes":100,"freeBytes":5000,"floorBytes":1000,"readOnly":true,"retention":"30d","startedAt":"2026-11-25T08:00:00Z"},` +
			`"rollup":{"status":"ok","dataBytes":2000,"freeBytes":1500,"floorBytes":1000,"readOnly":false,"retention":"100y","startedAt":null}},` +
			`"budget":{"limitBytes":1000,"usedBytes":2000,"overBudget":true},"writer":{"status":"ok","rollupBudgetExceeded":true},` +
			`"transport":{"status":"ok","bytes":1234,"messages":5,"maxBytes":268435456,"maxAgeSeconds":43200},"client":{"authRetries":3,"deleteAuthRetries":1},` +
			`"hosts":[{"hostId":"host_a","name":"Alpha","state":"ok","resolutionMs":1000,"newestSampleAt":"2026-11-25T09:59:55.5Z","newestSampleAgeSeconds":4,` +
			`"rollupWatermark":"2026-11-24T09:00:00Z","rollupLagSeconds":90000,"containers":2,"gapWindows":4,"publisher":{"status":"on",` +
			`"reportedAt":"2026-11-22T10:00:00Z","resolutionMs":1000,"batchesPublished":10,"batchesDropped":0,"bufferedBytes":0}},` +
			`{"hostId":"host_c","name":"Gamma","state":"none","resolutionMs":null,"newestSampleAt":null,"newestSampleAgeSeconds":null,"rollupWatermark":null,` +
			`"rollupLagSeconds":null,"containers":0,"gapWindows":0,"publisher":{"status":"not_reported","reportedAt":null,"resolutionMs":0,` +
			`"batchesPublished":0,"batchesDropped":0,"bufferedBytes":0}}],"warnings":["read_only","near_floor","over_budget","budget_exceeded","rollup_gaps"]}`
		if code != 200 || raw != want || len(sources) != 0 {
			t.Errorf("all ok: %d, source lines %v\n got %s\nwant %s", code, sources, raw, want)
		}
	})
	t.Run("b raw down", func(t *testing.T) {
		f := build(t)
		f.store.Fail = func(_ string, tier metricstore.Tier) error {
			if tier == metricstore.Raw {
				return metricstore.ErrUnavailable
			}
			return nil
		}
		code, _, b, sources := get(t, f)
		if code != 200 || b.Tiers.Raw != (metricsTier{Status: "unavailable"}) || b.Tiers.Rollup.Status != "ok" || slices.Contains(b.Warnings, "read_only") ||
			!slices.Equal(sources, []string{"raw<nil>"}) {
			t.Errorf("raw down: %d %+v warnings %v lines %v; want raw unavailable and zero, rollup ok, no read_only, one raw line", code, b.Tiers, b.Warnings, sources)
		}
	})
	t.Run("c writer down", func(t *testing.T) {
		f := build(t)
		f.src.Writer = func(context.Context) (metricstore.WriterStatus, error) {
			return metricstore.WriterStatus{}, metricstore.ErrUnavailable
		}
		code, _, b, sources := get(t, f)
		if code != 200 || b.Writer != (metricsWriter{Status: "unavailable"}) || b.Hosts[0].GapWindows != nil || b.Hosts[1].GapWindows != nil ||
			!slices.Equal(b.Warnings, []string{"read_only", "near_floor", "over_budget"}) || !slices.Equal(sources, []string{"writer<nil>"}) {
			t.Errorf("writer down: %d %+v %+v warnings %v lines %v", code, b.Writer, b.Hosts, b.Warnings, sources)
		}
	})
	t.Run("d one host's state down", func(t *testing.T) {
		f := build(t)
		f.state.Set("host_c", &messagingv1.MetricsState{HostId: "host_c", UpdatedUnixNano: 1, ResolutionMs: 2000})
		f.state.Fail("host_a", metricstore.ErrStateUnavailable)
		code, _, b, sources := get(t, f)
		if code != 200 || b.Hosts[0].State != "unavailable" || b.Hosts[0].ResolutionMs != nil || b.Hosts[0].Containers != 0 ||
			b.Hosts[1].State != "ok" || b.Hosts[1].ResolutionMs == nil || *b.Hosts[1].ResolutionMs != 2000 || b.Hosts[1].RollupLagSeconds != nil ||
			!slices.Equal(sources, []string{"statehost_a"}) {
			t.Errorf("host_a's state down: %d %+v lines %v; want host_a unavailable, host_c ok at 2000 ms with no lag", code, b.Hosts, sources)
		}
	})
	t.Run("e stream down", func(t *testing.T) {
		f := build(t)
		f.src.Stream = func(context.Context) (jetstream.StreamFill, error) {
			return jetstream.StreamFill{}, context.DeadlineExceeded
		}
		code, _, b, sources := get(t, f)
		if code != 200 || b.Transport != (archiveTransport{Status: "unavailable"}) || !slices.Equal(sources, []string{"transport<nil>"}) {
			t.Errorf("stream down: %d %+v lines %v", code, b.Transport, sources)
		}
	})
	t.Run("f publishers", func(t *testing.T) {
		f := build(t, persistence.Host{HostID: "host_a"}, persistence.Host{HostID: "host_b"}, persistence.Host{HostID: "host_c"}, persistence.Host{HostID: "host_d"})
		f.agents["host_b"] = agents.Liveness{HostID: "host_b", ReceivedAt: tHeartbeat, Metrics: agents.MetricsPublisher{Reported: true}}
		_, _, b, _ := get(t, f)
		var got []string
		for _, h := range b.Hosts {
			got = append(got, h.Publisher.Status)
		}
		if want := []string{"on", "off", "not_reported", "no_heartbeat"}; !slices.Equal(got, want) || b.Hosts[3].Publisher.ReportedAt != nil {
			t.Errorf("publishers %v (%+v); want %v, no reportedAt without a heartbeat", got, b.Hosts, want)
		}
	})
	t.Run("g 20 hosts, 16 reads in flight", func(t *testing.T) {
		var many []persistence.Host
		for i := range 20 {
			many = append(many, persistence.Host{HostID: fmt.Sprintf("host_%02d", i)})
		}
		f := build(t, many...)
		cs := &countingState{StateSource: f.state}
		f.src.State = cs
		code, _, b, _ := get(t, f)
		if code != 200 || len(b.Hosts) != 20 || cs.peak > 16 || cs.peak < 2 {
			t.Errorf("20 hosts: %d, %d rows, peak %d reads in flight; want 200, 20 rows, 2..16 in flight", code, len(b.Hosts), cs.peak)
		}
	})
	t.Run("h nil sources", func(t *testing.T) {
		for name, mutate := range map[string]func(*fixture){
			"no sources": func(f *fixture) { f.deps.MetricsStatus = nil },
			"no writer":  func(f *fixture) { f.src.Writer = nil },
			"no retries": func(f *fixture) { f.src.AuthRetries = nil },
		} {
			f := build(t)
			mutate(f)
			if code, raw, _, _ := get(t, f); code != 500 || raw != `{"version":1,"error":"internal_error"}` {
				t.Errorf("%s: %d %s; want 500 internal_error", name, code, raw)
			}
		}
	})
}
