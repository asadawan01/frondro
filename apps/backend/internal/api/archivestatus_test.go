package api

import (
	"bufio"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const archiveStatusPath = "/api/v1/admin/archive/status"

// statusHosts is a registered host list for the archive status fixture.
type statusHosts []persistence.Host

func (s statusHosts) ListHosts(context.Context) ([]persistence.Host, error) { return s, nil }
func (s statusHosts) HostByID(_ context.Context, id string) (persistence.Host, error) {
	for _, h := range s {
		if h.HostID == id {
			return h, nil
		}
	}
	return persistence.Host{}, persistence.ErrNotFound
}

type statusAgents map[string]agents.Liveness

func (s statusAgents) Get(id string) (agents.Liveness, bool) { l, ok := s[id]; return l, ok }

type fakeUsage struct {
	calls atomic.Int32
	err   error
}

func (f *fakeUsage) Usage(context.Context) (logstore.Usage, error) {
	f.calls.Add(1)
	return logstore.Usage{}, f.err
}

type fakeSummary struct {
	calls atomic.Int32
	rows  []logstore.HostSummary
	err   error
}

func (f *fakeSummary) Summary(_ context.Context, caller string) ([]logstore.HostSummary, error) {
	f.calls.Add(1)
	if caller == "" {
		return nil, logstore.ErrInvalidRequest
	}
	return f.rows, f.err
}

// fakeState answers each host's document, or blocks a host until its ctx is done.
type fakeState struct {
	calls atomic.Int32
	docs  map[string]*messagingv1.ArchiveState
	hang  string
}

func (f *fakeState) State(ctx context.Context, host string) (*messagingv1.ArchiveState, error) {
	f.calls.Add(1)
	if host == f.hang {
		<-ctx.Done()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if d := f.docs[host]; d != nil {
		return d, nil
	}
	return &messagingv1.ArchiveState{HostId: host}, nil
}

type statusFixture struct {
	*authFixture
	state   *fakeState
	summary *fakeSummary
	streams *atomic.Int32
}

var (
	day        = int64(24 * time.Hour)
	tOldest    = time.Date(2026, 11, 1, 0, 0, 0, 1, time.UTC).UnixNano()
	tHorizon   = time.Date(2026, 11, 22, 9, 30, 0, 5, time.UTC).UnixNano()
	tHeartbeat = time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
)

// newStatusFixture is the real-policy auth fixture (admin and viewer) with registered host_a and
// host_c, the store also holding host_b, and every source faked except usage, which is wired by
// the caller.
func newStatusFixture(t *testing.T, usage logstore.UsageReader) *statusFixture {
	t.Helper()
	f := &statusFixture{authFixture: newAuthFixture(t, authz.AllowAuthenticated()), streams: &atomic.Int32{},
		state: &fakeState{docs: map[string]*messagingv1.ArchiveState{"host_a": {HostId: "host_a", Containers: []*messagingv1.ArchiveState_ContainerRecord{
			historytest.Record(strings.Repeat("1", 64), historytest.Container("web", "p", "web", 1, false, 1), tOldest, tHorizon-day, 0),
			historytest.Record(strings.Repeat("2", 64), historytest.Container("db", "p", "db", 1, false, 1), tOldest, tHorizon, 0),
		}}}},
		summary: &fakeSummary{rows: []logstore.HostSummary{
			{HostID: "host_a", First: tOldest + day, Rows: 600, RowsLast24h: 100},
			{HostID: "host_b", First: tOldest, Rows: 400, RowsLast24h: 0},
		}},
	}
	f.deps.Hosts = hosts.NewRegistry(statusHosts{{HostID: "host_a", Name: "Alpha"}, {HostID: "host_c", Name: "Gamma"}})
	f.deps.AgentRecords = statusAgents{
		"host_a": {HostID: "host_a", ReceivedAt: tHeartbeat, Archive: agents.ArchiveCollector{Reported: true, MaxContainers: 64, Following: 3, Backfilling: 1, Drained: 2, OverCap: 5}},
		"host_c": {HostID: "host_c", ReceivedAt: tHeartbeat},
	}
	f.deps.ArchiveStatus = &ArchiveStatusSources{Usage: usage, Summary: f.summary, State: f.state,
		Stream: func(context.Context) (jetstream.StreamFill, error) {
			f.streams.Add(1)
			return jetstream.StreamFill{Bytes: 1234, Msgs: 5, MaxBytes: 1 << 30, MaxAge: time.Hour}, nil
		}}
	return f
}

func decodeStatus(t *testing.T, body string) archiveStatusBody {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(body))
	dec.DisallowUnknownFields()
	var b archiveStatusBody
	if err := dec.Decode(&b); err != nil {
		t.Fatalf("decoding %s: %v", body, err)
	}
	return b
}

func ptr[T any](v T) *T { return &v }

// T1 (AC2) — through every real layer, a viewer is refused before any source is read; an admin
// gets the §6.2 body: each section ok with its figures, registered hosts with their state and
// collector, the store-only host unregistered, sorted by id. The store's /metrics is the real
// reader over a canned body whose path label and Basic Auth flag hold a sentinel the reply must
// never carry (invariant 2; spec §6.3).
func TestArchiveStatusRoute(t *testing.T) {
	const sentinel = "sentinel-w21"
	metricsBody := `vl_data_size_bytes{type="storage"} 600000` + "\n" + `vl_data_size_bytes{type="indexdb"} 400000` + "\n" +
		`vl_total_disk_space_bytes{path="/` + sentinel + `"} 100000000000` + "\n" +
		`vl_free_disk_space_bytes{path="/` + sentinel + `"} 50000000000` + "\n" +
		`vl_max_disk_space_usage_bytes{path="/` + sentinel + `"} 5368709120` + "\n" +
		`vl_storage_is_read_only{path="/` + sentinel + `"} 0` + "\n" +
		`flag{name="retentionPeriod", value="100y", is_set="true"} 1` + "\n" +
		`flag{name="memory.allowedPercent", value="10", is_set="true"} 1` + "\n" +
		`flag{name="httpAuth.username", value="` + sentinel + `", is_set="true"} 1` + "\n" +
		"vm_allowed_memory_bytes 794840268\nprocess_memory_limit_bytes 7948402688\n"
	hits := &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(metricsBody))
	}))
	defer srv.Close()
	pass := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pass, []byte("pw"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := logstore.FromEnv(func(k string) (string, bool) {
		return map[string]string{logstore.EnvURL: srv.URL, logstore.EnvPasswordFile: pass}[k], true
	})
	if err != nil {
		t.Fatal(err)
	}
	usage, err := logstore.NewUsageReader(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f := newStatusFixture(t, usage)
	h := newHandler(f.deps, protectedRoutes(f.deps))

	viewer, admin := sessionFor(t, f.sessions, "viewer"), sessionFor(t, f.sessions, "admin")
	if res, body := serve(h, http.MethodGet, archiveStatusPath, "", "", viewer); res.StatusCode != http.StatusForbidden ||
		strings.TrimSpace(body) != `{"version":1,"error":"forbidden"}` {
		t.Errorf("viewer: %d %s, want 403 forbidden", res.StatusCode, body)
	}
	if n := hits.Load() + f.summary.calls.Load() + f.state.calls.Load() + f.streams.Load(); n != 0 {
		t.Fatalf("a refused viewer caused %d source reads, want none", n)
	}

	res, raw := serve(h, http.MethodGet, archiveStatusPath, "", "", admin)
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "application/json" || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("admin: %d %v %s, want 200 JSON no-store", res.StatusCode, res.Header, raw)
	}
	if strings.Contains(raw, sentinel) {
		t.Errorf("the reply carries the store's path or flag text: %s", raw)
	}
	got := decodeStatus(t, raw)
	if _, err := time.Parse(time.RFC3339Nano, got.GeneratedAt); err != nil {
		t.Errorf("generatedAt %q: %v", got.GeneratedAt, err)
	}
	got.GeneratedAt = ""
	perRow := 1000.0 // 1,000,000 stored bytes over 1000 rows
	want := archiveStatusBody{Version: 1,
		Store: archiveStore{Status: "ok", SizeBytes: 1000000, Limit: archiveLimit{Mode: "bytes", Bytes: 5368709120},
			Filesystem: archiveFilesystem{TotalBytes: 100000000000, FreeBytes: 50000000000},
			Settings:   archiveSettings{Retention: "100y", MemoryPercent: 10, MemoryAllowedBytes: 794840268, MemoryLimitBytes: 7948402688}},
		Contents:  archiveContents{Status: "ok", OldestLine: instant(tOldest), Rows: 1000, RowsLast24h: 100},
		Transport: archiveTransport{Status: "ok", Bytes: 1234, Messages: 5, MaxBytes: 1 << 30, MaxAgeSeconds: 3600},
		Projection: &archiveProjection{BytesPerDay: 100 * perRow, DiskDays: ptr(5368709120 / (100 * perRow)), RetentionDays: ptr(36500.0),
			ReachDays: 36500, LimitedBy: "retention"},
		Hosts: []archiveHostRow{
			{HostID: "host_a", Name: "Alpha", Registered: true, StateStatus: "ok", Containers: 2, Horizon: instant(tHorizon),
				OldestLine: instant(tOldest + day), RowsLast24h: 100, StoredBytesPerDay: ptr(100 * perRow),
				Collector: archiveCollectorRow{Status: "reported", ReportedAt: ptr(tHeartbeat.Format(time.RFC3339Nano)),
					MaxContainers: 64, Following: 3, Backfilling: 1, Drained: 2, OverCap: 5}},
			{HostID: "host_b", StateStatus: "not_read", OldestLine: instant(tOldest), StoredBytesPerDay: ptr(0.0),
				Collector: archiveCollectorRow{Status: "no_heartbeat"}},
			{HostID: "host_c", Name: "Gamma", Registered: true, StateStatus: "ok", Collector: archiveCollectorRow{Status: "not_reported"}},
		},
		Warnings: []string{},
	}
	if !reflect.DeepEqual(got, want) {
		g, _ := json.Marshal(got)
		w, _ := json.Marshal(want)
		t.Errorf("admin body\n got %s\nwant %s", g, w)
	}
	if n := f.state.calls.Load(); n != 2 {
		t.Errorf("%d state reads, want one per registered host (2) and none for the store-only host", n)
	}
}

// T2 (AC3) — a failing source marks only its own section and the reply stays 200, with one D22
// line per unavailable source and none for busy (a); a host whose state read hangs is cut off at
// the budget without holding back another host's row (b; invariant 9).
func TestArchiveStatusPartial(t *testing.T) {
	t.Run("sources_down", func(t *testing.T) {
		f := newStatusFixture(t, &fakeUsage{err: logstore.ErrUnavailable})
		f.summary.err = logstore.ErrBusy
		f.deps.ArchiveStatus.Stream = func(context.Context) (jetstream.StreamFill, error) {
			return jetstream.StreamFill{}, context.DeadlineExceeded // a denied STREAM.INFO surfaces as the deadline
		}
		h := newHandler(f.deps, protectedRoutes(f.deps))
		res, raw := serve(h, http.MethodGet, archiveStatusPath, "", "", sessionFor(t, f.sessions, "admin"))
		got := decodeStatus(t, raw)
		if res.StatusCode != http.StatusOK || got.Store.Status != "unavailable" || got.Contents.Status != "busy" ||
			got.Transport.Status != "unavailable" || got.Projection != nil || len(got.Warnings) != 0 || got.Warnings == nil {
			t.Fatalf("partial reply %d %s; want 200 with store unavailable, contents busy, transport unavailable, no projection, warnings []", res.StatusCode, raw)
		}
		for _, row := range got.Hosts {
			if row.Registered && row.StateStatus != "ok" {
				t.Errorf("host %s stateStatus %q, want ok: another source's failure must not mark it", row.HostID, row.StateStatus)
			}
		}
		var sources []string
		sc := bufio.NewScanner(strings.NewReader(f.logs.String()))
		for sc.Scan() {
			var line map[string]any
			if json.Unmarshal(sc.Bytes(), &line) == nil && line["msg"] == msgArchiveSourceUnavailable {
				if line["level"] != "WARN" {
					t.Errorf("source line at %v, want WARN", line["level"])
				}
				sources = append(sources, line[keyArchiveSource].(string))
			}
		}
		if !reflect.DeepEqual(sources, []string{"store", "transport"}) {
			t.Errorf("source lines %v, want exactly store then transport (busy logs nothing)\n%s", sources, f.logs.String())
		}
	})

	t.Run("one_host_hangs", func(t *testing.T) {
		f := newStatusFixture(t, &fakeUsage{err: logstore.ErrUnavailable})
		f.state.hang, f.state.docs["host_c"] = "host_a", f.state.docs["host_a"] // the first host listed hangs
		const budget = 300 * time.Millisecond
		as := &archiveStatusHandlers{log: f.deps.Logger, hosts: f.deps.Hosts, agents: f.deps.AgentRecords, src: f.deps.ArchiveStatus,
			now: time.Now, budget: budget}
		h := newHandler(f.deps, []apiRoute{{"GET " + archiveStatusPath, http.HandlerFunc(as.status)}})
		start := time.Now()
		res, raw := serve(h, http.MethodGet, archiveStatusPath, "", "", sessionFor(t, f.sessions, "admin"))
		elapsed := time.Since(start)
		got := decodeStatus(t, raw)
		if res.StatusCode != http.StatusOK || elapsed > budget+2*time.Second {
			t.Fatalf("%d after %v, want 200 within the %v budget", res.StatusCode, elapsed, budget)
		}
		rows := map[string]archiveHostRow{}
		for _, r := range got.Hosts {
			rows[r.HostID] = r
		}
		if a, c := rows["host_a"], rows["host_c"]; c.StateStatus != "ok" || !reflect.DeepEqual(c.Horizon, instant(tHorizon)) || a.StateStatus != "unavailable" {
			t.Errorf("host_c %q horizon %v, host_a %q; want host_c ok at the newest last_archived and the hung host_a unavailable",
				c.StateStatus, c.Horizon, a.StateStatus)
		}
	})
}

// T3 (AC4) — spec §6.6's derivations: the store's room in each mode, the projection with its
// retention cap and two-day floor, and the four warnings in order at 0.9 with make disk-check's
// filesystem rule.
func TestDeriveArchiveStatus(t *testing.T) {
	const gib = uint64(1 << 30)
	type proj struct{ perDay, disk, retention, reach float64 }
	for _, c := range []struct {
		name       string
		u          logstore.Usage
		rows, r24  uint64
		limit      archiveLimit
		projection *proj // disk or retention 0 = null
		by         string
		below      bool
		warnings   []string
	}{
		{"bytes_healthy_retention_limited",
			logstore.Usage{MaxDiskBytes: 5 * gib, DataBytes: gib, TotalBytes: 100 * gib, FreeBytes: 50 * gib, Retention: "30d"}, 1000000, 100000,
			archiveLimit{Mode: "bytes", Bytes: 5 * gib}, &proj{107374182.4, 50, 30, 30}, "retention", false, []string{}},
		{"bytes_near_limit_under_two_days",
			logstore.Usage{MaxDiskBytes: 5 * gib, DataBytes: 46 * gib / 10, TotalBytes: 100 * gib, FreeBytes: 50 * gib, Retention: "100y"}, 1000, 600,
			archiveLimit{Mode: "bytes", Bytes: 5 * gib}, &proj{0.6 * float64(46*gib/10), 5 / (0.6 * 4.6), 36500, 5 / (0.6 * 4.6)}, "disk", true,
			[]string{"near_limit", "below_two_days"}},
		{"percent_read_only_no_projection",
			logstore.Usage{MaxDiskPercent: 90, MaxDiskBytes: 90 * gib, DataBytes: 10 * gib, TotalBytes: 100 * gib, FreeBytes: 40 * gib, ReadOnly: true}, 1000, 0,
			archiveLimit{Mode: "percent", Percent: 90, Bytes: 40 * gib}, nil, "", false, []string{"filesystem_full", "filesystem_low"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := deriveArchiveStatus(c.u, true, []logstore.HostSummary{{HostID: "host_a", Rows: c.rows, RowsLast24h: c.r24}}, true)
			if d.limit != c.limit || !reflect.DeepEqual(d.warnings, c.warnings) {
				t.Errorf("limit %+v warnings %v, want %+v %v", d.limit, d.warnings, c.limit, c.warnings)
			}
			p := d.projection
			if c.projection == nil || p == nil {
				if (c.projection == nil) != (p == nil) {
					t.Fatalf("projection %+v, want %+v", p, c.projection)
				}
				return
			}
			near := func(a float64, b *float64) bool { return b != nil && math.Abs(a-*b) <= 1e-9*math.Max(1, math.Abs(a)) }
			if !near(c.projection.perDay, &p.BytesPerDay) || !near(c.projection.disk, p.DiskDays) || !near(c.projection.retention, p.RetentionDays) ||
				!near(c.projection.reach, &p.ReachDays) || p.LimitedBy != c.by || p.BelowTwoDays != c.below {
				t.Errorf("projection %+v (disk %v, retention %v), want %+v by %s below %t", p, deref(p.DiskDays), deref(p.RetentionDays), c.projection, c.by, c.below)
			}
		})
	}
	if d := deriveArchiveStatus(logstore.Usage{}, false, nil, true); d.projection != nil || len(d.warnings) != 0 {
		t.Errorf("store down: %+v, want no projection and no warnings", d)
	}
}

func deref(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}
