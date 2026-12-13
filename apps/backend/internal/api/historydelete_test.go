package api

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// fakeDeleter records every store call as "op host/container" and answers the scripted state.
type fakeDeleter struct {
	mu     sync.Mutex
	err    error
	active bool
	calls  []string
}

func (f *fakeDeleter) Delete(_ context.Context, s logstore.Scope) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "delete "+s.HostID+"/"+s.ContainerID)
	return f.err
}

func (f *fakeDeleter) Deleting(_ context.Context, s logstore.Scope) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "deleting "+s.HostID+"/"+s.ContainerID)
	return f.active, f.err
}

func (f *fakeDeleter) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.calls
	f.calls = nil
	return c
}

// A1 (L1-M9-B28 AC1, AC2) + T12 (L2-M2-B05 AC6; D4–D6, D28) — the admin history-delete resource
// over both stores, through the real route table and the real L1 policy: a viewer is 403 with no
// state read or store call; an admin's DELETE reads both states, refuses a live record in either
// (409) and a container neither records (404), then starts the log task only for an archived
// container and deletes the series on both metric tiers, all-or-503, with exactly one change line;
// GET reports the log task and the tiers' probe; every other row answers its code, no-store always.
func TestHistoryDeleteResource(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0) // archive on host_01: containerID live, olderID removed
	fd := &fakeDeleter{}
	hf.deps.Authorizer, hf.deps.HistoryDelete = authz.AllowAuthenticated(), fd
	viewer, admin := sessionFor(t, hf.sessions, "viewer"), hf.cookie
	path := func(host, id string) string { return "/api/v1/admin/hosts/" + host + "/containers/" + id + "/logs" }
	errBody := func(code string) string { return `{"version":1,"error":"` + code + `"}` }
	unknownID, metricsOnlyID := strings.Repeat("2", 64), strings.Repeat("3", 64)
	seen := time.Date(2026, 11, 20, 13, 0, 0, 0, time.UTC).UnixNano()
	const (
		started, refused, unavailable = msgHistoryDeleteStarted, "log store refused the backend's credentials", "log history unavailable"
		mUnavailable                  = msgMetricsHistoryUnavailable
	)
	deletes, probes := []string{"delete raw", "delete rollup"}, []string{"query raw", "query rollup"}

	for _, r := range []struct {
		name         string
		cookie       *http.Cookie
		method, path string
		err          error // the log store's
		active       bool
		olderLive    bool  // olderID's metrics record is live
		stateErr     error // the metrics state read's
		fail         error // the metric store's calls'
		failRollup   bool  // fail only the rollup tier's
		held         bool  // the tiers' probe finds a series
		status       int
		body         string
		reads        int      // archive state reads
		calls        []string // log store calls
		mcalls       []string // metric store calls, op and tier, sorted
		line, level  string   // the one non-request log line, if any
	}{
		{name: "viewer delete", cookie: viewer, method: http.MethodDelete, path: path("host_01", olderID), status: 403, body: errBody("forbidden")},
		{name: "viewer status", cookie: viewer, method: http.MethodGet, path: path("host_01", olderID), status: 403, body: errBody("forbidden")},
		{name: "bad host id", cookie: admin, method: http.MethodDelete, path: path("host%2E01", olderID), status: 400, body: errBody("invalid_host_id")},
		{name: "short container id", cookie: admin, method: http.MethodDelete, path: path("host_01", "0123456789ab"), status: 400, body: errBody("invalid_container_id")},
		{name: "unregistered host", cookie: admin, method: http.MethodDelete, path: path("host_09", olderID), status: 404, body: errBody("host_not_found")},
		{name: "neither records", cookie: admin, method: http.MethodDelete, path: path("host_01", unknownID), status: 404, body: errBody("archive_disabled"), reads: 1},
		{name: "both live", cookie: admin, method: http.MethodDelete, path: path("host_01", containerID), status: 409, body: errBody("container_not_removed"), reads: 1},
		{name: "archive removed, metrics live", cookie: admin, method: http.MethodDelete, path: path("host_01", olderID), olderLive: true,
			status: 409, body: errBody("container_not_removed"), reads: 1},
		{name: "metrics state down", cookie: admin, method: http.MethodDelete, path: path("host_01", olderID), stateErr: metricstore.ErrStateUnavailable,
			status: 503, body: errBody("metrics_unavailable"), reads: 1, line: mUnavailable, level: "WARN"},
		{name: "key refused", cookie: admin, method: http.MethodDelete, path: path("host_01", olderID), err: fmt.Errorf("%w: delete: status 401", logstore.ErrAuth),
			status: 503, body: errBody("archive_unavailable"), reads: 1, calls: []string{"delete host_01/" + olderID}, mcalls: deletes, line: refused, level: "ERROR"},
		{name: "log store down", cookie: admin, method: http.MethodDelete, path: path("host_01", olderID), err: fmt.Errorf("%w: delete: status 400", logstore.ErrUnavailable),
			status: 503, body: errBody("archive_unavailable"), reads: 1, calls: []string{"delete host_01/" + olderID}, mcalls: deletes, line: unavailable, level: "WARN"},
		{name: "rollup delete fails", cookie: admin, method: http.MethodDelete, path: path("host_01", olderID), fail: metricstore.ErrUnavailable, failRollup: true,
			status: 503, body: errBody("metrics_unavailable"), reads: 1, calls: []string{"delete host_01/" + olderID}, mcalls: deletes, line: mUnavailable, level: "WARN"},
		{name: "started", cookie: admin, method: http.MethodDelete, path: path("host_01", olderID),
			status: 202, body: `{"version":1,"state":"active","logs":"started","metrics":"deleted"}`, reads: 1,
			calls: []string{"delete host_01/" + olderID}, mcalls: deletes, line: started, level: "INFO"},
		{name: "metrics only", cookie: admin, method: http.MethodDelete, path: path("host_01", metricsOnlyID),
			status: 202, body: `{"version":1,"state":"none","logs":"not_recorded","metrics":"deleted"}`, reads: 1, mcalls: deletes, line: started, level: "INFO"},
		{name: "status active", cookie: admin, method: http.MethodGet, path: path("host_01", olderID), active: true,
			status: 200, body: `{"version":1,"state":"active","logs":"active","metrics":"none"}`, calls: []string{"deleting host_01/" + olderID}, mcalls: probes},
		{name: "status none", cookie: admin, method: http.MethodGet, path: path("host_01", olderID),
			status: 200, body: `{"version":1,"state":"none","logs":"none","metrics":"none"}`, calls: []string{"deleting host_01/" + olderID}, mcalls: probes},
		{name: "status metrics present", cookie: admin, method: http.MethodGet, path: path("host_01", olderID), held: true,
			status: 200, body: `{"version":1,"state":"none","logs":"none","metrics":"present"}`, calls: []string{"deleting host_01/" + olderID}, mcalls: probes},
		{name: "status probe busy", cookie: admin, method: http.MethodGet, path: path("host_01", olderID), fail: metricstore.ErrBusy,
			status: 503, body: errBody("busy"), calls: []string{"deleting host_01/" + olderID}, mcalls: []string{"query raw"}},
		{name: "status metrics state down", cookie: admin, method: http.MethodGet, path: path("host_01", olderID), stateErr: metricstore.ErrStateUnavailable,
			status: 503, body: errBody("metrics_unavailable"), calls: []string{"deleting host_01/" + olderID}, line: mUnavailable, level: "WARN"},
		{name: "status log store down", cookie: admin, method: http.MethodGet, path: path("host_01", olderID), err: fmt.Errorf("%w: delete status", logstore.ErrUnavailable),
			status: 503, body: errBody("archive_unavailable"), calls: []string{"deleting host_01/" + olderID}, mcalls: probes, line: unavailable, level: "WARN"},
	} {
		store, st := metricstorefake.New(), metricstorefake.NewState()
		older := &messagingv1.MetricsState_ContainerRecord{ContainerId: olderID, LastSeenUnixNano: seen, RemovedUnixNano: seen + 1}
		if r.olderLive {
			older.RemovedUnixNano = 0
		}
		st.Set("host_01", &messagingv1.MetricsState{HostId: "host_01", UpdatedUnixNano: seen, Containers: []*messagingv1.MetricsState_ContainerRecord{
			older, {ContainerId: containerID, LastSeenUnixNano: seen}, {ContainerId: metricsOnlyID, LastSeenUnixNano: seen, RemovedUnixNano: seen + 1}}})
		st.Fail("host_01", r.stateErr)
		store.Fail = func(_ string, tier metricstore.Tier) error {
			if r.failRollup && tier != metricstore.Rollup {
				return nil
			}
			return r.fail
		}
		store.Range = func(_ metricstore.Tier, q metricstore.RangeQuery) ([]metricstore.Series, error) {
			if !r.held {
				return nil, nil
			}
			return []metricstore.Series{{Scope: q.Scope, Samples: []metricstore.Sample{{UnixMilli: q.End.UnixMilli(), Value: 1}}}}, nil
		}
		hf.deps.MetricsHistory, hf.deps.MetricsDelete = newMetricsReader(t, store, st), store
		h := newHandler(hf.deps, protectedRoutes(hf.deps))
		fd.err, fd.active = r.err, r.active
		hf.logs.Reset()
		res, body := serve(h, r.method, r.path, "", "", r.cookie)
		if res.StatusCode != r.status || strings.TrimSpace(body) != r.body || res.Header.Get("Cache-Control") != "no-store" {
			t.Errorf("%s: %d %s (Cache-Control %q); want %d %s, no-store", r.name, res.StatusCode, body, res.Header.Get("Cache-Control"), r.status, r.body)
		}
		var mcalls []string
		for _, c := range store.Calls() {
			mcalls = append(mcalls, c.Op+" "+c.Tier.String())
			if c.Scope.HostID != "host_01" || !strings.HasSuffix(r.path, "/"+c.Scope.ContainerID+"/logs") {
				t.Errorf("%s: a metric store call on %+v, outside the path's container", r.name, c.Scope)
			}
		}
		slices.Sort(mcalls)
		if reads, calls := hf.state.Reads(), fd.take(); reads != r.reads || !slices.Equal(calls, r.calls) || !slices.Equal(mcalls, r.mcalls) {
			t.Errorf("%s: %d archive reads, log calls %v, metric calls %v; want %d, %v, %v", r.name, reads, calls, mcalls, r.reads, r.calls, r.mcalls)
		}
		var lines []map[string]any
		for _, raw := range strings.Split(hf.logs.String(), "\n") {
			var m map[string]any
			if json.Unmarshal([]byte(raw), &m) == nil && m["msg"] != "http request" {
				lines = append(lines, m)
			}
		}
		switch {
		case r.line == "" && len(lines) != 0:
			t.Errorf("%s: logged %v, want no line", r.name, lines)
		case r.line != "" && (len(lines) != 1 || lines[0]["msg"] != r.line || lines[0]["level"] != r.level):
			t.Errorf("%s: logged %v, want one %s %q", r.name, lines, r.level, r.line)
		case r.line == started:
			id, logs := olderID, "started"
			if r.name == "metrics only" {
				id, logs = metricsOnlyID, "not_recorded"
			}
			keys := slices.Sorted(maps.Keys(lines[0]))
			if want := []string{"action", "container_id", "host_id", "level", "logs", "msg", "time"}; !slices.Equal(keys, want) ||
				lines[0]["action"] != "delete" || lines[0]["host_id"] != "host_01" || lines[0]["container_id"] != id || lines[0]["logs"] != logs {
				t.Errorf("%s: change line %v; want exactly %v with action delete, the two ids and logs %s", r.name, lines[0], want, logs)
			}
		}
	}
}
