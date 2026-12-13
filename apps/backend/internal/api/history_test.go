package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// olderID is the path container's predecessor in the history fixture (containerID is the path).
var olderID = strings.Repeat("1", 64)

// memberAuthz is the fixture's authorizer with a per-container error for chain members.
type memberAuthz struct {
	authz.Authorizer
	errs map[string]error
}

func (m memberAuthz) CanViewContainer(ctx context.Context, u auth.User, hostID, id string) (bool, error) {
	if err := m.errs[id]; err != nil {
		return false, err
	}
	return m.Authorizer.CanViewContainer(ctx, u, hostID, id)
}

type historyFixture struct {
	*resourceFixture
	reader  *historytest.Reader
	state   *historytest.State
	members *memberAuthz
}

// newHistoryFixture is the resource fixture plus a history.Service over fakes, holding on host_01
// the path container (created 2000, two stdout rows) and its removed predecessor (created 1000,
// two rows), which link (spec §6.5). exportMax is the shared export cap.
func newHistoryFixture(t *testing.T, exportMax int, exportTime time.Duration) *historyFixture {
	t.Helper()
	hf := &historyFixture{resourceFixture: newResourceFixture(t), reader: historytest.NewReader(), state: historytest.NewState()}
	hf.members = &memberAuthz{Authorizer: hf.authz, errs: map[string]error{}}
	svc, err := history.New(history.Config{Reader: hf.reader, State: hf.state, Authorizer: hf.members,
		QueryTimeout: 10 * time.Second, ExportMaxLines: exportMax, ExportMaxDuration: exportTime})
	if err != nil {
		t.Fatal(err)
	}
	hf.deps.History = svc
	hf.state.Put("host_01",
		historytest.Record(containerID, historytest.Container("web", "p", "web", 1, false, 2000), 2001, 2002, 0),
		historytest.Record(olderID, historytest.Container("web", "p", "web", 1, false, 1000), 1001, 1002, 1500))
	for i, id := range []string{olderID, containerID} {
		for j := range 2 {
			hf.reader.Add(id, logstore.Entry{Key: logstore.Key{TimeUnixNano: int64(1000*(i+1) + 1 + j), Stream: "stdout", Ord: logstore.OrdOf(uint32(j), 0)},
				Message: fmt.Sprintf("C%d row %d", 1-i, j)})
		}
	}
	return hf
}

const (
	logsPath     = "/api/v1/hosts/host_01/containers/" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" + "/logs"
	archivedPath = "/api/v1/hosts/host_01/archived-containers"
)

func endOf(id string) string {
	return logstore.Cursor{Key: logstore.Key{TimeUnixNano: 1 << 62, Stream: "stdout"}, ContainerID: id}.Encode()
}

// T11 (AC1) — the four history rows are guarded with the scope their pattern derives: no session
// is 401 and an authorizer that says no is 403, and neither reaches the state or the store.
func TestHistoryRoutesGuarded(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0)
	h := newHandler(hf.deps, protectedRoutes(hf.deps))
	paths := map[string]routeScope{
		"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs":           scopeContainer,
		"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/histogram": scopeContainer,
		"GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/export":    scopeContainer,
		"GET /api/v1/hosts/{hostId}/archived-containers":                     scopeHost,
	}
	for pattern, want := range paths {
		if got, err := scopeOf(pattern); err != nil || got != want {
			t.Errorf("scopeOf(%q) = %v, %v; want %v", pattern, got, err, want)
		}
		_, path := requestFor(pattern, "host_01")
		path += "?before=" + endOf("")
		if res, _ := serve(h, http.MethodGet, path, "", "", nil); res.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s without a session: %d, want 401", path, res.StatusCode)
		}
		hf.authz.script(false, nil)
		if res, body := serve(h, http.MethodGet, path, "", "", hf.cookie); res.StatusCode != http.StatusForbidden {
			t.Errorf("%s refused: %d %s, want 403", path, res.StatusCode, body)
		}
		hf.authz.script(true, nil)
	}
	if calls, reads := hf.reader.Calls(), hf.state.Reads(); len(calls) != 0 || reads != 0 {
		t.Errorf("refused requests made %d Reader calls and %d state reads, want none", len(calls), reads)
	}
}

// T12 (§6.1; AC6) — every bad query key on the three container routes, and a container id the
// guard admits but the archive cannot key, is its 400 code, first failing key in the documented
// order, with no registry, state or store I/O.
func TestHistoryQueryValidation(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0)
	h := newHandler(hf.deps, protectedRoutes(hf.deps))
	cur := url.QueryEscape(endOf(""))
	long := strings.Repeat("é", 257)
	for _, r := range []struct{ route, query, code string }{
		{"logs", "", "invalid_mode"},
		{"logs", "before=" + cur + "&at=2026-01-01T00:00:00Z", "invalid_mode"},
		{"logs", "before=bm9wZQ&limit=0", "invalid_cursor"},
		{"logs", "around=", "invalid_cursor"},
		{"logs", "at=yesterday", "invalid_at"},
		{"logs", "at=1969-12-31T23:59:59Z", "invalid_at"},
		{"logs", "after=" + cur + "&limit=1001", "invalid_limit"},
		{"logs", "after=" + cur + "&limit=%2B5", "invalid_limit"},
		{"logs", "after=" + cur + "&q=&case=upper", "invalid_q"},
		{"logs", "after=" + cur + "&q=%FF", "invalid_q"},
		{"logs", "after=" + cur + "&q=" + url.QueryEscape(long), "invalid_q"},
		{"logs", "after=" + cur + "&case=upper", "invalid_case"},
		{"logs", "after=" + cur + "&stream=both", "invalid_stream"},
		{"logs", "after=" + cur + "&level=fatal", "invalid_level"},
		{"logs", "after=" + cur + "&level=", "invalid_level"},
		{"logs", "after=" + cur + "&chain=yes", "invalid_chain"},
		{"logs/histogram", "from=x&buckets=0", "invalid_from"},
		{"logs/histogram", "to=2262-04-12T00:00:00Z", "invalid_to"},
		{"logs/histogram", "buckets=201", "invalid_buckets"},
		{"logs/histogram", "from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z", "invalid_range"},
		{"logs/histogram", "stream=x", "invalid_stream"},
		{"logs/export", "format=csv", "invalid_format"},
		{"logs/export", "chain=1&format=csv", "invalid_chain"},
		{"logs/export", "from=2026-01-01T00:00:00Z&to=2026-01-01T00:00:00Z", "invalid_range"},
	} {
		path := logsPath + strings.TrimPrefix(r.route, "logs") + "?" + r.query
		res, body := serve(h, http.MethodGet, path, "", "", hf.cookie)
		if want := `{"version":1,"error":"` + r.code + `"}`; res.StatusCode != http.StatusBadRequest || strings.TrimSpace(body) != want {
			t.Errorf("%s: %d %s, want 400 %s", path, res.StatusCode, body, want)
		}
	}
	for _, route := range []string{"/logs?before=" + cur, "/logs/histogram?buckets=0", "/logs/export"} {
		path := "/api/v1/hosts/host_01/containers/abc" + route
		if res, body := serve(h, http.MethodGet, path, "", "", hf.cookie); res.StatusCode != http.StatusBadRequest ||
			strings.TrimSpace(body) != `{"version":1,"error":"invalid_container_id"}` {
			t.Errorf("%s: %d %s, want 400 invalid_container_id", path, res.StatusCode, body)
		}
	}
	if reads, calls, states := hf.store.take(), hf.reader.Calls(), hf.state.Reads(); reads != 0 || len(calls) != 0 || states != 0 {
		t.Errorf("rejected queries made %d registry reads, %d Reader calls, %d state reads; want none", reads, len(calls), states)
	}
}

// T13 (§6.1, §6.7; AC6) — the error map row by row on the page route: each failure is its status
// and code with no-store, a cancel writes nothing, ErrAuth is logged by name, and no log record
// carries the request's search term.
func TestHistoryErrorMap(t *testing.T) {
	const needle = "s3cret-needle"
	for _, r := range []struct {
		name   string
		host   string
		cursor string
		setup  func(hf *historyFixture)
		status int
		code   string
		logged string // a log message the failure must produce, or ""
	}{
		{"state_unavailable", "host_01", endOf(""), func(hf *historyFixture) {
			hf.state.Err = fmt.Errorf("%w: down", history.ErrStateUnavailable)
		}, 503, "archive_unavailable", "log history unavailable"},
		{"not_archived", "host_01", endOf(""), func(hf *historyFixture) { hf.state.Put("host_01") }, 404, "archive_disabled", ""},
		{"cursor_scope", "host_01", endOf(strings.Repeat("2", 64)), nil, 400, "invalid_cursor", ""},
		{"busy", "host_01", endOf(""), failWith(logstore.ErrBusy), 503, "busy", ""},
		{"unavailable", "host_01", endOf(""), failWith(logstore.ErrUnavailable), 503, "archive_unavailable", "log history unavailable"},
		{"query_timeout", "host_01", endOf(""), failWith(logstore.ErrQueryTimeout), 503, "archive_unavailable", "log history unavailable"},
		{"store_auth", "host_01", endOf(""), failWith(logstore.ErrAuth), 503, "archive_unavailable", "log store refused the backend's credentials"},
		{"budget_expired", "host_01", endOf(""), failWith(context.DeadlineExceeded), 503, "archive_unavailable", "log history unavailable"},
		{"member_authz_error", "host_01", endOf(""), func(hf *historyFixture) {
			hf.members.errs[olderID] = errors.New("policy down")
		}, 500, "internal_error", "authorization check failed"},
		{"unregistered_host", "host_09", endOf(""), nil, 404, "host_not_found", ""},
		{"cancelled", "host_01", endOf(""), failWith(context.Canceled), 200, "", ""},
	} {
		hf := newHistoryFixture(t, 1000, 0)
		if r.setup != nil {
			r.setup(hf)
		}
		h := newHandler(hf.deps, protectedRoutes(hf.deps))
		path := strings.Replace(logsPath, "host_01", r.host, 1) + "?q=" + needle + "&before=" + url.QueryEscape(r.cursor)
		hf.logs.Reset()
		res, body := serve(h, http.MethodGet, path, "", "", hf.cookie)
		want := `{"version":1,"error":"` + r.code + `"}`
		if r.code == "" {
			want = ""
		}
		if res.StatusCode != r.status || strings.TrimSpace(body) != want || (r.code != "" && res.Header.Get("Cache-Control") != "no-store") {
			t.Errorf("%s: %d %s (Cache-Control %q), want %d %s no-store", r.name, res.StatusCode, body, res.Header.Get("Cache-Control"), r.status, want)
		}
		if r.logged != "" && logLine(hf.logs, r.logged) == nil {
			t.Errorf("%s: no %q log line\n%s", r.name, r.logged, hf.logs)
		}
		if strings.Contains(hf.logs.String(), needle) {
			t.Errorf("%s: a log record carries the search term\n%s", r.name, hf.logs)
		}
	}
}

// failWith makes every Reader call fail with err.
func failWith(err error) func(*historyFixture) {
	return func(hf *historyFixture) {
		hf.reader.Hook = func(context.Context, historytest.Call) error { return err }
	}
}

// T14 (AC1, D14) — a store outage is 503 archive_unavailable on the page while logs/tail and
// /health/ready answer 200 on the same handler.
func TestHistoryOutageIsolation(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0)
	failWith(fmt.Errorf("%w: connection refused", logstore.ErrUnavailable))(hf)
	hf.agent.script(agentScript{tail: &messagingv1.TailLogsResponse{}})
	hf.deps.NATSConnected = func() bool { return true }
	hf.deps.JetStream = func(context.Context) error { return nil }
	hf.deps.Centrifugo = func(context.Context) error { return nil }
	h := newHandler(hf.deps, protectedRoutes(hf.deps))
	for _, r := range []struct {
		path   string
		status int
	}{
		{logsPath + "?before=" + url.QueryEscape(endOf("")), http.StatusServiceUnavailable},
		{logsPath + "/tail", http.StatusOK},
		{"/health/ready", http.StatusOK},
	} {
		if res, body := serve(h, http.MethodGet, r.path, "", "", hf.cookie); res.StatusCode != r.status {
			t.Errorf("%s during the outage: %d %s, want %d", r.path, res.StatusCode, body, r.status)
		}
	}
}

// T15 (§6.3, D18; AC2) — the entry view is the live view plus kind, level, cursor and container:
// timestamp, stream and message equal RenderLogLine's (invalid UTF-8 included), level is its name or
// "", dataTruncated is split, a gap row is kind gap, the cursor decodes to the key and member; a
// divider carries both cursors and the earlier container's record, whose zero times are null.
func TestHistoryEntryViews(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0)
	odd := "bad \xff byte"
	gapKey := logstore.Key{TimeUnixNano: 2010, Stream: "stderr", Ord: logstore.OrdOf(4294967295, 0)}
	hf.reader.Add(containerID,
		logstore.Entry{Key: logstore.Key{TimeUnixNano: 2005, Stream: "stderr", Ord: 7000}, Message: odd, Level: loglevel.Warn, Split: true},
		logstore.Entry{Key: gapKey, Message: "gap", Kind: "gap"})
	res, body := serve(newHandler(hf.deps, protectedRoutes(hf.deps)), http.MethodGet, logsPath+"?before="+url.QueryEscape(endOf("")), "", "", hf.cookie)
	var page struct {
		Entries []map[string]any `json:"entries"`
		Older   *string          `json:"older"`
		Reached bool             `json:"reachedStart"`
		Reason  string           `json:"startReason"`
		Horizon string           `json:"archiveHorizon"`
	}
	if err := json.Unmarshal([]byte(body), &page); err != nil || res.StatusCode != http.StatusOK || len(page.Entries) != 7 {
		t.Fatalf("page: %d %s (%v), want 200 with 7 entries", res.StatusCode, body, err)
	}
	ts, stream, msg := centrifugo.RenderLogLine(2005, messagingv1.LogEntry_STREAM_STDERR, []byte(odd))
	split := page.Entries[5]
	if split["kind"] != "line" || split["timestamp"] != ts || split["stream"] != stream || split["message"] != msg ||
		split["level"] != "warn" || split["dataTruncated"] != true || split["containerId"] != containerID {
		t.Errorf("split row view %v, want the live view of it (%s %s %q), level warn, dataTruncated", split, ts, stream, msg)
	}
	c, err := logstore.DecodeCursor(split["cursor"].(string))
	if err != nil || c.ContainerID != containerID || c.Key != (logstore.Key{TimeUnixNano: 2005, Stream: "stderr", Ord: 7000}) {
		t.Errorf("split row cursor %v (%v), want its key in %s", c, err, containerID)
	}
	if g := page.Entries[6]; g["kind"] != "gap" || g["level"] != "" || g["dataTruncated"] != false {
		t.Errorf("gap row view %v, want kind gap, level \"\"", g)
	}
	d := page.Entries[2]
	rec, _ := d["container"].(map[string]any)
	if d["kind"] != "divider" || d["olderCursor"] != (logstore.Cursor{Key: logstore.Key{TimeUnixNano: 1<<63 - 1, Stream: "stdout", Ord: logstore.OrdMax}, ContainerID: olderID}).Encode() ||
		d["newerCursor"] != (logstore.Cursor{Key: logstore.Key{Stream: "stderr"}, ContainerID: containerID}).Encode() ||
		rec["id"] != olderID || rec["removedAt"] != "1970-01-01T00:00:00.0000015Z" || rec["composeService"] != "web" {
		t.Errorf("divider view %v, want end/start cursors around it and the earlier container's record", d)
	}
	nulls, _ := json.Marshal(newRecordView(history.Record{ID: olderID, Container: &messagingv1.ArchiveContainer{}}))
	if !strings.Contains(string(nulls), `"createdAt":null,"startedAt":null,"firstArchivedAt":null,"lastArchivedAt":null,"removedAt":null`) {
		t.Errorf("record view with zero times: %s, want each null", nulls)
	}
	if !page.Reached || page.Reason != "container-start" || page.Older != nil || page.Horizon != "1970-01-01T00:00:00.000002002Z" {
		t.Errorf("page edges: reachedStart %v %q, older %v, archiveHorizon %q", page.Reached, page.Reason, page.Older, page.Horizon)
	}
}

// T16 (D3, D19; AC5) — archived-containers lists the host's records newest last line first with
// removedAt, omits a denied one, is 500 on an authorizer error, and 404 archive_disabled with no
// record.
func TestArchivedContainers(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0)
	h := newHandler(hf.deps, protectedRoutes(hf.deps))
	type list struct {
		Containers []struct {
			ID        string  `json:"id"`
			RemovedAt *string `json:"removedAt"`
		} `json:"containers"`
	}
	res, body := serve(h, http.MethodGet, archivedPath, "", "", hf.cookie)
	var l list
	if err := json.Unmarshal([]byte(body), &l); err != nil || res.StatusCode != http.StatusOK || len(l.Containers) != 2 ||
		l.Containers[0].ID != containerID || l.Containers[0].RemovedAt != nil || l.Containers[1].ID != olderID || l.Containers[1].RemovedAt == nil {
		t.Errorf("list: %d %s, want the path container then the removed one", res.StatusCode, body)
	}
	hf.authz.deny = map[string]bool{olderID: true}
	if _, body := serve(h, http.MethodGet, archivedPath, "", "", hf.cookie); strings.Contains(body, olderID) || !strings.Contains(body, containerID) {
		t.Errorf("denied record: %s, want it omitted", body)
	}
	hf.members.errs[containerID] = errors.New("policy down")
	if res, _ := serve(h, http.MethodGet, archivedPath, "", "", hf.cookie); res.StatusCode != http.StatusInternalServerError {
		t.Errorf("authorizer error: %d, want 500", res.StatusCode)
	}
	hf.state.Put("host_01")
	if res, body := serve(h, http.MethodGet, archivedPath, "", "", hf.cookie); res.StatusCode != http.StatusNotFound ||
		strings.TrimSpace(body) != `{"version":1,"error":"archive_disabled"}` {
		t.Errorf("no record: %d %s, want 404 archive_disabled", res.StatusCode, body)
	}
	if calls := hf.reader.Calls(); len(calls) != 0 {
		t.Errorf("archived-containers made %d Reader calls, want none", len(calls))
	}
}
