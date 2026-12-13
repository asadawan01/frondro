package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

const exportRange = "from=1970-01-01T00:00:00Z&to=1970-01-01T00:00:01Z"

// T17 (§6.6; AC4) — the export over the two-member chain with the cap at 3: text and NDJSON bodies
// oldest member first, their Content-Type, an id-only attachment name and no-store; the cap is
// shared across members and ends with the marker; HEAD answers the headers without a Reader call.
func TestExportFormatAndCap(t *testing.T) {
	hf := newHistoryFixture(t, 3, 0)
	h := newHandler(hf.deps, protectedRoutes(hf.deps))
	ts := func(ns int64) string { return time.Unix(0, ns).UTC().Format(time.RFC3339Nano) }
	line := func(ns int64, msg, id string) string {
		return fmt.Sprintf(`{"kind":"line","timestamp":%q,"stream":"stdout","message":%q,"dataTruncated":false,"level":"","containerId":%q}`, ts(ns), msg, id)
	}
	for _, r := range []struct {
		format, ctype, name, body string
	}{
		{"text", "text/plain; charset=utf-8", "0123456789ab-0-1.log", ts(1001) + " stdout C1 row 0\n" + ts(1002) + " stdout C1 row 1\n" +
			ts(2001) + " stdout C0 row 0\n--- export truncated (lines) ---\n"},
		{"ndjson", "application/x-ndjson", "0123456789ab-0-1.ndjson", line(1001, "C1 row 0", olderID) + "\n" + line(1002, "C1 row 1", olderID) + "\n" +
			line(2001, "C0 row 0", containerID) + "\n" + `{"kind":"truncated","reason":"lines"}` + "\n"},
	} {
		res, body := serve(h, http.MethodGet, logsPath+"/export?"+exportRange+"&format="+r.format, "", "", hf.cookie)
		if res.StatusCode != http.StatusOK || body != r.body || res.Header.Get("Content-Type") != r.ctype ||
			res.Header.Get("Content-Disposition") != "attachment; filename="+r.name || res.Header.Get("Cache-Control") != "no-store" {
			t.Errorf("%s: %d %v\n%s\nwant %s, attachment %s, no-store and\n%s", r.format, res.StatusCode, res.Header, body, r.ctype, r.name, r.body)
		}
	}
	hf.reader.Calls()
	res, body := serve(h, http.MethodHead, logsPath+"/export?"+exportRange, "", "", hf.cookie)
	if calls := hf.reader.Calls(); res.StatusCode != http.StatusOK || body != "" || len(calls) != 0 ||
		res.Header.Get("Content-Disposition") != "attachment; filename=0123456789ab-0-1.log" {
		t.Errorf("HEAD: %d %v %q after %d Reader calls, want 200 with the headers and no call", res.StatusCode, res.Header, body, len(calls))
	}
}

// getExport runs one export against a real server and returns its status and what was read.
func getExport(t *testing.T, srv *httptest.Server, cookie *http.Cookie, query string) (int, string, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+logsPath+"/export?"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.AddCookie(cookie)
	res, err := srv.Client().Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	return res.StatusCode, string(b), err
}

// T18 (D12, §6.6; AC4) — an error before the first row is its JSON 503; one after rows aborts the
// transfer, so the client reads an unexpected EOF; on a server whose WriteTimeout is 1 s an export
// that takes 2 s completes through the rolling write deadline; the time cap ends one with its marker.
func TestExportFailureAndDeadline(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0)
	hf.reader.Hook = func(_ context.Context, c historytest.Call) error {
		if c.Method == "export" {
			return logstore.ErrUnavailable
		}
		return nil
	}
	res, body := serve(newHandler(hf.deps, protectedRoutes(hf.deps)), http.MethodGet, logsPath+"/export?"+exportRange, "", "", hf.cookie)
	if res.StatusCode != http.StatusServiceUnavailable || strings.TrimSpace(body) != `{"version":1,"error":"archive_unavailable"}` {
		t.Errorf("error before any row: %d %s, want the JSON 503", res.StatusCode, body)
	}

	for i, id := range []string{olderID, containerID} {
		for j := 2; j < 12; j++ {
			hf.reader.Add(id, logstore.Entry{Key: logstore.Key{TimeUnixNano: int64(1000*(i+1) + 1 + j), Stream: "stderr"}, Message: "more"})
		}
	}
	// serveWith serves the fixture on a real server with a 1 s WriteTimeout; exportTime 0 is 15 min.
	serveWith := func(exportTime time.Duration, row func(int) error) *httptest.Server {
		hf.reader.Hook, hf.reader.ExportRow = nil, row
		svc, err := history.New(history.Config{Reader: hf.reader, State: hf.state, Authorizer: hf.members,
			QueryTimeout: 10 * time.Second, ExportMaxLines: 1000, ExportMaxDuration: exportTime})
		if err != nil {
			t.Fatal(err)
		}
		d := hf.deps
		d.History = svc
		srv := httptest.NewUnstartedServer(newHandler(d, protectedRoutes(d)))
		srv.Config.WriteTimeout = time.Second
		srv.Start()
		t.Cleanup(srv.Close)
		return srv
	}

	fail := serveWith(0, func(n int) error {
		if n == 5 {
			return logstore.ErrUnavailable
		}
		return nil
	})
	if status, _, err := getExport(t, fail, hf.cookie, exportRange); status != http.StatusOK || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("error after rows: %d, read error %v; want 200 then an unexpected EOF", status, err)
	}

	slow := serveWith(0, func(int) error { time.Sleep(85 * time.Millisecond); return nil }) // 24 rows ≈ 2 s
	status, body, err := getExport(t, slow, hf.cookie, exportRange)
	if status != http.StatusOK || err != nil || strings.Count(body, "\n") != 24 || strings.Contains(body, "truncated") {
		t.Errorf("2 s export on a 1 s WriteTimeout: %d, %d lines, read error %v; want all 24 lines", status, strings.Count(body, "\n"), err)
	}

	capped := serveWith(300*time.Millisecond, func(int) error { time.Sleep(50 * time.Millisecond); return nil })
	status, body, err = getExport(t, capped, hf.cookie, exportRange)
	if status != http.StatusOK || err != nil || !strings.HasSuffix(body, "--- export truncated (time) ---\n") || strings.Count(body, "\n") > 10 {
		t.Errorf("time cap: %d, read error %v, body %q; want a few lines then the time marker", status, err, body)
	}
}
