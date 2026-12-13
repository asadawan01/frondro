package api

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// T5.3 — every response carries a fresh request_id that equals the one on its `http request`
// line; an inbound X-Request-ID is never trusted or echoed (spec AC5, D13).
func TestRequestLogging(t *testing.T) {
	var logs bytes.Buffer
	h := NewHandler(Deps{Logger: logging.New(&logs, slog.LevelDebug), Metrics: metrics.NewBackend().Registry.Handler()})

	var ids []string
	for _, tc := range []struct{ path, inbound string }{{"/api/x", ""}, {"/api/x?token=q", "evil"}, {"/health/live", ""}} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		if tc.inbound != "" {
			req.Header.Set(HeaderRequestID, tc.inbound)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		ids = append(ids, rec.Header().Get(HeaderRequestID))
	}

	format := regexp.MustCompile(`^[0-9a-f]{32}$`)
	if ids[0] == ids[1] || ids[1] == ids[2] || ids[0] == ids[2] {
		t.Errorf("request ids %q are not pairwise distinct", ids)
	}
	var lines []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if m["msg"] == "http request" {
			lines = append(lines, m)
		}
	}
	if len(lines) != 3 {
		t.Fatalf("%d http request lines, want 3\n%s", len(lines), logs.String())
	}
	want := []struct {
		level, path string
		status      float64
	}{{"INFO", "/api/x", 401}, {"INFO", "/api/x", 401}, {"DEBUG", "/health/live", 200}} // /api/ is behind the session (spec MVP-M1-B03 D11)
	for i, line := range lines {
		if !format.MatchString(ids[i]) || line[logging.KeyRequestID] != ids[i] || line["level"] != want[i].level ||
			line["method"] != "GET" || line["path"] != want[i].path || line["status"] != want[i].status {
			t.Errorf("request %d: header id %q, log line %v; want the same 32-hex id, %s %s %v",
				i, ids[i], line, want[i].level, want[i].path, want[i].status)
		}
	}
	if strings.Contains(logs.String(), "evil") || strings.Contains(logs.String(), "token=q") {
		t.Errorf("logs contain the inbound id or the query string\n%s", logs.String())
	}
}
