package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

const (
	searchPath          = "/api/v1/logs/search"
	searchHistogramPath = "/api/v1/logs/histogram"
)

// A1 (§6.2; AC3) — the first failing key in §6.2's order decides the 400 (containers precedes an
// also-invalid q), before any registry, state or store I/O.
func TestSearchQueryFirstFailingKey(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0)
	h := newHandler(hf.deps, protectedRoutes(hf.deps))
	res, body := serve(h, http.MethodGet, searchPath+"?containers=abc&q=", "", "", hf.cookie)
	if res.StatusCode != http.StatusBadRequest || strings.TrimSpace(body) != `{"version":1,"error":"invalid_containers"}` {
		t.Errorf("%d %s, want 400 invalid_containers", res.StatusCode, body)
	}
	if reads, calls, states := hf.store.take(), hf.reader.Calls(), hf.state.Reads(); reads != 0 || len(calls) != 0 || states != 0 {
		t.Errorf("a rejected query made %d registry reads, %d Searcher calls, %d state reads; want none", reads, len(calls), states)
	}
}

// A2 (§6.1, §6.3; AC2, AC3, AC4) — over two registered hosts: the session is required; the search
// merges both hosts newest first with hostId and containerId on every entry and exactly the
// entries' records; the histogram counts the same targets; a per-container cursor, an
// unregistered host and an archive with no record anywhere are refused with their codes.
func TestSearchRoutes(t *testing.T) {
	hf := newHistoryFixture(t, 1000, 0)
	other := strings.Repeat("2", 64)
	hf.state.Put("host_02", historytest.Record(other, historytest.Container("api", "", "", 0, false, 1400), 1500, 2500, 0))
	for _, ns := range []int64{1500, 2500} {
		hf.reader.Add(other, logstore.Entry{Key: logstore.Key{TimeUnixNano: ns, Stream: "stderr"}, Message: "other"})
	}
	h := newHandler(hf.deps, protectedRoutes(hf.deps))
	for _, p := range []string{searchPath, searchHistogramPath} {
		if res, _ := serve(h, http.MethodGet, p, "", "", nil); res.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s without a session: %d, want 401", p, res.StatusCode)
		}
	}

	res, raw := serve(h, http.MethodGet, searchPath, "", "", hf.cookie)
	var page struct {
		Entries []struct {
			HostID      string `json:"hostId"`
			ContainerID string `json:"containerId"`
			Timestamp   string `json:"timestamp"`
			Cursor      string `json:"cursor"`
		} `json:"entries"`
		Containers []struct {
			HostID string `json:"hostId"`
			ID     string `json:"id"`
		} `json:"containers"`
		ReachedStart bool `json:"reachedStart"`
		Searched     int  `json:"searched"`
	}
	if err := json.Unmarshal([]byte(raw), &page); err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("search: %d %s (%v)", res.StatusCode, raw, err)
	}
	var order, records []string
	for _, e := range page.Entries {
		order = append(order, fmt.Sprintf("%s/%c", e.HostID, e.ContainerID[0]))
	}
	for _, c := range page.Containers {
		records = append(records, fmt.Sprintf("%s/%c", c.HostID, c.ID[0]))
	}
	if want := []string{"host_02/2", "host_01/0", "host_01/0", "host_02/2", "host_01/1", "host_01/1"}; !slices.Equal(order, want) ||
		!slices.Equal(records, []string{"host_01/0", "host_01/1", "host_02/2"}) || !page.ReachedStart || page.Searched != 3 ||
		!strings.Contains(raw, `"unsearched":[]`) || !strings.Contains(raw, `"older":null`) {
		t.Errorf("search: entries %v, containers %v, body %s; want both hosts merged newest first and their three records", order, records, raw)
	}

	res, raw = serve(h, http.MethodGet, searchHistogramPath+"?buckets=7", "", "", hf.cookie)
	var hist struct {
		Buckets  []json.RawMessage `json:"buckets"`
		Total    int               `json:"total"`
		Searched int               `json:"searched"`
	}
	if err := json.Unmarshal([]byte(raw), &hist); err != nil || res.StatusCode != http.StatusOK || len(hist.Buckets) != 7 || hist.Searched != 3 || hist.Total != 6 {
		t.Errorf("histogram: %d %s (%v); want 7 buckets, searched 3, total 6", res.StatusCode, raw, err)
	}

	for _, r := range []struct{ query, status, code string }{
		{"before=" + url.QueryEscape(page.Entries[0].Cursor), "400", "invalid_cursor"},
		{"hosts=host_01,nohost", "404", "host_not_found"},
	} {
		res, body := serve(h, http.MethodGet, searchPath+"?"+r.query, "", "", hf.cookie)
		if got := fmt.Sprint(res.StatusCode); got != r.status || strings.TrimSpace(body) != `{"version":1,"error":"`+r.code+`"}` {
			t.Errorf("%s: %s %s, want %s %s", r.query, got, body, r.status, r.code)
		}
	}
	hf.state.Put("host_01")
	hf.state.Put("host_02")
	for _, p := range []string{searchPath, searchHistogramPath} {
		if res, body := serve(h, http.MethodGet, p, "", "", hf.cookie); res.StatusCode != http.StatusNotFound ||
			strings.TrimSpace(body) != `{"version":1,"error":"archive_disabled"}` {
			t.Errorf("%s with no record anywhere: %d %s, want 404 archive_disabled", p, res.StatusCode, body)
		}
	}
}
