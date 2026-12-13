package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// logsearch.go serves the cross-container history rows (L1 🔶22 choice 6c; L1_SCOPE.md §3.4.18;
// spec L1-M9-W22) over the one history.Service: every viewable archived container of the selected
// hosts, removed ones included, merged newest first and paged by a cursor with c "" (D3, D4), and
// the same selection's histogram. Both are scopeNone rows: the session runs, and authorization is
// the Service's per-host and per-record cut, a denied host or record silently left out (D6). No log
// line carries a search term, a cursor, a selector item, line content or a username (D22).
//
//	GET /api/v1/logs/search      the merged, newest-first page
//	GET /api/v1/logs/histogram   the same selection's counts
//
// Statuses — the documentation of record (spec §6.1). First match wins; every body is no-store.
//
//	success                                                        200 (search / histogram body)
//	no or bad session                                              401 unauthenticated            (session middleware)
//	bad query parameter                                            400 invalid_* (first failing key, parseSearchQuery's order)
//	before whose cursor has c ≠ ""                                 400 invalid_cursor             (D3)
//	nil History or Hosts; no session user                          500 internal_error
//	a listed host unregistered                                     404 host_not_found             (D7)
//	registry List failed                                           500 internal_error + one Error line
//	authz error on a host or a record                              500 internal_error + one Error line (D6)
//	no viewable host has a record, a state read failed             503 archive_unavailable + one Warn line (D9)
//	no viewable host has a record, none failed                     404 archive_disabled           (D9)
//	effective from not before to (histogram, after defaults)       400 invalid_range              (D11)
//	read pool or caller's share full                               503 busy
//	store unreachable, timeout, credentials, tie group over bound  503 archive_unavailable + one Warn line (ErrAuth: Error, named; D4)
//	Searcher not configured                                        500 internal_error + one Error line
//	client cancelled                                               nothing written
//	anything else                                                  500 internal_error + one Error line
//	partial: some hosts' state failed or had no record             200, those hosts in unsearched; one Warn line per failed state read (D9, D22)

// Search bounds and defaults (spec §6.2, D21).
const (
	defaultSearchLimit = 100
	maxListItems       = 100
	maxSelectorBytes   = 255
	searchRoutePage    = "search"
	searchRouteCount   = "histogram"
)

// searchQuery is a validated search query; nil lists, times and cursors were omitted.
type searchQuery struct {
	hosts, containers, names, services []string
	filter                             logstore.Filter
	limit                              int
	before                             *logstore.Cursor
	from, to                           *time.Time
	buckets                            int
}

// parseList reads one comma-list key (D5): present, it holds 1–maxListItems items, each non-empty
// and passing valid; repeats are dropped, which is not clamping.
func parseList(v url.Values, key string, valid func(string) bool) ([]string, bool) {
	if !v.Has(key) {
		return nil, true
	}
	items := strings.Split(v.Get(key), ",")
	if len(items) > maxListItems {
		return nil, false
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		if it == "" || !valid(it) {
			return nil, false
		}
		if !slices.Contains(out, it) {
			out = append(out, it)
		}
	}
	return out, true
}

func validHost(s string) bool { return subjects.ValidateHostID(s) == nil }

func validSelector(s string) bool { return len(s) <= maxSelectorBytes && utf8.ValidString(s) }

// parseSearchQuery validates route's keys in the spec §6.2 order: hosts, containers, names,
// services, before, limit, q, case, stream, level, from, to, buckets, then a from not before to. It
// reads each key's first value, ignores unknown keys (chain, at, after and around among them), and
// rejects, never clamps. code is "" when valid.
func parseSearchQuery(v url.Values, route string) (searchQuery, string) {
	sq := searchQuery{limit: defaultSearchLimit, buckets: defaultBuckets}
	var ok bool
	for _, l := range []struct {
		key, code string
		dst       *[]string
		valid     func(string) bool
	}{
		{"hosts", codeInvalidHosts, &sq.hosts, validHost},
		{"containers", codeInvalidContainers, &sq.containers, fullContainerID},
		{"names", codeInvalidNames, &sq.names, validSelector},
		{"services", codeInvalidServices, &sq.services, validSelector},
	} {
		if *l.dst, ok = parseList(v, l.key, l.valid); !ok {
			return searchQuery{}, l.code
		}
	}
	if route == searchRoutePage {
		if v.Has("before") {
			c, err := logstore.DecodeCursor(v.Get("before"))
			if err != nil || c.ContainerID != "" { // a per-container cursor is no position here (D3)
				return searchQuery{}, codeInvalidCursor
			}
			sq.before = &c
		}
		if v.Has("limit") {
			if sq.limit, ok = parseBounded(v.Get("limit"), 1, maxPageLimit); !ok {
				return searchQuery{}, codeInvalidLimit
			}
		}
	}
	var code string
	if sq.filter, code = parseFilter(v); code != "" {
		return searchQuery{}, code
	}
	if v.Has("from") {
		if sq.from, ok = parseInstant(v.Get("from")); !ok {
			return searchQuery{}, codeInvalidFrom
		}
	}
	if v.Has("to") {
		if sq.to, ok = parseInstant(v.Get("to")); !ok {
			return searchQuery{}, codeInvalidTo
		}
	}
	if route == searchRouteCount && v.Has("buckets") {
		if sq.buckets, ok = parseBounded(v.Get("buckets"), 1, maxBuckets); !ok {
			return searchQuery{}, codeInvalidBuckets
		}
	}
	if sq.from != nil && sq.to != nil && !sq.from.Before(*sq.to) { // both given: refused before any I/O
		return searchQuery{}, codeInvalidRange
	}
	return sq, ""
}

// beginSearch runs the checks both rows share, in the status table's order: the query, the
// collaborators and the session user, then the hosts: each listed one through the registry (an
// unregistered one is 404 and nothing reaches the state or the store), or every registered host.
func (h *historyHandlers) beginSearch(w http.ResponseWriter, r *http.Request, route string) (searchQuery, auth.User, bool) {
	sq, code := parseSearchQuery(r.URL.Query(), route)
	if code != "" {
		writeError(w, http.StatusBadRequest, code)
		return sq, auth.User{}, false
	}
	user, ok := auth.UserFromContext(r.Context())
	if h.history == nil || h.hosts == nil || !ok || user.Username == "" {
		writeError(w, http.StatusInternalServerError, codeInternal)
		return sq, auth.User{}, false
	}
	if sq.hosts != nil {
		for _, id := range sq.hosts {
			if _, err := h.hosts.Get(r.Context(), id); err != nil {
				h.fail(w, r, err)
				return sq, auth.User{}, false
			}
		}
		return sq, user, true
	}
	all, err := h.hosts.List(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return sq, auth.User{}, false
	}
	sq.hosts = make([]string, 0, len(all))
	for _, hst := range all {
		sq.hosts = append(sq.hosts, hst.ID)
	}
	return sq, user, true
}

// logUnsearched writes one Warn line per host whose state read failed (D9, D22).
func (h *historyHandlers) logUnsearched(r *http.Request, fs []history.HostFailure) {
	for _, f := range fs {
		if errors.Is(f.Err, history.ErrStateUnavailable) {
			h.log.LogAttrs(r.Context(), slog.LevelWarn, "archive state unavailable; host not searched",
				logging.RequestID(RequestIDFromContext(r.Context())), logging.HostID(f.HostID), slog.Any("error", f.Err))
		}
	}
}

// ---- views (spec §6.3)

type searchLineView struct {
	lineView
	HostID string `json:"hostId"`
}

type searchRecordView struct {
	HostID string `json:"hostId"`
	recordView
}

type unsearchedView struct {
	HostID string `json:"hostId"`
	Error  string `json:"error"` // "archive_unavailable" | "archive_disabled"
}

type searchBody struct {
	Version      int                `json:"version"`
	Entries      []searchLineView   `json:"entries"` // newest first (D3); [] never null
	Older        *string            `json:"older"`
	ReachedStart bool               `json:"reachedStart"`
	ScannedTo    *string            `json:"scannedTo"`
	Containers   []searchRecordView `json:"containers"`
	Searched     int                `json:"searched"`
	NotSearched  int                `json:"notSearched"`
	Unsearched   []unsearchedView   `json:"unsearched"`
}

type searchHistogramBody struct {
	histogramBody
	Searched    int              `json:"searched"`
	NotSearched int              `json:"notSearched"`
	Unsearched  []unsearchedView `json:"unsearched"`
}

func newUnsearchedViews(fs []history.HostFailure) []unsearchedView {
	out := make([]unsearchedView, 0, len(fs))
	for _, f := range fs {
		code := codeArchiveDisabled
		if errors.Is(f.Err, history.ErrStateUnavailable) {
			code = codeArchiveUnavailable
		}
		out = append(out, unsearchedView{HostID: f.HostID, Error: code})
	}
	return out
}

func newSearchBody(p history.SearchPage) searchBody {
	entries := make([]searchLineView, 0, len(p.Lines))
	for _, l := range p.Lines {
		entries = append(entries, searchLineView{lineView: newLineView(l.Line, true), HostID: l.HostID})
	}
	containers := make([]searchRecordView, 0, len(p.Records))
	for _, r := range p.Records {
		containers = append(containers, searchRecordView{HostID: r.HostID, recordView: newRecordView(r.Record)})
	}
	return searchBody{Version: ResponseVersion, Entries: entries, Older: cursorView(p.Older), ReachedStart: p.ReachedStart,
		ScannedTo: timeView(p.ScannedTo), Containers: containers, Searched: p.Searched, NotSearched: p.NotSearched,
		Unsearched: newUnsearchedViews(p.Unsearched)}
}

// ---- handlers

// search is one merged page under historyBudget: one Searcher call (D1).
func (h *historyHandlers) search(w http.ResponseWriter, r *http.Request) {
	sq, user, ok := h.beginSearch(w, r, searchRoutePage)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), historyBudget)
	defer cancel()
	p, err := h.history.Search(ctx, user, history.SearchRequest{Hosts: sq.hosts, Containers: sq.containers, Names: sq.names,
		Services: sq.services, Filter: sq.filter, Limit: sq.limit, Before: sq.before, From: sq.from, To: sq.to})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.logUnsearched(r, p.Unsearched)
	writeJSON(w, http.StatusOK, newSearchBody(p))
}

// searchHistogram is the selection's counts under historyBudget.
func (h *historyHandlers) searchHistogram(w http.ResponseWriter, r *http.Request) {
	sq, user, ok := h.beginSearch(w, r, searchRouteCount)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), historyBudget)
	defer cancel()
	hg, err := h.history.SearchHistogram(ctx, user, history.SearchHistogramRequest{Hosts: sq.hosts, Containers: sq.containers,
		Names: sq.names, Services: sq.services, Filter: sq.filter, From: sq.from, To: sq.to, Buckets: sq.buckets})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.logUnsearched(r, hg.Unsearched)
	writeJSON(w, http.StatusOK, searchHistogramBody{histogramBody: newHistogramBody(hg.Histogram), Searched: hg.Searched,
		NotSearched: hg.NotSearched, Unsearched: newUnsearchedViews(hg.Unsearched)})
}
