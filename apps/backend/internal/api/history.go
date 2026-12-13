package api

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// history.go serves the log history routes (L1 🔶22; L1_SCOPE.md §3.4.18; spec L1-M9-B26) over
// the one history.Service (D13): a container's page, histogram and export across its chain of
// earlier containers, and the host's archived containers. They read the store and the archive
// state only, never an agent, so an offline host's history is served and logs/tail is untouched
// by a store outage (D10, D14). No log line carries a search term, a cursor or line content.
//
//	GET /api/v1/hosts/{hostId}/containers/{containerId}/logs             a page (§6.3)
//	GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/histogram   counts (§6.6)
//	GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/export      a streamed download (history_export.go)
//	GET /api/v1/hosts/{hostId}/archived-containers                       the host's records (§6.8)
//
// Statuses — the documentation of record (spec §6.1). First match wins; every body is no-store.
//
//	success                                                          200 (page / histogram / list body, or the stream)
//	no or bad session                                                401 unauthenticated            (session middleware)
//	bad hostId / containerId syntax                                  400 invalid_host_id / invalid_container_id (guard)
//	authz false / error on the path id                               403 forbidden / 500 internal_error (guard)
//	containerId not 64 lowercase hex                                 400 invalid_container_id       (D5)
//	bad query parameter                                              400 invalid_* (first failing key, in parseHistoryQuery's order)
//	nil History or Hosts; no session user                            500 internal_error
//	unregistered host                                                404 host_not_found             (D10)
//	state read failed, undecodable, or host_id ≠ key                 503 archive_unavailable + one Warn line (invariant 8)
//	no record of the container (archived-containers: no records)     404 archive_disabled           (D3)
//	cursor's c outside the resolved chain                            400 invalid_cursor             (D8)
//	effective from not before to (after the defaults)                400 invalid_range
//	authz error on a chain member or listed record                   500 internal_error + one Error line (D9)
//	read pool or caller's share full                                 503 busy
//	store unreachable, timeout, credentials refused, budget expired  503 archive_unavailable + one Warn line (ErrAuth: Error, named)
//	client cancelled                                                 nothing written
//	anything else                                                    500 internal_error + one Error line

// historyBudget is a page's or histogram's whole deadline, below the server's WriteTimeout, as the
// MCP call budget is (D12).
const historyBudget = WriteTimeout - 5*time.Second

// Query bounds and defaults (spec §6.1, D11).
const (
	defaultPageLimit  = 500
	maxPageLimit      = 1000
	maxQueryRunes     = 256
	defaultBuckets    = 100
	maxBuckets        = 200
	formatText        = "text"
	formatNDJSON      = "ndjson"
	historyRoutePage  = "page"
	historyRouteCount = "histogram"
	historyRouteFile  = "export"
)

// historyQuery is a validated query; nil times and cursors were omitted.
type historyQuery struct {
	filter                logstore.Filter
	chain                 bool
	limit                 int
	before, after, around *logstore.Cursor
	at, from, to          *time.Time
	buckets               int
	format                string
}

// parseInstant reads RFC 3339 (nano) in [epoch, time.Unix(0, MaxInt64)], compared before any
// UnixNano (spec MVP-M5-B14 §7 F3).
func parseInstant(s string) (*time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || t.Before(time.Unix(0, 0)) || t.After(time.Unix(0, math.MaxInt64)) {
		return nil, false
	}
	return &t, true
}

func parseBounded(s string, lo, hi uint64) (int, bool) {
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil || n < lo || n > hi {
		return 0, false
	}
	return int(n), true
}

// parseHistoryQuery validates route's keys in the spec §6.1 order: the mode, its value, limit, q,
// case, stream, level, chain, from, to, buckets, format, then a from not before to. It reads each
// key's first value, ignores unknown keys, and rejects, never clamps. code is "" when valid.
func parseHistoryQuery(v url.Values, route string) (historyQuery, string) {
	hq := historyQuery{chain: true, limit: defaultPageLimit, buckets: defaultBuckets, format: formatText}
	if route == historyRoutePage {
		mode := ""
		for _, k := range []string{"before", "after", "around", "at"} {
			if v.Has(k) {
				if mode != "" {
					return historyQuery{}, codeInvalidMode
				}
				mode = k
			}
		}
		switch mode {
		case "":
			return historyQuery{}, codeInvalidMode
		case "at":
			t, ok := parseInstant(v.Get("at"))
			if !ok {
				return historyQuery{}, codeInvalidAt
			}
			hq.at = t
		default:
			c, err := logstore.DecodeCursor(v.Get(mode))
			if err != nil {
				return historyQuery{}, codeInvalidCursor
			}
			switch mode {
			case "before":
				hq.before = &c
			case "after":
				hq.after = &c
			default:
				hq.around = &c
			}
		}
		if v.Has("limit") {
			n, ok := parseBounded(v.Get("limit"), 1, maxPageLimit)
			if !ok {
				return historyQuery{}, codeInvalidLimit
			}
			hq.limit = n
		}
	}
	var code string
	if hq.filter, code = parseFilter(v); code != "" {
		return historyQuery{}, code
	}
	if v.Has("chain") {
		switch v.Get("chain") {
		case "true":
		case "false":
			hq.chain = false
		default:
			return historyQuery{}, codeInvalidChain
		}
	}
	if route == historyRoutePage {
		return hq, ""
	}
	var ok bool
	if v.Has("from") {
		if hq.from, ok = parseInstant(v.Get("from")); !ok {
			return historyQuery{}, codeInvalidFrom
		}
	}
	if v.Has("to") {
		if hq.to, ok = parseInstant(v.Get("to")); !ok {
			return historyQuery{}, codeInvalidTo
		}
	}
	if route == historyRouteCount && v.Has("buckets") {
		if hq.buckets, ok = parseBounded(v.Get("buckets"), 1, maxBuckets); !ok {
			return historyQuery{}, codeInvalidBuckets
		}
	}
	if route == historyRouteFile && v.Has("format") {
		if hq.format = v.Get("format"); hq.format != formatText && hq.format != formatNDJSON {
			return historyQuery{}, codeInvalidFormat
		}
	}
	if hq.from != nil && hq.to != nil && !hq.from.Before(*hq.to) { // both given: refused before any I/O
		return historyQuery{}, codeInvalidRange
	}
	return hq, ""
}

// parseFilter validates q, case, stream and level in that order, as every history and search
// route reads them; code is "" when valid.
func parseFilter(v url.Values) (logstore.Filter, string) {
	var f logstore.Filter
	if v.Has("q") {
		q := v.Get("q")
		if q == "" || !utf8.ValidString(q) || utf8.RuneCountInString(q) > maxQueryRunes {
			return f, codeInvalidQ
		}
		f.Q = q
	}
	if v.Has("case") {
		switch v.Get("case") {
		case "sensitive":
			f.CaseSensitive = true
		case "insensitive":
		default:
			return f, codeInvalidCase
		}
	}
	if v.Has("stream") {
		if s := v.Get("stream"); s != "stdout" && s != "stderr" {
			return f, codeInvalidStream
		}
		f.Stream = v.Get("stream")
	}
	if v.Has("level") {
		l, ok := loglevel.Parse(v.Get("level"))
		if !ok || l == loglevel.None {
			return f, codeInvalidLevel
		}
		f.MinLevel = l
	}
	return f, ""
}

// fullContainerID is the archive's key form, 64 lowercase hex (D5): the guard admits shorter ids.
func fullContainerID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if (id[i] < '0' || id[i] > '9') && (id[i] < 'a' || id[i] > 'f') {
			return false
		}
	}
	return true
}

// historyHandlers serves the four history rows of protectedRoutes. The guard has validated the
// path ids and authorized the path container; history.Service checks every other member (D9).
type historyHandlers struct {
	log     *slog.Logger
	hosts   *hosts.Registry
	history *history.Service // nil → the four routes 500
}

// begin runs the checks the history routes share, in the status table's order, after the guard:
// the D5 hex check, the query (route "" reads none), the collaborators and the session user, then
// the registry, so an unregistered host is 404 and nothing reaches the state or the store.
func (h *historyHandlers) begin(w http.ResponseWriter, r *http.Request, route string) (historyQuery, auth.User, bool) {
	hostID, containerID := r.PathValue("hostId"), r.PathValue("containerId")
	var hq historyQuery
	if route != "" {
		if !fullContainerID(containerID) {
			writeError(w, http.StatusBadRequest, codeInvalidContainerID)
			return hq, auth.User{}, false
		}
		var code string
		if hq, code = parseHistoryQuery(r.URL.Query(), route); code != "" {
			writeError(w, http.StatusBadRequest, code)
			return hq, auth.User{}, false
		}
	}
	user, ok := auth.UserFromContext(r.Context())
	if h.history == nil || h.hosts == nil || !ok || user.Username == "" {
		writeError(w, http.StatusInternalServerError, codeInternal)
		return hq, auth.User{}, false
	}
	if _, err := h.hosts.Get(r.Context(), hostID); err != nil {
		h.fail(w, r, err)
		return hq, auth.User{}, false
	}
	return hq, user, true
}

func (hq historyQuery) query(r *http.Request) history.Query {
	return history.Query{HostID: r.PathValue("hostId"), ContainerID: r.PathValue("containerId"), Filter: hq.filter, Chain: hq.chain}
}

// fail renders err per the status table; only the 500s and the archive_unavailable 503s log, one
// line each, with the request, host and container ids and the error, which never carries a search
// term or a store reply (logstore.go).
func (h *historyHandlers) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled): // the client went away: write nothing
		return
	case errors.Is(err, hosts.ErrHostNotFound):
		writeError(w, http.StatusNotFound, codeHostNotFound)
	case errors.Is(err, history.ErrNotArchived):
		writeError(w, http.StatusNotFound, codeArchiveDisabled)
	case errors.Is(err, history.ErrCursorScope):
		writeError(w, http.StatusBadRequest, codeInvalidCursor)
	case errors.Is(err, history.ErrInvalidRange):
		writeError(w, http.StatusBadRequest, codeInvalidRange)
	case errors.Is(err, history.ErrAuthz):
		h.logFailure(r, slog.LevelError, "authorization check failed", err)
		writeError(w, http.StatusInternalServerError, codeInternal)
	case errors.Is(err, logstore.ErrBusy):
		writeError(w, http.StatusServiceUnavailable, codeBusy)
	case errors.Is(err, logstore.ErrAuth):
		h.logFailure(r, slog.LevelError, "log store refused the backend's credentials", err)
		writeError(w, http.StatusServiceUnavailable, codeArchiveUnavailable)
	case errors.Is(err, history.ErrStateUnavailable), errors.Is(err, logstore.ErrUnavailable),
		errors.Is(err, logstore.ErrQueryTimeout), errors.Is(err, context.DeadlineExceeded):
		h.logFailure(r, slog.LevelWarn, "log history unavailable", err)
		writeError(w, http.StatusServiceUnavailable, codeArchiveUnavailable)
	default:
		h.logFailure(r, slog.LevelError, "log history request failed", err)
		writeError(w, http.StatusInternalServerError, codeInternal)
	}
}

func (h *historyHandlers) logFailure(r *http.Request, level slog.Level, msg string, err error) {
	ctx := r.Context()
	attrs := []slog.Attr{logging.RequestID(RequestIDFromContext(ctx))}
	if id := r.PathValue("hostId"); id != "" { // the search routes have no path host (spec L1-M9-W22 D22)
		attrs = append(attrs, logging.HostID(id))
	}
	if id := r.PathValue("containerId"); id != "" {
		attrs = append(attrs, logging.ContainerID(id))
	}
	h.log.LogAttrs(ctx, level, msg, append(attrs, slog.Any("error", err))...)
}

// ---- views (spec §6.3, §6.6, §6.8): camelCase, version 1, UTC RFC3339Nano times

// recordView is one archived container; a zero time is null.
type recordView struct {
	ID              string  `json:"id"`
	Name            string  `json:"name"`
	Image           string  `json:"image"`
	ComposeProject  string  `json:"composeProject"`
	ComposeService  string  `json:"composeService"`
	ComposeNumber   uint32  `json:"composeNumber"`
	ComposeOneoff   bool    `json:"composeOneoff"`
	CreatedAt       *string `json:"createdAt"`
	StartedAt       *string `json:"startedAt"`
	FirstArchivedAt *string `json:"firstArchivedAt"`
	LastArchivedAt  *string `json:"lastArchivedAt"`
	RemovedAt       *string `json:"removedAt"`
}

func instant(ns int64) *string {
	if ns == 0 {
		return nil
	}
	s := time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
	return &s
}

func timeView(t *time.Time) *string {
	if t == nil {
		return nil
	}
	s := t.UTC().Format(time.RFC3339Nano)
	return &s
}

func newRecordView(r history.Record) recordView {
	c := r.Container
	return recordView{ID: r.ID, Name: c.GetName(), Image: c.GetImage(), ComposeProject: c.GetComposeProject(),
		ComposeService: c.GetComposeService(), ComposeNumber: c.GetComposeNumber(), ComposeOneoff: c.GetComposeOneoff(),
		CreatedAt: instant(c.GetCreatedUnixNano()), StartedAt: instant(c.GetStartedUnixNano()),
		FirstArchivedAt: instant(r.FirstArchived), LastArchivedAt: instant(r.LastArchived), RemovedAt: instant(r.Removed)}
}

func newRecordViews(rs []history.Record) []recordView {
	out := make([]recordView, 0, len(rs))
	for _, r := range rs {
		out = append(out, newRecordView(r))
	}
	return out
}

// lineView is one stored row: the live view (centrifugo.RenderLogLine) plus kind, level, cursor and
// its container (D18). dataTruncated is the row's split flag. The export omits the cursor.
type lineView struct {
	Kind          string `json:"kind"` // "line" | "gap"
	Timestamp     string `json:"timestamp"`
	Stream        string `json:"stream"`
	Message       string `json:"message"`
	DataTruncated bool   `json:"dataTruncated"`
	Level         string `json:"level"` // "" when the line has none
	Cursor        string `json:"cursor,omitempty"`
	ContainerID   string `json:"containerId"`
}

func newLineView(l history.Line, withCursor bool) lineView {
	e := l.Entry
	s := messagingv1.LogEntry_STREAM_STDOUT
	if e.Key.Stream == "stderr" {
		s = messagingv1.LogEntry_STREAM_STDERR
	}
	ts, stream, msg := centrifugo.RenderLogLine(e.Key.TimeUnixNano, s, []byte(e.Message))
	v := lineView{Kind: "line", Timestamp: ts, Stream: stream, Message: msg, DataTruncated: e.Split, Level: e.Level.String(), ContainerID: l.ContainerID}
	if e.Kind == "gap" {
		v.Kind = "gap"
	}
	if withCursor {
		v.Cursor = logstore.Cursor{Key: e.Key, ContainerID: l.ContainerID}.Encode()
	}
	return v
}

// dividerView sits between two members; container is the earlier one.
type dividerView struct {
	Kind        string     `json:"kind"` // "divider"
	OlderCursor string     `json:"olderCursor"`
	NewerCursor string     `json:"newerCursor"`
	Container   recordView `json:"container"`
}

type pageBody struct {
	Version        int          `json:"version"`
	Entries        []any        `json:"entries"` // lineView | dividerView, ascending; [] never null
	Older          *string      `json:"older"`
	Newer          *string      `json:"newer"`
	ReachedStart   bool         `json:"reachedStart"`
	StartReason    *string      `json:"startReason"`
	Candidates     []recordView `json:"candidates"`
	ScannedTo      *string      `json:"scannedTo"`
	ArchiveHorizon *string      `json:"archiveHorizon"`
	Container      recordView   `json:"container"`
}

func cursorView(c *logstore.Cursor) *string {
	if c == nil {
		return nil
	}
	s := c.Encode()
	return &s
}

func newPageBody(p history.Page) pageBody {
	entries := make([]any, 0, len(p.Items))
	for _, it := range p.Items {
		if it.Divider != nil {
			d := it.Divider
			entries = append(entries, dividerView{Kind: "divider", OlderCursor: d.OlderCursor.Encode(), NewerCursor: d.NewerCursor.Encode(), Container: newRecordView(d.Older)})
		} else if it.Line != nil {
			entries = append(entries, newLineView(*it.Line, true))
		}
	}
	b := pageBody{Version: ResponseVersion, Entries: entries, Older: cursorView(p.Older), Newer: cursorView(p.Newer),
		ReachedStart: p.ReachedStart, Candidates: newRecordViews(p.Candidates), ScannedTo: timeView(p.ScannedTo),
		ArchiveHorizon: instant(p.Container.LastArchived), Container: newRecordView(p.Container)}
	if p.ReachedStart {
		reason := string(p.StartReason)
		b.StartReason = &reason
	}
	return b
}

type bucketView struct {
	Start  string `json:"start"`
	Stdout uint64 `json:"stdout"`
	Stderr uint64 `json:"stderr"`
}

type histogramBody struct {
	Version     int          `json:"version"`
	From        string       `json:"from"`
	To          string       `json:"to"`
	StepSeconds int64        `json:"stepSeconds"`
	Buckets     []bucketView `json:"buckets"`
	Total       uint64       `json:"total"`
	ScannedTo   *string      `json:"scannedTo"`
}

func newHistogramBody(h history.Histogram) histogramBody {
	buckets := make([]bucketView, 0, len(h.Buckets))
	for _, b := range h.Buckets {
		buckets = append(buckets, bucketView{Start: b.Start.UTC().Format(time.RFC3339Nano), Stdout: b.Stdout, Stderr: b.Stderr})
	}
	return histogramBody{Version: ResponseVersion, From: h.From.UTC().Format(time.RFC3339Nano), To: h.To.UTC().Format(time.RFC3339Nano),
		StepSeconds: int64(h.Step / time.Second), Buckets: buckets, Total: h.Total, ScannedTo: timeView(h.ScannedTo)}
}

type archivedBody struct {
	Version    int          `json:"version"`
	Containers []recordView `json:"containers"` // newest lastArchivedAt first, then id; [] never null
}

// ---- handlers

// page is one page across the chain under historyBudget.
func (h *historyHandlers) page(w http.ResponseWriter, r *http.Request) {
	hq, user, ok := h.begin(w, r, historyRoutePage)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), historyBudget)
	defer cancel()
	p, err := h.history.Page(ctx, user, history.PageRequest{Query: hq.query(r), Limit: hq.limit,
		Before: hq.before, After: hq.after, Around: hq.around, At: hq.at})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, newPageBody(p))
}

// histogram is the chain's counts under historyBudget.
func (h *historyHandlers) histogram(w http.ResponseWriter, r *http.Request) {
	hq, user, ok := h.begin(w, r, historyRouteCount)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), historyBudget)
	defer cancel()
	hg, err := h.history.Histogram(ctx, user, history.HistogramRequest{Query: hq.query(r), From: hq.from, To: hq.to, Buckets: hq.buckets})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, newHistogramBody(hg))
}

// archived lists the host's records the user may view; it takes no query parameter (D19).
func (h *historyHandlers) archived(w http.ResponseWriter, r *http.Request) {
	_, user, ok := h.begin(w, r, "")
	if !ok {
		return
	}
	recs, err := h.history.Archived(r.Context(), user, r.PathValue("hostId"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, archivedBody{Version: ResponseVersion, Containers: newRecordViews(recs)})
}
