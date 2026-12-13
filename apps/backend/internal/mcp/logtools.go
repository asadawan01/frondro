package mcp

import (
	"context"
	"math"
	"regexp"
	"time"
	"unicode/utf8"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The log tools' inputs; the field order fixes the schema's required list (§6.3). The fields after
// Level and Until are spec L1-M9-B27's (§6.3).
type (
	logsIn struct {
		Container      string `json:"container" jsonschema:"a container name, full id, or id prefix of at least 12 hex characters"`
		Host           string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to search every host you may view"`
		Lines          int    `json:"lines,omitempty" jsonschema:"how many lines to return, 1 to 5000; default 100"`
		Until          string `json:"until,omitempty" jsonschema:"an RFC 3339 time; only lines stamped at or before it"`
		Stream         string `json:"stream,omitempty" jsonschema:"stdout or stderr; omit for both"`
		Level          string `json:"level,omitempty" jsonschema:"the minimum level: trace, debug, info, warn or error; lines with no level are left out"`
		Before         string `json:"before,omitempty" jsonschema:"a cursor this server returned: the archived lines just older than it"`
		After          string `json:"after,omitempty" jsonschema:"a cursor this server returned: the archived lines just newer than it"`
		Since          string `json:"since,omitempty" jsonschema:"an RFC 3339 time; only archived lines stamped at or after it"`
		Chain          *bool  `json:"chain,omitempty" jsonschema:"also read the earlier containers of the same service or name; default true"`
		IncludeRemoved bool   `json:"include_removed,omitempty" jsonschema:"also resolve removed containers and those only the archive knows; default false"`
	}
	searchIn struct {
		Container      string `json:"container" jsonschema:"a container name, full id, or id prefix of at least 12 hex characters"`
		Query          string `json:"query" jsonschema:"the text to find, 1 to 256 characters; a plain substring, not a regex"`
		Host           string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to search every host you may view"`
		CaseSensitive  bool   `json:"case_sensitive,omitempty" jsonschema:"match case exactly; default false"`
		Limit          int    `json:"limit,omitempty" jsonschema:"the most matches to return, 1 to 500; default 50"`
		Stream         string `json:"stream,omitempty" jsonschema:"stdout or stderr; omit for both"`
		Level          string `json:"level,omitempty" jsonschema:"the minimum level: trace, debug, info, warn or error; lines with no level are left out"`
		Until          string `json:"until,omitempty" jsonschema:"an RFC 3339 time; only lines stamped at or before it"`
		Before         string `json:"before,omitempty" jsonschema:"a cursor this server returned: the archived matches just older than it"`
		Since          string `json:"since,omitempty" jsonschema:"an RFC 3339 time; only archived lines stamped at or after it"`
		Chain          *bool  `json:"chain,omitempty" jsonschema:"also search the earlier containers of the same service or name; default true"`
		IncludeRemoved bool   `json:"include_removed,omitempty" jsonschema:"also resolve removed containers and those only the archive knows; default false"`
	}
)

// The log tools' results (§6.6; B27 §6.4). searchOut is logsOut with Lines named matches.
type (
	logsOut struct {
		HostID        string           `json:"hostId"`
		ContainerID   string           `json:"containerId"` // full 64-hex
		ContainerName string           `json:"containerName"`
		Lines         []lineView       `json:"lines"`      // oldest first; [] never null
		Omitted       int              `json:"omitted"`    // lines read but left out, all on the far side of the kept run (D3; B27 D5)
		Scanned       int              `json:"scanned"`    // lines the agent or the archive returned
		Truncated     bool             `json:"truncated"`  // the agent dropped older lines: not read, not counted (D3)
		Unsearched    []unsearchedHost `json:"unsearched"` // B18 D16; [] when every searched host answered
		archiveFields
	}
	searchOut struct {
		HostID        string           `json:"hostId"`
		ContainerID   string           `json:"containerId"`
		ContainerName string           `json:"containerName"`
		Matches       []lineView       `json:"matches"`
		Omitted       int              `json:"omitted"`
		Scanned       int              `json:"scanned"`
		Truncated     bool             `json:"truncated"`
		Unsearched    []unsearchedHost `json:"unsearched"`
		archiveFields
		TotalMatches   *uint64 `json:"totalMatches,omitempty"`   // matches in range across the chain; a search's first call only (B27 D11)
		TotalScannedTo *string `json:"totalScannedTo,omitempty"` // matches older than this were not counted
	}
)

func (o *logsOut) fields() *archiveFields { return &o.archiveFields }

func (o *logsOut) setLines(l []lineView, omitted, scanned int) {
	o.Lines, o.Omitted, o.Scanned = l, omitted, scanned
}

func (o *searchOut) fields() *archiveFields { return &o.archiveFields }

func (o *searchOut) setLines(l []lineView, omitted, scanned int) {
	o.Matches, o.Omitted, o.Scanned = l, omitted, scanned
}

// tailFilter is what a log tool keeps of a tail (§6.5).
type tailFilter struct {
	stream string         // "" for both
	min    loglevel.Level // loglevel.None for no minimum
	search *regexp.Regexp // nil for no search
}

// searchRegexp is the store's own expression for query (D-149; B27 D9): the quoted literal, folded
// with (?i) unless caseSensitive, so the tail and the archive fold case alike.
func searchRegexp(query string, caseSensitive bool) (*regexp.Regexp, error) {
	expr := regexp.QuoteMeta(query)
	if !caseSensitive {
		expr = "(?i)" + expr
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, errInvalidQuery
	}
	return re, nil
}

// matches is §6.5 step 5 on the stripped text (D12).
func (f tailFilter) matches(text string) bool { return f.search == nil || f.search.MatchString(text) }

// filtered reports whether anything beyond the count narrows the lines (D15).
func (f tailFilter) filtered() bool {
	return f.stream != "" || f.min != loglevel.None || f.search != nil
}

func parseLines(n int) (int, error) {
	switch {
	case n == 0:
		return defaultLines, nil
	case n < 0 || n > maxTailLines:
		return 0, errInvalidLines
	}
	return n, nil
}

func parseLimit(n int) (int, error) {
	switch {
	case n == 0:
		return defaultLimit, nil
	case n < 0 || n > maxLimit:
		return 0, errInvalidLimit
	}
	return n, nil
}

func parseQuery(q string) error {
	if n := utf8.RuneCountInString(q); n < 1 || n > maxQueryRunes {
		return errInvalidQuery
	}
	return nil
}

// parseUntil restates api's parseTailQuery rule: RFC3339Nano, inside natsclient.UntilInRange,
// passed through unclamped; "" is none (D18).
func parseUntil(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	u, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || !natsclient.UntilInRange(u) {
		return time.Time{}, errInvalidUntil
	}
	return u, nil
}

func parseStream(s string) error {
	if s != "" && s != "stdout" && s != "stderr" {
		return errInvalidStream
	}
	return nil
}

// parseLevel is the strict inverse of loglevel.Level.String(); no alias is accepted (D11, B24 D13).
func parseLevel(s string) (loglevel.Level, error) {
	if l, ok := loglevel.Parse(s); ok {
		return l, nil
	}
	return loglevel.None, errInvalidLevel
}

// readTail is §6.5's normative pipeline: the entries newest to oldest, rendered, filtered by
// stream, then level on the rendered message, then stripped, matched, cut and fitted. It returns
// the kept lines oldest first, the matches left out, and the seam's time (B27 D2): the oldest kept
// line's stamp, else the oldest entry's, else MaxInt64 for an empty tail.
func readTail(resp *messagingv1.TailLogsResponse, f tailFilter, want, envelope int) ([]lineView, int, int64) {
	fit := runFit(envelope, want, true)
	entries := resp.GetEntries()
	seam := int64(math.MaxInt64)
	if len(entries) > 0 {
		seam = entries[0].GetTimestampUnixNano()
	}
	for i := len(entries) - 1; i >= 0; i-- {
		e := entries[i]
		ts, stream, msg := centrifugo.RenderLogLine(e.GetTimestampUnixNano(), e.GetStream(), e.GetData())
		if f.stream != "" && stream != f.stream {
			continue
		}
		if f.min != loglevel.None && loglevel.Of(msg) < f.min {
			continue
		}
		text := stripANSI(msg)
		if !f.matches(text) {
			continue
		}
		if fit.offer(true, func() lineView {
			cut, cutHere := cutLine(text)
			l := lineView{Stream: stream, Message: cut, Truncated: cutHere || e.GetDataTruncated()}
			if e.GetTimestampUnixNano() != 0 {
				l.Timestamp = ts
			}
			return l
		}) {
			seam = e.GetTimestampUnixNano()
		}
	}
	lines, omitted := fit.result()
	return lines, omitted, seam
}

// readAgentTail takes one of the host's tail slots and reads n lines up to until (§6.4).
func (s *server) readAgentTail(ctx context.Context, m candidate, n uint32, until time.Time) (*messagingv1.TailLogsResponse, error) {
	id := m.id()
	return readAgent(ctx, s, m.host.ID, kindTail, func() (*messagingv1.TailLogsResponse, error) {
		return s.requests.TailLogs(ctx, m.host.ID, id, n, until)
	})
}

// tailLogs is get_container_logs as B19 reads it: exactly lines when nothing narrows them, else the
// newest 5000 (D15). out's archive fields are the caller's. It returns the seam's time.
func (s *server) tailLogs(ctx context.Context, m candidate, out *logsOut, f tailFilter, lines int, until time.Time) (int64, error) {
	fetch := uint32(lines) //nolint:gosec // G115: parseLines bounds lines to 1..maxTailLines
	if f.filtered() || !until.IsZero() {
		fetch = maxTailLines
	}
	resp, err := s.readAgentTail(ctx, m, fetch, until)
	if err != nil {
		return 0, err
	}
	n := len(resp.GetEntries())
	out.Lines, out.Omitted, out.Scanned, out.Truncated = []lineView{}, n, n, resp.GetTruncated()
	envelope, err := envelopeSize(out)
	if err != nil {
		return 0, errInternal
	}
	var seam int64
	out.Lines, out.Omitted, seam = readTail(resp, f, lines, envelope)
	return seam, nil
}

// tailSearch is search_container_logs as B19 reads it: the newest 5000 lines, the newest limit
// matches kept (D7).
func (s *server) tailSearch(ctx context.Context, m candidate, out *searchOut, f tailFilter, limit int, until time.Time) error {
	resp, err := s.readAgentTail(ctx, m, maxTailLines, until)
	if err != nil {
		return err
	}
	n := len(resp.GetEntries())
	out.Matches, out.Omitted, out.Scanned, out.Truncated = []lineView{}, n, n, resp.GetTruncated()
	envelope, err := envelopeSize(out)
	if err != nil {
		return errInternal
	}
	out.Matches, out.Omitted, _ = readTail(resp, f, limit, envelope)
	return nil
}

// getContainerLogs reads by the mode table (B27 §6.2). The default call reads the agent's tail
// and hands back the seam into the archive (D2); a call with a position reads the archive, and
// only one the pre-🔶22 tool could answer falls back to the tail, saying why (D1).
func (s *server) getContainerLogs(ctx context.Context, user auth.User, rec *callRecord, in logsIn) (any, bool, error) {
	if len(in.Container) < 1 || len(in.Container) > maxContainerArg {
		return nil, false, errInvalidName
	}
	lines, err := parseLines(in.Lines)
	if err != nil {
		return nil, false, err
	}
	until, err := parseUntil(in.Until)
	if err != nil {
		return nil, false, err
	}
	if err := parseStream(in.Stream); err != nil {
		return nil, false, err
	}
	minLevel, err := parseLevel(in.Level)
	if err != nil {
		return nil, false, err
	}
	md, archiveOnly, err := parseMode(in.Before, in.After, in.Since, until)
	if err != nil {
		return nil, false, err
	}
	if archiveOnly && s.history == nil {
		return nil, false, errArchiveDisabled
	}
	m, unsearched, err := s.resolveContainer(ctx, user, rec, in.Container, in.Host, in.IncludeRemoved)
	if err != nil {
		return nil, false, err
	}
	out := &logsOut{HostID: m.host.ID, ContainerID: m.id(), ContainerName: m.name(), Lines: []lineView{}, Unsearched: unsearched,
		archiveFields: archiveFields{Source: sourceTail, Archive: archiveNotArchived}}
	partial := len(unsearched) > 0
	f := tailFilter{stream: in.Stream, min: minLevel}

	if m.c != nil && (s.history == nil || md.plain) { // the tail, with D2's seam when archived
		var r *history.Record
		if s.history != nil {
			if out.Archive, r, err = s.archiveStatus(ctx, user, m); err != nil {
				return nil, false, err
			}
		}
		if r != nil {
			out.ArchiveHorizon, out.OlderCursor = timeView(r.LastArchived), &widestCursor
		}
		seam, err := s.tailLogs(ctx, m, out, f, lines, until)
		if err != nil {
			return nil, false, err
		}
		if out.OlderCursor = nil; r != nil {
			out.OlderCursor = strPtr(seamCursor(seam))
		}
		return out, partial, nil
	}

	q := history.Query{HostID: m.host.ID, ContainerID: m.id(), Filter: logstore.Filter{Stream: in.Stream, MinLevel: minLevel},
		Chain: chainOn(in.Chain)}
	p, err := s.readPage(ctx, user, md.request(q, min(lines, maxPageLimit)))
	if err != nil {
		if status, ok := fallbackStatus(err); ok && m.c != nil && !archiveOnly {
			out.Archive = status
			if _, err := s.tailLogs(ctx, m, out, f, lines, until); err != nil {
				return nil, false, err
			}
			return out, partial, nil
		}
		return nil, false, archiveFailure(err)
	}
	if err := fitPage(out, p, md, lines, false); err != nil {
		return nil, false, errInternal
	}
	return out, partial, nil
}

// searchContainerLogs searches the archive by the mode table (B27 §6.2), newest matches first,
// with a total on a search's first call (D11). A live container whose archive cannot answer is
// searched in its newest 5000 tail lines, as before 🔶22 (D1).
func (s *server) searchContainerLogs(ctx context.Context, user auth.User, rec *callRecord, in searchIn) (any, bool, error) {
	if len(in.Container) < 1 || len(in.Container) > maxContainerArg {
		return nil, false, errInvalidName
	}
	if err := parseQuery(in.Query); err != nil {
		return nil, false, err
	}
	limit, err := parseLimit(in.Limit)
	if err != nil {
		return nil, false, err
	}
	if err := parseStream(in.Stream); err != nil {
		return nil, false, err
	}
	minLevel, err := parseLevel(in.Level)
	if err != nil {
		return nil, false, err
	}
	until, err := parseUntil(in.Until)
	if err != nil {
		return nil, false, err
	}
	md, archiveOnly, err := parseMode(in.Before, "", in.Since, until)
	if err != nil {
		return nil, false, err
	}
	re, err := searchRegexp(in.Query, in.CaseSensitive)
	if err != nil {
		return nil, false, err
	}
	if archiveOnly && s.history == nil {
		return nil, false, errArchiveDisabled
	}
	m, unsearched, err := s.resolveContainer(ctx, user, rec, in.Container, in.Host, in.IncludeRemoved)
	if err != nil {
		return nil, false, err
	}
	out := &searchOut{HostID: m.host.ID, ContainerID: m.id(), ContainerName: m.name(), Matches: []lineView{}, Unsearched: unsearched,
		archiveFields: archiveFields{Source: sourceTail, Archive: archiveNotArchived}}
	partial := len(unsearched) > 0
	f := tailFilter{stream: in.Stream, min: minLevel, search: re}
	if m.c != nil && s.history == nil {
		if err := s.tailSearch(ctx, m, out, f, limit, until); err != nil {
			return nil, false, err
		}
		return out, partial, nil
	}

	q := history.Query{HostID: m.host.ID, ContainerID: m.id(), Chain: chainOn(in.Chain),
		Filter: logstore.Filter{Q: in.Query, CaseSensitive: in.CaseSensitive, Stream: in.Stream, MinLevel: minLevel}}
	p, err := s.readPage(ctx, user, md.request(q, limit))
	if err != nil {
		if status, ok := fallbackStatus(err); ok && m.c != nil && !archiveOnly {
			out.Archive = status
			if err := s.tailSearch(ctx, m, out, f, limit, until); err != nil {
				return nil, false, err
			}
			return out, partial, nil
		}
		return nil, false, archiveFailure(err)
	}
	if in.Before == "" { // a search's first call counts its matches, best effort (D11)
		req := history.HistogramRequest{Query: q, From: md.since, Buckets: 1}
		if req.From == nil {
			req.From = md.dropOlder
		}
		if !until.IsZero() && until.UnixNano() < math.MaxInt64 {
			to := until.Add(time.Nanosecond)
			req.To = &to
		}
		if h, err := s.readHistogram(ctx, user, req); err == nil {
			out.TotalMatches, out.TotalScannedTo = &h.Total, timeOf(h.ScannedTo)
		}
	}
	if err := fitPage(out, p, md, limit, true); err != nil {
		return nil, false, errInternal
	}
	return out, partial, nil
}
