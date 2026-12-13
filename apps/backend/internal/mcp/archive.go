package mcp

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The archive-backed reads (spec L1-M9-B27): one history.Page or history.Histogram per call, as the
// token's owner, on the store's own per-caller pool and never MCP's per-host agent slots (D12;
// invariant 9). Every reply is fitted into maxReplyBytes, and a cursor resumes exactly where the
// kept lines end (D5).

const (
	maxPageLimit = 1000 // history.PageRequest's Limit (D3)

	sourceArchive = "archive"
	sourceTail    = "tail"

	archiveArchived    = "archived"
	archiveNotArchived = "not_archived"
	archiveUnavailable = "unavailable"

	kindGap     = "gap"
	kindDivider = "divider"
)

// newest is the read that starts at the path container's newest row (§6.2).
func newest() *logstore.Cursor {
	return &logstore.Cursor{Key: logstore.Key{TimeUnixNano: math.MaxInt64, Stream: "stdout", Ord: logstore.OrdMax}}
}

// widestCursor is the longest cursor a reply can carry: the envelope's measure for a cursor field.
var widestCursor = logstore.Cursor{Key: logstore.Key{TimeUnixNano: math.MaxInt64, Stream: "stdout", Ord: logstore.OrdMax},
	ContainerID: strings.Repeat("f", 64)}.Encode()

// seamCursor is D-160's hand-off from the agent's tail to the archive: before (T, stdout, OrdMax) in
// the path container, so the archive's first page starts at the tail's oldest kept line (D2, R1).
func seamCursor(t int64) string {
	return logstore.Cursor{Key: logstore.Key{TimeUnixNano: t, Stream: "stdout", Ord: logstore.OrdMax}}.Encode()
}

func chainOn(c *bool) bool { return c == nil || *c }

func strPtr(s string) *string { return &s }

// timeView is a unix-ns instant as UTC RFC3339Nano, or null for 0 (never recorded).
func timeView(ns int64) *string {
	if ns == 0 {
		return nil
	}
	return strPtr(time.Unix(0, ns).UTC().Format(time.RFC3339Nano))
}

func timeOf(t *time.Time) *string {
	if t == nil {
		return nil
	}
	return strPtr(t.UTC().Format(time.RFC3339Nano))
}

func cursorOf(c *logstore.Cursor) *string {
	if c == nil {
		return nil
	}
	return strPtr(c.Encode())
}

// archivedView is one archived container: list_containers' removed entries, ambiguous-predecessor
// candidates and search_logs' blocks (§6.4). It has no finished time or exit code (D15).
type archivedView struct {
	ContainerID     string  `json:"containerId"`
	Name            string  `json:"name"`
	Image           string  `json:"image"`
	ComposeProject  string  `json:"composeProject,omitempty"`
	ComposeService  string  `json:"composeService,omitempty"`
	FirstArchivedAt *string `json:"firstArchivedAt"`
	LastArchivedAt  *string `json:"lastArchivedAt"`
	RemovedAt       *string `json:"removedAt"`
}

func newArchivedView(r history.Record) archivedView {
	c := r.Container
	return archivedView{ContainerID: r.ID, Name: c.GetName(), Image: c.GetImage(), ComposeProject: c.GetComposeProject(),
		ComposeService: c.GetComposeService(), FirstArchivedAt: timeView(r.FirstArchived), LastArchivedAt: timeView(r.LastArchived),
		RemovedAt: timeView(r.Removed)}
}

func archivedViews(rs []history.Record) []archivedView {
	var out []archivedView
	for _, r := range rs {
		out = append(out, newArchivedView(r))
	}
	return out
}

// retryStore runs read; on an error that is busy it waits delay and runs read once more. If ctx ends
// during the wait, it returns the first error, which is busy (D12, as B19 D10 for the agent; spec
// L2-M2-B06 D11 for the metric stores).
func retryStore[T any](ctx context.Context, delay time.Duration, busy error, read func() (T, error)) (T, error) {
	v, err := read()
	if !errors.Is(err, busy) {
		return v, err
	}
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return v, err
	case <-t.C:
	}
	return read()
}

// readPage is one history.Page as user, the token's owner (D12). Its error is history's.
func (s *server) readPage(ctx context.Context, user auth.User, req history.PageRequest) (history.Page, error) {
	return retryStore(ctx, s.retryDelay, logstore.ErrBusy, func() (history.Page, error) { return s.history.Page(ctx, user, req) })
}

// readHistogram is one history.Histogram as user (D12). Its error is history's.
func (s *server) readHistogram(ctx context.Context, user auth.User, req history.HistogramRequest) (history.Histogram, error) {
	return retryStore(ctx, s.retryDelay, logstore.ErrBusy, func() (history.Histogram, error) {
		return s.history.Histogram(ctx, user, req)
	})
}

// recordOf is m's archive record: an archive-only candidate's own, else the one the host's state
// holds; none is history.ErrNotArchived.
func (s *server) recordOf(ctx context.Context, user auth.User, m candidate) (*history.Record, error) {
	if m.archived != nil {
		return m.archived, nil
	}
	recs, err := s.history.Archived(ctx, user, m.host.ID)
	if err != nil {
		return nil, err
	}
	if i := slices.IndexFunc(recs, func(r history.Record) bool { return r.ID == m.id() }); i >= 0 {
		return &recs[i], nil
	}
	return nil, history.ErrNotArchived
}

// archiveStatus is D2's archive word for a container read from the tail, and its record when it
// is archived. Only history.ErrAuthz fails the call.
func (s *server) archiveStatus(ctx context.Context, user auth.User, m candidate) (string, *history.Record, error) {
	r, err := s.recordOf(ctx, user, m)
	switch {
	case err == nil:
		return archiveArchived, r, nil
	case errors.Is(err, history.ErrAuthz):
		return "", nil, errInternal
	case errors.Is(err, history.ErrNotArchived):
		return archiveNotArchived, nil, nil
	}
	return archiveUnavailable, nil, nil
}

// readMode is one read of the log tools' mode table (§6.2): the page position, which end the cap
// keeps, and the post-filter bound on the far side.
type readMode struct {
	before, after *logstore.Cursor
	until, since  *time.Time // history's Until and Since
	newestFirst   bool
	dropOlder     *time.Time // newest-first: rows stamped before it are out of range (since)
	dropNewer     *time.Time // oldest-first: rows stamped after it are out of range (until)
	plain         bool       // no position argument at all
}

func (md readMode) request(q history.Query, limit int) history.PageRequest {
	return history.PageRequest{Query: q, Limit: limit, Before: md.before, After: md.after, Until: md.until, Since: md.since}
}

func optTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// parseCursor decodes a cursor argument; "" is none, and anything else invalid is errInvalidCursor.
func parseCursor(s string) (*logstore.Cursor, error) {
	if s == "" {
		return nil, nil
	}
	c, err := logstore.DecodeCursor(s)
	if err != nil {
		return nil, errInvalidCursor
	}
	return &c, nil
}

// parseSince is parseUntil's rule with its own error (§6.3).
func parseSince(s string) (time.Time, error) {
	t, err := parseUntil(s)
	if err != nil {
		return time.Time{}, errInvalidSince
	}
	return t, nil
}

// parseMode reads a log tool's position arguments into one read of the mode table (§6.2), with no
// I/O, and reports whether only the archive can answer it (D1).
func parseMode(before, after, since string, until time.Time) (readMode, bool, error) {
	var md readMode
	var err error
	if md.before, err = parseCursor(before); err != nil {
		return readMode{}, false, err
	}
	if md.after, err = parseCursor(after); err != nil {
		return readMode{}, false, err
	}
	sinceT, err := parseSince(since)
	if err != nil {
		return readMode{}, false, err
	}
	switch {
	case md.before != nil && (md.after != nil || !until.IsZero()), md.after != nil && !sinceT.IsZero():
		return readMode{}, false, errModeConflict
	case !sinceT.IsZero() && !until.IsZero() && !sinceT.Before(until):
		return readMode{}, false, errInvalidRange
	}
	archiveOnly := md.before != nil || md.after != nil || !sinceT.IsZero()
	switch {
	case md.before != nil:
		md.newestFirst, md.dropOlder = true, optTime(sinceT)
	case md.after != nil:
		md.dropNewer = optTime(until)
	case !until.IsZero():
		md.until, md.newestFirst, md.dropOlder = &until, true, optTime(sinceT)
	case !sinceT.IsZero():
		md.since = &sinceT
	default:
		md.before, md.newestFirst, md.plain = newest(), true, true
	}
	return md, archiveOnly, nil
}

func streamEnum(s string) messagingv1.LogEntry_Stream {
	if s == "stderr" {
		return messagingv1.LogEntry_STREAM_STDERR
	}
	return messagingv1.LogEntry_STREAM_STDOUT
}

// renderItem is one archive item as a reply line (§6.4): a stored row rendered as the live view
// renders it, stripped and cut as the tail's lines are, or a divider marker line (D15, D21).
func renderItem(it history.Item, withCursor bool) lineView {
	if d := it.Divider; d != nil {
		return dividerLine(d.Older)
	}
	l := it.Line
	e := l.Entry
	ts, stream, msg := centrifugo.RenderLogLine(e.Key.TimeUnixNano, streamEnum(e.Key.Stream), []byte(e.Message))
	cut, cutHere := cutLine(stripANSI(msg))
	v := lineView{Stream: stream, Message: cut, Truncated: cutHere || e.Split}
	if e.Key.TimeUnixNano != 0 {
		v.Timestamp = ts
	}
	if e.Kind == kindGap {
		v.Kind = kindGap
	}
	if withCursor {
		v.Cursor = linePos(l)
	}
	return v
}

func dividerLine(r history.Record) lineView {
	at := func(ns int64) string {
		if v := timeView(ns); v != nil {
			return *v
		}
		return "unknown"
	}
	c := r.Container
	msg := "earlier container " + c.GetName() + " (" + r.ID[:12] + "), image " + c.GetImage() + ", archived " +
		at(r.FirstArchived) + " to " + at(r.LastArchived)
	if r.Removed != 0 {
		msg += ", removed " + at(r.Removed)
	}
	return lineView{Kind: kindDivider, ContainerID: r.ID, Message: msg + "; the lines before this marker are its"}
}

func linePos(l *history.Line) string {
	return logstore.Cursor{Key: l.Entry.Key, ContainerID: l.ContainerID}.Encode()
}

// olderPos is the cursor that continues older from a kept edge item: a line's own position, or a
// divider's cursor into the earlier container (D5).
func olderPos(it history.Item) string {
	if d := it.Divider; d != nil {
		return d.OlderCursor.Encode()
	}
	return linePos(it.Line)
}

// newerPos mirrors olderPos for a read that continues newer.
func newerPos(it history.Item) string {
	if d := it.Divider; d != nil {
		return d.NewerCursor.Encode()
	}
	return linePos(it.Line)
}

// reread is the cursor whose read toward older (older true) or newer includes it itself: for a
// reply that could keep nothing, the next call starts with the item that did not fit.
func reread(it history.Item, older bool) string {
	if d := it.Divider; d != nil {
		if older {
			return d.NewerCursor.Encode()
		}
		return d.OlderCursor.Encode()
	}
	k := it.Line.Entry.Key
	if older {
		k = keyAfter(k)
	} else {
		k = keyBefore(k)
	}
	return logstore.Cursor{Key: k, ContainerID: it.Line.ContainerID}.Encode()
}

// keyAfter and keyBefore are the least key above k and the greatest below it, in logstore's order:
// time, then "stderr" before "stdout", then ord (logstore key.go).
func keyAfter(k logstore.Key) logstore.Key {
	switch {
	case k.Ord < logstore.OrdMax:
		k.Ord++
	case k.Stream == "stderr":
		k.Stream, k.Ord = "stdout", 0
	case k.TimeUnixNano < math.MaxInt64:
		k.TimeUnixNano, k.Stream, k.Ord = k.TimeUnixNano+1, "stderr", 0
	}
	return k
}

func keyBefore(k logstore.Key) logstore.Key {
	switch {
	case k.Ord > 0:
		k.Ord--
	case k.Stream == "stdout":
		k.Stream, k.Ord = "stderr", logstore.OrdMax
	case k.TimeUnixNano > 0:
		k.TimeUnixNano, k.Stream, k.Ord = k.TimeUnixNano-1, "stdout", logstore.OrdMax
	}
	return k
}

func countLines(items []history.Item) int {
	n := 0
	for _, it := range items {
		if it.Line != nil {
			n++
		}
	}
	return n
}

func stampedBefore(t int64) func(history.Item) bool {
	return func(it history.Item) bool { return it.Line != nil && it.Line.Entry.Key.TimeUnixNano < t }
}

// archiveFields is the archive's part of the two log tools' replies (§6.4).
type archiveFields struct {
	Source         string         `json:"source"`                   // "archive" | "tail"
	Archive        string         `json:"archive"`                  // "archived" | "not_archived" | "unavailable"
	Removed        bool           `json:"removed,omitempty"`        // the path container no longer exists
	OlderCursor    *string        `json:"olderCursor"`              // null: nothing older within the request, or no archive
	NewerCursor    *string        `json:"newerCursor"`              // null: nothing newer within the request; a tail read's is always null
	ArchiveHorizon *string        `json:"archiveHorizon,omitempty"` // the path record's last archived line
	StartReason    string         `json:"startReason,omitempty"`    // the chain's start was reached
	Candidates     []archivedView `json:"candidates,omitempty"`     // ambiguous-predecessor only
	ScannedTo      *string        `json:"scannedTo,omitempty"`      // the store's scan budget stopped here; olderCursor continues
}

// pageReply is a log tool's reply as fitPage fills it.
type pageReply interface {
	fields() *archiveFields
	setLines(lines []lineView, omitted, scanned int)
}

// fitPage renders a page into out (§6.2, §6.6): the post-filter, the envelope at its widest, the
// run next to the read's anchor, and the cursors at the kept edges (D5).
func fitPage(out pageReply, p history.Page, md readMode, want int, withCursor bool) error {
	items, older, newer, reachedStart := postFilter(p, md)
	f := out.fields()
	f.Source, f.Archive, f.Removed = sourceArchive, archiveArchived, p.Container.Removed != 0
	f.ArchiveHorizon, f.ScannedTo = timeView(p.Container.LastArchived), timeOf(p.ScannedTo)
	if reachedStart {
		f.StartReason, f.Candidates = string(p.StartReason), archivedViews(p.Candidates)
	}
	f.OlderCursor, f.NewerCursor = &widestCursor, &widestCursor
	n, scanned := countLines(items), countLines(p.Items)
	out.setLines([]lineView{}, n, scanned)
	envelope, err := envelopeSize(out)
	if err != nil {
		return err
	}
	ft := runFit(envelope, want, md.newestFirst)
	kept := 0
	for k := range items {
		i := k
		if md.newestFirst {
			i = len(items) - 1 - k
		}
		if ft.offer(items[i].Line != nil, func() lineView { return renderItem(items[i], withCursor) }) {
			kept++
		}
	}
	lines, omitted := ft.result()
	f.OlderCursor, f.NewerCursor = cursorOf(older), cursorOf(newer)
	switch cut := kept < len(items); {
	case cut && md.newestFirst && kept > 0:
		f.OlderCursor = strPtr(olderPos(items[len(items)-kept]))
	case cut && md.newestFirst:
		f.OlderCursor = strPtr(reread(items[len(items)-1], true))
	case cut && kept > 0:
		f.NewerCursor = strPtr(newerPos(items[kept-1]))
	case cut:
		f.NewerCursor = strPtr(reread(items[0], false))
	}
	if kept < len(items) && md.newestFirst { // the start is not among the kept lines
		f.StartReason, f.Candidates = "", nil
	}
	out.setLines(lines, omitted, scanned)
	return nil
}

// postFilter applies §6.2's range bound on the side the read moves toward: it drops the dropped
// line nearest the kept side and everything beyond it, and then nothing more lies that way within
// the request, so that side's cursor is null. A divider left at the edge stays.
func postFilter(p history.Page, md readMode) (items []history.Item, older, newer *logstore.Cursor, reachedStart bool) {
	items, older, newer, reachedStart = p.Items, p.Older, p.Newer, p.ReachedStart
	if md.dropOlder != nil {
		if j := slicesLastIndex(items, stampedBefore(md.dropOlder.UnixNano())); j >= 0 {
			items, older, reachedStart = items[j+1:], nil, false
		}
	}
	if md.dropNewer != nil {
		t := md.dropNewer.UnixNano()
		if j := slices.IndexFunc(items, func(it history.Item) bool { return it.Line != nil && it.Line.Entry.Key.TimeUnixNano > t }); j >= 0 {
			items, newer = items[:j], nil
		}
	}
	return items, older, newer, reachedStart
}

// slicesLastIndex is the last index of s where f holds, or -1.
func slicesLastIndex[T any](s []T, f func(T) bool) int {
	for i := len(s) - 1; i >= 0; i-- {
		if f(s[i]) {
			return i
		}
	}
	return -1
}
