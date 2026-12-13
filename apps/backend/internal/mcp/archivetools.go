package mcp

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

// The three archive-only tools (spec L1-M9-B27 §6.3–§6.5, D23): with the archive off or down they
// fail and never fall back, as no tool before 🔶22 answered them.

const (
	defaultContextLines = 10
	maxContextLines     = 200
	defaultBuckets      = 100 // REST's default (api/history.go)
	maxBuckets          = 200
	maxSelectorBytes    = 255
	maxSearchContainers = 25              // search_logs' walk (D6)
	searchLogsReserve   = 5 * time.Second // the call budget a further container's read needs left (§6.5)
)

type (
	contextIn struct {
		Container      string `json:"container" jsonschema:"a container name, full id, or id prefix of at least 12 hex characters"`
		Cursor         string `json:"cursor" jsonschema:"a cursor these tools returned: a match's, a page's, or the hand-off cursor"`
		Host           string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to search every host you may view"`
		LinesBefore    int    `json:"lines_before,omitempty" jsonschema:"how many lines older than the cursor's, 1 to 200; default 10"`
		LinesAfter     int    `json:"lines_after,omitempty" jsonschema:"how many lines newer than the cursor's, 1 to 200; default 10"`
		Chain          *bool  `json:"chain,omitempty" jsonschema:"the cursor may lie in an earlier container of the same service or name; default true"`
		IncludeRemoved bool   `json:"include_removed,omitempty" jsonschema:"also resolve removed containers and those only the archive knows; default false"`
	}
	histogramIn struct {
		Container      string `json:"container" jsonschema:"a container name, full id, or id prefix of at least 12 hex characters"`
		Host           string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to search every host you may view"`
		Since          string `json:"since,omitempty" jsonschema:"an RFC 3339 time; count lines stamped at or after it; default the first archived line"`
		Until          string `json:"until,omitempty" jsonschema:"an RFC 3339 time; count lines stamped at or before it; default now"`
		Buckets        int    `json:"buckets,omitempty" jsonschema:"how many equal time buckets, 1 to 200; default 100"`
		Query          string `json:"query,omitempty" jsonschema:"count only lines containing this text, 1 to 256 characters; a plain substring, not a regex"`
		CaseSensitive  bool   `json:"case_sensitive,omitempty" jsonschema:"match query's case exactly; default false"`
		Stream         string `json:"stream,omitempty" jsonschema:"stdout or stderr; omit for both"`
		Level          string `json:"level,omitempty" jsonschema:"the minimum level: trace, debug, info, warn or error; lines with no level are left out"`
		Chain          *bool  `json:"chain,omitempty" jsonschema:"also count the earlier containers of the same service or name; default true"`
		IncludeRemoved bool   `json:"include_removed,omitempty" jsonschema:"also resolve removed containers and those only the archive knows; default false"`
	}
	searchLogsIn struct {
		Query          string `json:"query" jsonschema:"the text to find, 1 to 256 characters; a plain substring, not a regex"`
		Host           string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to search every host you may view"`
		Name           string `json:"name,omitempty" jsonschema:"only containers with exactly this name"`
		ComposeService string `json:"compose_service,omitempty" jsonschema:"only containers of exactly this compose service"`
		CaseSensitive  bool   `json:"case_sensitive,omitempty" jsonschema:"match case exactly; default false"`
		Limit          int    `json:"limit,omitempty" jsonschema:"the most matches to return in all, 1 to 500; default 50"`
		Stream         string `json:"stream,omitempty" jsonschema:"stdout or stderr; omit for both"`
		Level          string `json:"level,omitempty" jsonschema:"the minimum level: trace, debug, info, warn or error; lines with no level are left out"`
		Since          string `json:"since,omitempty" jsonschema:"an RFC 3339 time; only lines stamped at or after it"`
		Until          string `json:"until,omitempty" jsonschema:"an RFC 3339 time; only lines stamped at or before it"`
		IncludeRemoved bool   `json:"include_removed,omitempty" jsonschema:"also search removed containers; default false"`
	}
)

type (
	contextOut struct {
		HostID        string           `json:"hostId"`
		ContainerID   string           `json:"containerId"`
		ContainerName string           `json:"containerName"`
		Lines         []lineView       `json:"lines"`  // oldest first; dividers and gaps as marker lines
		Anchor        int              `json:"anchor"` // the cursor's own line in lines; -1 if absent
		Omitted       int              `json:"omitted"`
		OlderCursor   *string          `json:"olderCursor"`
		NewerCursor   *string          `json:"newerCursor"`
		StartReason   string           `json:"startReason,omitempty"`
		Unsearched    []unsearchedHost `json:"unsearched"`
	}
	bucketView struct {
		Start  string `json:"start"`
		Stdout uint64 `json:"stdout"`
		Stderr uint64 `json:"stderr"`
	}
	histogramOut struct {
		HostID         string           `json:"hostId"`
		ContainerID    string           `json:"containerId"`
		ContainerName  string           `json:"containerName"`
		From           string           `json:"from"`
		To             string           `json:"to"`
		StepSeconds    float64          `json:"stepSeconds"`
		Buckets        []bucketView     `json:"buckets"` // [] never null
		Total          uint64           `json:"total"`
		ScannedTo      *string          `json:"scannedTo,omitempty"`
		ArchiveHorizon *string          `json:"archiveHorizon,omitempty"`
		Unsearched     []unsearchedHost `json:"unsearched"`
	}
	containerMatches struct {
		HostID string `json:"hostId"`
		archivedView
		Matches     []lineView `json:"matches"` // oldest first, each with its cursor
		Omitted     int        `json:"omitted"`
		OlderCursor *string    `json:"olderCursor"` // continue with search_container_logs on this container
	}
	searchLogsOut struct {
		Containers            []containerMatches `json:"containers"` // those with a match, in walk order
		ContainersSearched    int                `json:"containersSearched"`
		ContainersNotSearched int                `json:"containersNotSearched"` // past 25, the limit, the budget reserve, or a failure
		Unsearched            []unsearchedHost   `json:"unsearched"`            // hosts whose state read failed or that have no archive
	}
)

func parseContextLines(n int) (int, error) {
	switch {
	case n == 0:
		return defaultContextLines, nil
	case n < 0 || n > maxContextLines:
		return 0, errInvalidContext
	}
	return n, nil
}

// parseRange is since and until with since before until (§6.3).
func parseRange(since, until string) (time.Time, time.Time, error) {
	u, err := parseUntil(until)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	sn, err := parseSince(since)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if !sn.IsZero() && !u.IsZero() && !sn.Before(u) {
		return time.Time{}, time.Time{}, errInvalidRange
	}
	return sn, u, nil
}

// untilExclusive is until as a histogram's exclusive To: lines stamped at or before until.
func untilExclusive(until time.Time) *time.Time {
	if until.IsZero() {
		return nil
	}
	if until.UnixNano() < math.MaxInt64 {
		until = until.Add(time.Nanosecond)
	}
	return &until
}

// getLogContext reads one around page from the cursor in the resolved container's chain (D13),
// trims it to lines_before older and the anchor plus lines_after newer, and fits it outward from
// the anchor. around never hops, so a member's edge shows its divider and a boundary cursor.
func (s *server) getLogContext(ctx context.Context, user auth.User, rec *callRecord, in contextIn) (any, bool, error) {
	if len(in.Container) < 1 || len(in.Container) > maxContainerArg {
		return nil, false, errInvalidName
	}
	cur, err := parseCursor(in.Cursor)
	if err != nil || cur == nil {
		return nil, false, errInvalidCursor
	}
	before, err := parseContextLines(in.LinesBefore)
	if err != nil {
		return nil, false, err
	}
	after, err := parseContextLines(in.LinesAfter)
	if err != nil {
		return nil, false, err
	}
	if s.history == nil {
		return nil, false, errArchiveDisabled
	}
	m, unsearched, err := s.resolveContainer(ctx, user, rec, in.Container, in.Host, in.IncludeRemoved)
	if err != nil {
		return nil, false, err
	}
	q := history.Query{HostID: m.host.ID, ContainerID: m.id(), Chain: chainOn(in.Chain)}
	p, err := s.readPage(ctx, user, history.PageRequest{Query: q, Limit: 2 * max(before, after+1), Around: cur})
	if err != nil {
		return nil, false, archiveFailure(err)
	}
	items := p.Items
	pivot := slices.IndexFunc(items, func(it history.Item) bool {
		return it.Line != nil && historyKeyCompare(it.Line.Entry.Key, cur.Key) >= 0
	})
	if pivot < 0 { // nothing at or after the cursor: the newer side is empty, a trailing divider aside
		pivot = slicesLastIndex(items, func(it history.Item) bool { return it.Line != nil }) + 1
	}
	lo, hi := pivot, pivot
	for n := 0; lo > 0 && n < before; lo-- {
		if items[lo-1].Line != nil {
			n++
		}
	}
	for n := 0; hi < len(items) && n < after+1; hi++ {
		if items[hi].Line != nil {
			n++
		}
	}
	out := contextOut{HostID: m.host.ID, ContainerID: m.id(), ContainerName: m.name(), Lines: []lineView{}, Anchor: -1,
		Omitted: countLines(items), OlderCursor: &widestCursor, NewerCursor: &widestCursor, Unsearched: unsearched}
	if p.ReachedStart {
		out.StartReason = string(p.StartReason)
	}
	envelope, err := envelopeSize(out)
	if err != nil {
		return nil, false, errInternal
	}
	views := make([]lineView, hi-lo)
	for i := range views {
		views[i] = renderItem(items[lo+i], false)
	}
	klo, khi := aroundFit(envelope, views, pivot-lo)
	first, end := lo+klo, lo+khi // the kept items are items[first:end]
	out.Lines = views[klo:khi]
	out.Omitted -= countLines(items[first:end])
	out.OlderCursor, out.NewerCursor = cursorOf(p.Older), cursorOf(p.Newer)
	switch {
	case first == end && len(items) > 0: // nothing fitted: both cursors re-read the anchor's item
		it := items[min(pivot, len(items)-1)]
		out.OlderCursor, out.NewerCursor = strPtr(reread(it, true)), strPtr(reread(it, false))
	default:
		if first > 0 {
			out.OlderCursor, out.StartReason = strPtr(olderPos(items[first])), ""
		}
		if end < len(items) {
			out.NewerCursor = strPtr(newerPos(items[end-1]))
		}
	}
	if pivot >= first && pivot < end && items[pivot].Line != nil && items[pivot].Line.Entry.Key == cur.Key {
		out.Anchor = pivot - first
	}
	return out, len(unsearched) > 0, nil
}

// historyKeyCompare is logstore's key order: time, then "stderr" before "stdout", then ord.
func historyKeyCompare(a, b logstore.Key) int {
	return cmp.Or(cmp.Compare(a.TimeUnixNano, b.TimeUnixNano), cmp.Compare(a.Stream, b.Stream), cmp.Compare(a.Ord, b.Ord))
}

// getLogHistogram counts the resolved container's chain into buckets over [since, until] (§6.3).
func (s *server) getLogHistogram(ctx context.Context, user auth.User, rec *callRecord, in histogramIn) (any, bool, error) {
	if len(in.Container) < 1 || len(in.Container) > maxContainerArg {
		return nil, false, errInvalidName
	}
	since, until, err := parseRange(in.Since, in.Until)
	if err != nil {
		return nil, false, err
	}
	buckets := in.Buckets
	switch {
	case buckets == 0:
		buckets = defaultBuckets
	case buckets < 1 || buckets > maxBuckets:
		return nil, false, errInvalidBuckets
	}
	if in.Query != "" {
		if err := parseQuery(in.Query); err != nil {
			return nil, false, err
		}
	}
	if err := parseStream(in.Stream); err != nil {
		return nil, false, err
	}
	minLevel, err := parseLevel(in.Level)
	if err != nil {
		return nil, false, err
	}
	if s.history == nil {
		return nil, false, errArchiveDisabled
	}
	m, unsearched, err := s.resolveContainer(ctx, user, rec, in.Container, in.Host, in.IncludeRemoved)
	if err != nil {
		return nil, false, err
	}
	r, err := s.recordOf(ctx, user, m)
	if err != nil {
		return nil, false, archiveFailure(err)
	}
	q := history.Query{HostID: m.host.ID, ContainerID: m.id(), Chain: chainOn(in.Chain),
		Filter: logstore.Filter{Q: in.Query, CaseSensitive: in.CaseSensitive, Stream: in.Stream, MinLevel: minLevel}}
	h, err := s.readHistogram(ctx, user, history.HistogramRequest{Query: q, From: optTime(since), To: untilExclusive(until), Buckets: buckets})
	if err != nil {
		return nil, false, archiveFailure(err)
	}
	out := histogramOut{HostID: m.host.ID, ContainerID: m.id(), ContainerName: m.name(),
		From: h.From.UTC().Format(time.RFC3339Nano), To: h.To.UTC().Format(time.RFC3339Nano), StepSeconds: h.Step.Seconds(),
		Buckets: make([]bucketView, 0, len(h.Buckets)), Total: h.Total, ScannedTo: timeOf(h.ScannedTo),
		ArchiveHorizon: timeView(r.LastArchived), Unsearched: unsearched}
	for _, b := range h.Buckets {
		out.Buckets = append(out.Buckets, bucketView{Start: b.Start.UTC().Format(time.RFC3339Nano), Stdout: b.Stdout, Stderr: b.Stderr})
	}
	return out, len(unsearched) > 0, nil
}

// searchLogs searches the archived containers of the host set, newest last archived line first and
// at most 25, each on its own (chain false) and one after another, each with ⌈limit / n⌉ of the
// matches (D6, §6.5). Matches are grouped per container; nothing is merged across containers.
func (s *server) searchLogs(ctx context.Context, user auth.User, rec *callRecord, in searchLogsIn) (any, bool, error) {
	if err := parseQuery(in.Query); err != nil {
		return nil, false, err
	}
	if len(in.Name) > maxSelectorBytes || len(in.ComposeService) > maxSelectorBytes {
		return nil, false, errInvalidSelector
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
	since, until, err := parseRange(in.Since, in.Until)
	if err != nil {
		return nil, false, err
	}
	if s.history == nil {
		return nil, false, errArchiveDisabled
	}
	hs, err := s.resolveHostSet(ctx, user, rec, in.Host)
	if err != nil {
		return nil, false, err
	}
	keep := func(hostID string, _ map[string]bool, r history.Record) (bool, error) {
		switch {
		case r.Removed != 0 && !in.IncludeRemoved,
			in.Name != "" && !namedBy(in.Name, r.Container.GetName()),
			in.ComposeService != "" && r.Container.GetComposeService() != in.ComposeService:
			return false, nil
		}
		return s.authorizer.CanViewContainer(ctx, user, hostID, r.ID)
	}
	results := eachHost(hs, func(h hosts.Host) hostResult {
		recs, err := s.archivedOn(ctx, user, h.ID, nil, keep)
		if isAuthz(err) {
			return hostResult{host: h, err: err}
		}
		return hostResult{host: h, records: recs, archiveErr: err}
	})
	if anyAuthz(results) {
		return nil, false, errInternal
	}
	if len(results) > 0 && !slices.ContainsFunc(results, func(r hostResult) bool { return r.archiveErr == nil }) {
		// no host has an archive to search: the call is the archive's failure (D23)
		switch {
		case slices.ContainsFunc(results, func(r hostResult) bool { return storeDown(r.archiveErr) }):
			return nil, false, errArchiveUnavailable
		case !slices.ContainsFunc(results, func(r hostResult) bool { return !errors.Is(r.archiveErr, history.ErrNotArchived) }):
			return nil, false, errArchiveDisabled
		}
		return nil, false, archiveFailure(results[0].archiveErr)
	}

	type target struct {
		host hosts.Host
		r    history.Record
	}
	var targets []target
	out := searchLogsOut{Containers: []containerMatches{}, Unsearched: []unsearchedHost{}}
	for _, r := range results {
		if r.archiveErr != nil {
			code := codeArchiveUnavailable
			switch {
			case errors.Is(r.archiveErr, history.ErrNotArchived):
				code = codeArchiveDisabled
			case !storeDown(r.archiveErr):
				code = codeInternal
			}
			out.Unsearched = append(out.Unsearched, unsearchedHost{HostID: r.host.ID, Status: s.statusFields(r.host.ID).Status, Error: code})
		}
		for _, rec := range r.records {
			targets = append(targets, target{r.host, rec})
		}
	}
	slices.SortStableFunc(targets, func(a, b target) int {
		return cmp.Or(cmp.Compare(b.r.LastArchived, a.r.LastArchived), cmp.Compare(a.r.ID, b.r.ID))
	})
	if len(targets) > maxSearchContainers {
		out.ContainersNotSearched, targets = len(targets)-maxSearchContainers, targets[:maxSearchContainers]
	}

	md := readMode{before: newest(), newestFirst: true, dropOlder: optTime(since)}
	if !until.IsZero() {
		md.before, md.until = nil, &until
	}
	filter := logstore.Filter{Q: in.Query, CaseSensitive: in.CaseSensitive, Stream: in.Stream, MinLevel: minLevel}
	share := (limit + len(targets) - 1) / max(len(targets), 1)
	type block struct {
		head  containerMatches
		items []history.Item
		older *logstore.Cursor
	}
	var blocks []block
	found, failed := 0, false
	for i, t := range targets {
		if found >= limit || ctx.Err() != nil || !budgetLeft(ctx, searchLogsReserve) {
			out.ContainersNotSearched += len(targets) - i
			break
		}
		q := history.Query{HostID: t.host.ID, ContainerID: t.r.ID, Filter: filter, Chain: false}
		p, err := s.readPage(ctx, user, md.request(q, min(share, limit-found)))
		if errors.Is(err, history.ErrNotArchived) { // the record vanished between the reads
			out.ContainersSearched++
			continue
		}
		if err != nil {
			te := archiveFailure(err)
			if (te != errArchiveBusy && te != errArchiveUnavailable) || out.ContainersSearched == 0 {
				return nil, false, te
			}
			out.ContainersNotSearched += len(targets) - i
			failed = true
			break
		}
		out.ContainersSearched++
		items, older, _, _ := postFilter(p, md)
		if n := countLines(items); n > 0 {
			found += n
			blocks = append(blocks, block{head: containerMatches{HostID: t.host.ID, archivedView: newArchivedView(t.r), Matches: []lineView{},
				Omitted: n, OlderCursor: &widestCursor}, items: items, older: older})
		}
	}
	for _, b := range blocks {
		out.Containers = append(out.Containers, b.head)
	}
	envelope, err := envelopeSize(out)
	if err != nil {
		return nil, false, errInternal
	}
	room := maxReplyBytes - envelope
	for bi, b := range blocks { // one room drawn down across blocks in walk order, each newest first
		ft := &fit{want: math.MaxInt, room: room, newestFirst: true}
		kept := 0
		for k := len(b.items) - 1; k >= 0; k-- {
			if ft.offer(b.items[k].Line != nil, func() lineView { return renderItem(b.items[k], true) }) {
				kept++
			}
		}
		room = ft.room
		c := &out.Containers[bi]
		c.Matches, c.Omitted = ft.result()
		c.OlderCursor = cursorOf(b.older)
		switch {
		case kept < len(b.items) && kept > 0:
			c.OlderCursor = strPtr(olderPos(b.items[len(b.items)-kept]))
		case kept < len(b.items):
			c.OlderCursor = strPtr(reread(b.items[len(b.items)-1], true))
		}
	}
	return out, failed || len(out.Unsearched) > 0, nil
}

// budgetLeft reports whether ctx's deadline, if any, leaves at least reserve.
func budgetLeft(ctx context.Context, reserve time.Duration) bool {
	dl, ok := ctx.Deadline()
	return !ok || time.Until(dl) >= reserve
}
