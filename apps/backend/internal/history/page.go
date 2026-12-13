package history

import (
	"cmp"
	"context"
	"math"
	"slices"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

// The chain page (spec §6.4): the members C0 (path) ← C1 ← … ← Ck are one ascending sequence,
// Ck rows, D(k), …, C1 rows, D(1), C0 rows, where D(i) sits between Ci and Ci−1. endCursor(Ci) is
// the end of block i, just below D(i); startCursor(Ci) its start, just above D(i+1). The Reader
// clamps both to the member's bounds (logstore walk.go), so "before endCursor" and "after
// startCursor" each mean all of Ci. A client that follows older with before and newer with after
// therefore receives each divider exactly once.

func endCursor(id string) logstore.Cursor {
	return logstore.Cursor{Key: logstore.Key{TimeUnixNano: math.MaxInt64, Stream: "stdout", Ord: logstore.OrdMax}, ContainerID: id}
}

func startCursor(id string) logstore.Cursor {
	return logstore.Cursor{Key: logstore.Key{TimeUnixNano: 0, Stream: "stderr", Ord: 0}, ContainerID: id}
}

// walker is one request's Reader calls over a resolved chain, under the D12 rule: the first call
// always runs, a further one only while fewer than maxReaderCalls have run and the caller's
// deadline leaves at least LOGSTORE_QUERY_TIMEOUT.
type walker struct {
	s      *Service
	ctx    context.Context
	caller string
	filter logstore.Filter
	ch     *chain
	calls  int
}

func (s *Service) walker(ctx context.Context, u auth.User, q Query, ch *chain) *walker {
	return &walker{s: s, ctx: ctx, caller: u.Username, filter: q.Filter, ch: ch}
}

func (w *walker) may() bool {
	if w.calls == 0 {
		return true
	}
	if w.calls >= maxReaderCalls {
		return false
	}
	dl, ok := w.ctx.Deadline()
	return !ok || time.Until(dl) >= w.s.queryTimeout
}

func (w *walker) id(i int) string { return w.ch.members[i].ID }

func (w *walker) scope(i int) logstore.Scope {
	return logstore.Scope{HostID: w.ch.host, ContainerID: w.id(i)}
}

func (w *walker) page(i int, req logstore.PageRequest) (logstore.Page, error) {
	req.Caller, req.Scope = w.caller, w.scope(i)
	w.calls++
	return w.s.reader.Page(w.ctx, req)
}

// divider is D(i): between Ci and Ci−1.
func (w *walker) divider(i int) Item {
	return Item{Divider: &Divider{Older: w.ch.members[i], OlderCursor: endCursor(w.id(i)), NewerCursor: startCursor(w.id(i - 1))}}
}

func (w *walker) lines(i int, es []logstore.Entry) []Item {
	out := make([]Item, len(es))
	for j, e := range es {
		out[j] = Item{Line: &Line{ContainerID: w.id(i), Entry: e}}
	}
	return out
}

// retained decides D6's retention test for member i, whose page p reached its start: the member's
// oldest stored row (unfiltered) is newer than its first_archived, or it has no row. The oldest row
// comes free from an unfiltered page with rows; otherwise one probe, At the epoch with Limit 1, runs
// if D12 allows it. decided is false when it may not; a probe error leaves the reason to the
// linking rules.
func (w *walker) retained(i int, p logstore.Page) (retention, decided bool) {
	var oldest int64
	if w.filter == (logstore.Filter{}) && len(p.Entries) > 0 {
		oldest = p.Entries[0].Key.TimeUnixNano
	} else {
		if !w.may() {
			return false, false
		}
		epoch := time.Unix(0, 0)
		probe, err := w.page(i, logstore.PageRequest{Limit: 1, At: &epoch})
		switch {
		case err != nil:
			return false, true
		case len(probe.Entries) == 0:
			return true, true
		}
		oldest = probe.Entries[0].Key.TimeUnixNano
	}
	return oldest > w.ch.members[i].FirstArchived, true
}

// chainStart settles a page that reached the start of the last member, i = k: reachedStart with
// its reason, or, when D12 forbids the probe, older = startCursor(Ck) for the next request to decide.
func (w *walker) chainStart(out *Page, i int, p logstore.Page) {
	retention, decided := w.retained(i, p)
	switch {
	case !decided:
		c := startCursor(w.id(i))
		out.Older = &c
	case retention:
		out.ReachedStart, out.StartReason = true, ReasonRetention
	default:
		out.ReachedStart, out.StartReason = true, w.ch.reason
		if w.ch.reason == ReasonAmbiguous {
			out.Candidates = w.ch.candidates
		}
	}
}

func ptr(c logstore.Cursor) *logstore.Cursor { return &c }

func scannedAt(c *logstore.Cursor) *time.Time {
	t := time.Unix(0, c.TimeUnixNano).UTC()
	return &t
}

// untilKey is the before-key for "every row stamped at or before t": logstore's olderBoundary(t+1).
func untilKey(t int64) logstore.Key {
	if t == math.MaxInt64 {
		return endCursor("").Key
	}
	return logstore.Key{TimeUnixNano: t + 1, Stream: "stderr", Ord: 0}
}

// sinceKey is the after-key for "every row stamped at or after t ≥ 1": logstore's newerBoundary(t).
func sinceKey(t int64) logstore.Key {
	return logstore.Key{TimeUnixNano: t - 1, Stream: "stdout", Ord: logstore.OrdMax}
}

// Page reads one page across the chain (spec §6.4). Before, After and Around use the block their
// cursor's c names, "" being the path container; a c outside the resolved chain is ErrCursorScope
// (D8). At, Until and Since T use the oldest member whose last line is at or after T, else the path
// container (L1-M9-B27 D4).
func (s *Service) Page(ctx context.Context, u auth.User, req PageRequest) (Page, error) {
	if req.Since != nil && req.Since.UnixNano() < 1 {
		return Page{}, ErrInvalidRange
	}
	ch, err := s.resolve(ctx, u, req.Query)
	if err != nil {
		return Page{}, err
	}
	w := s.walker(ctx, u, req.Query, ch)
	var c *logstore.Cursor
	for _, m := range []*logstore.Cursor{req.Before, req.After, req.Around} {
		if m != nil {
			c = m
		}
	}
	i := 0
	if c != nil {
		if i = slices.IndexFunc(ch.members, func(r Record) bool { return r.ID == c.ContainerID }); c.ContainerID == "" {
			i = 0
		} else if i < 0 {
			return Page{}, ErrCursorScope
		}
	} else if at := cmp.Or(req.At, req.Until, req.Since); at != nil {
		t := at.UnixNano()
		for j := ch.last(); j >= 0; j-- {
			if ch.members[j].LastArchived >= t {
				i = j
				break
			}
		}
	}
	var out Page
	switch {
	case req.Before != nil:
		out, err = w.before(i, req.Before.Key, req.Limit)
	case req.After != nil:
		out, err = w.after(i, req.After.Key, req.Limit)
	case req.Until != nil:
		out, err = w.before(i, untilKey(req.Until.UnixNano()), req.Limit)
	case req.Since != nil:
		out, err = w.after(i, sinceKey(req.Since.UnixNano()), req.Limit)
	default:
		out, err = w.around(i, logstore.PageRequest{Filter: w.filter, Limit: req.Limit, Around: req.Around, At: req.At})
	}
	if err != nil {
		return Page{}, err
	}
	out.Container = ch.members[0]
	if out.Items == nil {
		out.Items = []Item{}
	}
	return out, nil
}

// before walks older from key in block i, hopping into each earlier member it reaches the start
// of, with D(i+1) between (§6.4 walk rules).
func (w *walker) before(i int, key logstore.Key, limit int) (Page, error) {
	var out Page
	var blocks [][]Item // newest first; each block ascending
	assemble := func() Page {
		slices.Reverse(blocks)
		out.Items = slices.Concat(blocks...)
		return out
	}
	for first := true; ; first = false {
		p, err := w.page(i, logstore.PageRequest{Filter: w.filter, Limit: limit, Before: &logstore.Cursor{Key: key, ContainerID: w.id(i)}})
		if err != nil {
			return Page{}, err
		}
		if first { // the opposite edge: past this member's end is the next member's start, without D(i)
			switch {
			case p.ReachedEnd && i > 0:
				out.Newer = ptr(startCursor(w.id(i - 1)))
			case !p.ReachedEnd:
				out.Newer = p.Newer
			}
		}
		blocks = append(blocks, w.lines(i, p.Entries))
		limit -= len(p.Entries)
		switch {
		case p.ScannedOlder:
			out.Older, out.ScannedTo = p.Older, scannedAt(p.Older)
			return assemble(), nil
		case !p.ReachedStart:
			out.Older = p.Older
			return assemble(), nil
		case i == w.ch.last():
			w.chainStart(&out, i, p)
			return assemble(), nil
		}
		retention, decided := w.retained(i, p)
		if decided && retention { // the store dropped this member's oldest rows: its predecessors are gone too
			out.ReachedStart, out.StartReason = true, ReasonRetention
			return assemble(), nil
		}
		blocks = append(blocks, []Item{w.divider(i + 1)})
		if !decided || limit == 0 || !w.may() { // a stopped hop: the next request starts at Ci+1's end
			out.Older = ptr(endCursor(w.id(i + 1)))
			return assemble(), nil
		}
		i, key = i+1, endCursor("").Key
	}
}

// after is before's mirror: newer from key in block i, hopping into each later member it reaches
// the end of, with D(i) between.
func (w *walker) after(i int, key logstore.Key, limit int) (Page, error) {
	var out Page
	for first := true; ; first = false {
		p, err := w.page(i, logstore.PageRequest{Filter: w.filter, Limit: limit, After: &logstore.Cursor{Key: key, ContainerID: w.id(i)}})
		if err != nil {
			return Page{}, err
		}
		if first { // the opposite edge: before this member's start is the previous member's end, without D(i+1)
			switch {
			case p.ReachedStart && i < w.ch.last():
				out.Older = ptr(endCursor(w.id(i + 1)))
			case p.ReachedStart:
				w.chainStart(&out, i, p)
			default:
				out.Older = p.Older
			}
		}
		out.Items = append(out.Items, w.lines(i, p.Entries)...)
		limit -= len(p.Entries)
		switch {
		case p.ScannedNewer:
			out.Newer, out.ScannedTo = p.Newer, scannedAt(p.Newer)
			return out, nil
		case !p.ReachedEnd:
			out.Newer = p.Newer
			return out, nil
		case i == 0:
			return out, nil
		}
		out.Items = append(out.Items, w.divider(i))
		if limit == 0 || !w.may() {
			out.Newer = ptr(startCursor(w.id(i - 1)))
			return out, nil
		}
		i, key = i-1, startCursor("").Key
	}
}

// around (and at) reads block i only, never hopping: a half that reaches the block's edge adds the
// divider there and the boundary cursor beyond it, or reaches the chain's start.
func (w *walker) around(i int, req logstore.PageRequest) (Page, error) {
	if req.Around != nil {
		req.Around = &logstore.Cursor{Key: req.Around.Key, ContainerID: w.id(i)}
	}
	p, err := w.page(i, req)
	if err != nil {
		return Page{}, err
	}
	out := Page{Items: w.lines(i, p.Entries)}
	switch {
	case p.ScannedOlder:
		out.Older, out.ScannedTo = p.Older, scannedAt(p.Older)
	case p.ReachedStart && i < w.ch.last():
		out.Items = append([]Item{w.divider(i + 1)}, out.Items...)
		out.Older = ptr(endCursor(w.id(i + 1)))
	case p.ReachedStart:
		w.chainStart(&out, i, p)
	default:
		out.Older = p.Older
	}
	switch {
	case p.ScannedNewer:
		out.Newer = p.Newer
		if out.ScannedTo == nil {
			out.ScannedTo = scannedAt(p.Newer)
		}
	case p.ReachedEnd && i > 0:
		out.Items = append(out.Items, w.divider(i))
		out.Newer = ptr(startCursor(w.id(i - 1)))
	case !p.ReachedEnd:
		out.Newer = p.Newer
	}
	return out, nil
}
