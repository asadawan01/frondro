package logstore

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
)

// The walk (spec §6.7): from a key K outward in one direction, through widening time windows,
// each probed under a search to spend at most the scan budget, until it holds N + 1 rows or stops
// at an edge, the budget, maxSlices, the deadline or maxPageBytes.

const (
	maxSlices    = 16
	maxPageBytes = 16 << 20 // _msg bytes on one page (D18)
	probeSteps   = 360      // a probe answers at most this many buckets per window
)

var windowWidths = [...]time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour, 7 * 24 * time.Hour, 30 * 24 * time.Hour}

// ---- the pure planner

// window is the i-th candidate window from frontier outward, clamped at edge: [lo, frontier) for
// older, [frontier, hi) for newer. ok is false once maxSlices windows have been used.
func window(dir direction, i int, frontier, edge int64) (lo, hi int64, ok bool) {
	if i >= maxSlices {
		return 0, 0, false
	}
	w := int64(windowWidths[min(i, len(windowWidths)-1)])
	if dir == older {
		lo = edge
		if frontier-edge > w {
			lo = frontier - w
		}
		return lo, frontier, true
	}
	hi = edge
	if edge-frontier > w {
		hi = frontier + w
	}
	return frontier, hi, true
}

// probeStep is max(1m, ceil(width/360)) in whole minutes.
func probeStep(width int64) int64 {
	m := int64(time.Minute)
	step := (width + probeSteps - 1) / probeSteps
	return max(m, (step+m-1)/m*m)
}

// probeBucket is one step of a probed window, clamped to it, with the _msg bytes it holds.
type probeBucket struct{ lo, hi, cost int64 }

// probeBuckets lays [lo, hi) out in epoch-aligned steps, nearest the walk's start first. A step
// the probe did not answer is empty and costs 0.
func probeBuckets(dir direction, lo, hi, step int64, cost map[int64]int64) []probeBucket {
	var out []probeBucket
	for start := lo - lo%step; start < hi; start += step {
		out = append(out, probeBucket{max(start, lo), min(start+step, hi), cost[start]})
	}
	if dir == older {
		slices.Reverse(out)
	}
	return out
}

// choose takes the run of buckets nearest the start whose costs fit the budget left. A walk that
// has scanned nothing yet takes the first bucket even if it does not fit (the progress rule).
// cut reports a bucket left behind, so the walk stops after this slice.
func choose(buckets []probeBucket, budget int64, scanned bool) (take int, cost int64, cut bool) {
	for take < len(buckets) && cost+buckets[take].cost <= budget {
		cost += buckets[take].cost
		take++
	}
	if take == 0 && !scanned && len(buckets) > 0 {
		take, cost = 1, buckets[0].cost
	}
	return take, cost, take < len(buckets)
}

// boundary is the cursor a walk that stopped early resumes from; nothing on its far side has been
// scanned. Older walks give a before-cursor, newer walks an after-cursor. While K's tie group is
// still unscanned, the boundary is K itself (or, inclusive, the key just below it).
func boundary(dir direction, frontier int64, tiePending bool, k Key, inclusive bool) Key {
	switch {
	case dir == older && tiePending:
		return k
	case dir == older:
		return olderBoundary(frontier)
	case tiePending && inclusive:
		return k.pred()
	case tiePending:
		return k
	}
	return newerBoundary(frontier)
}

// ---- the walk loop

type walkSpec struct {
	dir       direction
	k         Key
	inclusive bool // newer only: K itself is a candidate
	n         int
	end       int64 // newer only: rows at or after this time are out of range
	floor     int64 // older only: rows before this time are out of range (a search's From)
}

type walkOut struct {
	rows     []Entry // walk order: descending for older, ascending for newer
	scopes   []Scope // a search's: each kept row's scope, parallel to rows
	more     bool    // stopped with rows beyond the last kept one
	next     *Entry  // with more: the first row read but not kept (spec L1-M9-W22 D4)
	reached  bool    // nothing is left in this direction
	scanned  bool    // stopped early: boundary is where the unscanned part begins
	boundary Key
}

// cont is the cursor that continues past what the walk kept.
func (w walkOut) cont(s walkSpec) Key {
	if len(w.rows) > 0 {
		return w.rows[len(w.rows)-1].Key
	}
	return boundary(s.dir, 0, true, s.k, s.inclusive)
}

type bounds struct {
	first, last int64
	ok          bool // the scope holds at least one row
}

// request is one Reader call's state: one deadline, one scan budget, one page byte count.
type request struct {
	r         *reader
	parent    context.Context // the caller's: its cancel is returned as is
	ctx       context.Context // parent plus LOGSTORE_QUERY_TIMEOUT
	scope     Scope           // a one-container read's; zero for a search, so its cursors carry c ""
	sel       string          // the stream selector every query starts with
	members   map[Scope]bool  // a search's scopes: a row naming any other is malformed; nil otherwise
	filter    Filter
	budget    int64
	slices    int // slices completed by this request
	pageBytes int
	b         bounds
}

var errDeadline = errors.New("logstore: the request's deadline passed")

// classify tells the caller's cancel (returned as ctx.Err()) from this request's own deadline.
func (q *request) classify(err error) error {
	if q.parent.Err() != nil {
		return q.parent.Err()
	}
	if q.ctx.Err() != nil {
		return errDeadline
	}
	return err
}

// fail maps an error that came before any slice could complete.
func (q *request) fail(err error) error {
	if err = q.classify(err); errors.Is(err, errDeadline) {
		return ErrQueryTimeout
	}
	return err
}

func (q *request) query(lq string, each func(map[string]string) error) error {
	return q.r.c.query(q.ctx, lq, each)
}

func (q *request) loadBounds() error {
	n := 0
	err := q.query(boundsQuery(q.sel), func(m map[string]string) error {
		if n++; n > 1 {
			return malformed("bounds")
		}
		if m["first"] == "" && m["last"] == "" {
			return nil
		}
		first, err1 := parseTime(m["first"])
		last, err2 := parseTime(m["last"])
		if err1 != nil || err2 != nil || first > last {
			return malformed("bounds")
		}
		q.b = bounds{first: first, last: last, ok: true}
		return nil
	})
	return err
}

// start places the walk: its time frontier, the edge it may not pass, and whether K's tie group
// (the rows at K's nanosecond on the far side of K) is still to scan.
func (q *request) start(s walkSpec) (frontier, edge int64, tie bool) {
	if s.dir == older {
		edge = max(q.b.first, s.floor)
		if s.k.TimeUnixNano > q.b.last { // nothing at or after K: start below the newest row
			return q.b.last + 1, edge, false
		}
		return s.k.TimeUnixNano, edge, s.k.TimeUnixNano >= s.floor
	}
	edge = min(q.b.last+1, s.end)
	switch {
	case s.k.TimeUnixNano >= edge:
		return edge, edge, false
	case s.k.TimeUnixNano < q.b.first:
		return q.b.first, edge, false
	}
	return s.k.TimeUnixNano + 1, edge, true
}

func (q *request) walk(s walkSpec) (walkOut, error) {
	var out walkOut
	frontier, edge, tie := q.start(s)
	tieQ := ""
	if tie {
		tieQ = tieExpr(s.dir, s.k, s.inclusive)
		tie = tieQ != ""
	}
	scanned := false
	stop := func() walkOut {
		out.scanned, out.boundary = true, boundary(s.dir, frontier, tie, s.k, s.inclusive)
		return out
	}
	interrupted := func(err error) (walkOut, error) {
		if err = q.classify(err); !errors.Is(err, errDeadline) {
			return walkOut{}, err
		}
		if q.slices == 0 {
			return walkOut{}, ErrQueryTimeout
		}
		return stop(), nil // a partial page with its boundary (D16)
	}
	for i := 0; ; i++ {
		hasRange := (s.dir == older && frontier > edge) || (s.dir == newer && frontier < edge)
		if !hasRange && !tie {
			out.reached = true
			return out, nil
		}
		lo, hi, ok := window(s.dir, i, frontier, edge)
		if !ok {
			return stop(), nil
		}
		cut := false
		if hasRange && q.filter.Q != "" {
			buckets, err := q.probe(s.dir, lo, hi)
			if err != nil {
				return interrupted(err)
			}
			take, cost, c := choose(buckets, q.budget, scanned)
			if take == 0 {
				return stop(), nil
			}
			q.budget = max(0, q.budget-cost)
			if s.dir == older {
				lo = buckets[take-1].lo
			} else {
				hi = buckets[take-1].hi
			}
			cut = c
		}
		where := tieQ
		if !tie {
			where = ""
		}
		rows, scopes, err := q.page(s.dir, whereExpr(hasRange, lo, hi, where), s.n+1-len(out.rows))
		if err != nil {
			return interrupted(err)
		}
		q.slices++
		scanned, tie = true, false
		if hasRange && s.dir == older {
			frontier = lo
		} else if hasRange {
			frontier = hi
		}
		for i, e := range rows {
			if len(out.rows) == s.n || q.pageBytes+len(e.Message) > maxPageBytes {
				out.more, out.next = true, &rows[i]
				return out, nil
			}
			out.rows = append(out.rows, e)
			if q.members != nil {
				out.scopes = append(out.scopes, scopes[i])
			}
			q.pageBytes += len(e.Message)
		}
		if cut {
			return stop(), nil
		}
	}
}

// probe asks the store how many _msg bytes each step of [lo, hi) holds, under scope and time only.
func (q *request) probe(dir direction, lo, hi int64) ([]probeBucket, error) {
	step := probeStep(hi - lo)
	cost := map[int64]int64{}
	err := q.query(probeQuery(q.sel, lo, hi, time.Duration(step)), func(m map[string]string) error {
		t, err1 := parseTime(m["_time"])
		b, err2 := strconv.ParseInt(m["b"], 10, 64)
		if err1 != nil || err2 != nil || b < 0 {
			return malformed("probe")
		}
		cost[t-t%step] += b
		return nil
	})
	return probeBuckets(dir, lo, hi, step, cost), err
}

// page runs one slice and checks the reply: at most limit rows, in the walk's order. A search's
// rows each carry their scope, which must be one of its members (spec L1-M9-W22 D1).
func (q *request) page(dir direction, where string, limit int) ([]Entry, []Scope, error) {
	if where == "" {
		return nil, nil, nil
	}
	fields := pageFields
	if q.members != nil {
		fields = searchFields
	}
	var rows []Entry
	var scopes []Scope
	err := q.query(pageQuery(q.sel, q.filter, dir, where, limit, fields), func(m map[string]string) error {
		e, err := parseEntry(m)
		if err != nil {
			return err
		}
		if n := len(rows); n == limit || n > 0 && outOfOrder(dir, rows[n-1].Key, e.Key) {
			return malformed("page order or length")
		}
		if q.members != nil {
			sc, err := q.member(m)
			if err != nil {
				return err
			}
			scopes = append(scopes, sc)
		}
		rows = append(rows, e)
		return nil
	})
	return rows, scopes, err
}

// member is a search row's scope, which must be one the search asked for: a row outside the
// selector is a malformed reply (invariant 8; spec L1-M9-W22 D1).
func (q *request) member(m map[string]string) (Scope, error) {
	sc := Scope{HostID: m["host_id"], ContainerID: m["container_id"]}
	if !q.members[sc] {
		return Scope{}, malformed("host_id or container_id")
	}
	return sc, nil
}

func outOfOrder(dir direction, prev, next Key) bool {
	c := prev.compare(next)
	return (dir == older && c < 0) || (dir == newer && c > 0)
}

// parseEntry reads one page row; anything it cannot read is ErrUnavailable, never skipped (D18).
func parseEntry(m map[string]string) (Entry, error) {
	t, err := parseTime(m["_time"])
	if err != nil {
		return Entry{}, malformed("_time")
	}
	k := Key{TimeUnixNano: t, Stream: m["log_stream"]}
	if !validStream(k.Stream) {
		return Entry{}, malformed("log_stream")
	}
	o := m["ord"]
	if len(o) != ordDigits || !allDigits(o) {
		return Entry{}, malformed("ord")
	}
	if k.Ord, err = strconv.ParseUint(o, 10, 64); err != nil || k.Ord > OrdMax {
		return Entry{}, malformed("ord")
	}
	level, ok := loglevel.Parse(m["level"])
	split, kind := m["split"], m["kind"]
	if !ok || (split != "" && split != "true") || (kind != "" && kind != "gap") {
		return Entry{}, malformed("level, split or kind")
	}
	return Entry{Key: k, Message: m["_msg"], Level: level, Split: split == "true", Kind: kind}, nil
}

// parseTime reads the store's RFC 3339 time, which it trims of trailing zeros (§7 gotcha 4).
func parseTime(s string) (int64, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return 0, err
	}
	if !validTime(t) {
		return 0, errors.New("out of range")
	}
	return t.UnixNano(), nil
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
