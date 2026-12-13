package logstore

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/packages/subjects"
)

const (
	maxLimit      = 1000 // rows per page (scope §3.4.18)
	maxBuckets    = 200
	maxQueryRunes = 256
	maxStepScan   = 1 << 16 // histogramStep's search, in one-second increments
)

type reader struct {
	c         *client
	slots     *slots
	timeout   time.Duration
	budget    int64
	exportMax int
}

// readerOptions lower the configured floors for tests only.
type readerOptions struct {
	scanBudget int64
	exportMax  int
	timeout    time.Duration
}

// NewReader returns the VictoriaLogs Reader with its own read pool (D8).
func NewReader(cfg Config) (Reader, error) { return newReader(cfg, readerOptions{}) }

func newReader(cfg Config, o readerOptions) (*reader, error) {
	c, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	r := &reader{c: c, slots: newSlots(cfg.MaxConcurrentQueries), timeout: cfg.QueryTimeout, budget: cfg.ScanBudget, exportMax: cfg.ExportMaxLines}
	if o.scanBudget > 0 {
		r.budget = o.scanBudget
	}
	if o.exportMax > 0 {
		r.exportMax = o.exportMax
	}
	if o.timeout > 0 {
		r.timeout = o.timeout
	}
	return r, nil
}

// begin takes the caller's slot, at once or not at all, and starts the call's one deadline.
func (r *reader) begin(ctx context.Context, caller string, scope Scope, f Filter) (*request, func(), error) {
	release, err := r.slots.acquire(caller)
	if err != nil {
		return nil, nil, err
	}
	dctx, cancel := context.WithTimeout(ctx, r.timeout)
	q := &request{r: r, parent: ctx, ctx: dctx, scope: scope, sel: scopeExpr(scope), filter: f, budget: r.budget}
	return q, func() { cancel(); release() }, nil
}

func (q *request) cursor(k Key) *Cursor { return &Cursor{Key: k, ContainerID: q.scope.ContainerID} }

// ---- validation: reject, never clamp

func invalid(what string) error { return fmt.Errorf("%w: %s", ErrInvalidRequest, what) }

func validTime(t time.Time) bool {
	return !t.Before(time.Unix(0, 0)) && !t.After(time.Unix(0, math.MaxInt64))
}

func checkCommon(caller string, s Scope, f Filter) error {
	switch {
	case caller == "":
		return invalid("no caller")
	case subjects.ValidateHostID(s.HostID) != nil:
		return invalid("host_id")
	case !isFullContainerID(s.ContainerID):
		return invalid("container_id is not 64 lowercase hex")
	}
	return checkFilter(f)
}

// checkFilter is the filter's part of checkCommon, shared with a search's validation.
func checkFilter(f Filter) error {
	switch {
	case f.Stream != "" && !validStream(f.Stream):
		return invalid("stream")
	case f.MinLevel > loglevel.Error:
		return invalid("level")
	case f.Q != "" && (!utf8.ValidString(f.Q) || utf8.RuneCountInString(f.Q) > maxQueryRunes):
		return invalid("q is not 1 to 256 characters of UTF-8")
	}
	return nil
}

func checkRange(from, to time.Time) error {
	if !validTime(from) || !validTime(to) || !from.Before(to) {
		return invalid("from and to")
	}
	return nil
}

func (req *PageRequest) validate() error {
	if err := checkCommon(req.Caller, req.Scope, req.Filter); err != nil {
		return err
	}
	if req.Limit < 1 || req.Limit > maxLimit {
		return invalid("limit is not 1 to 1000")
	}
	modes := 0
	for _, c := range []*Cursor{req.Before, req.After, req.Around} {
		if c != nil {
			if modes++; !c.valid() {
				return invalid("cursor")
			}
		}
	}
	if req.At != nil {
		if modes++; !validTime(*req.At) {
			return invalid("at")
		}
	}
	if modes != 1 {
		return invalid("not exactly one of before, after, around and at")
	}
	return nil
}

// ---- Page

// Page reads one page of at most Limit rows (spec §6.7). before and after are one walk each;
// around K is before K with ⌊N/2⌋ rows plus after K, inclusive, with the rest; at T is around
// {T, stderr, 0}, so the first key at or after T comes first in the after half.
func (r *reader) Page(ctx context.Context, req PageRequest) (Page, error) {
	if err := req.validate(); err != nil {
		return Page{}, err
	}
	q, done, err := r.begin(ctx, req.Caller, req.Scope, req.Filter)
	if err != nil {
		return Page{}, err
	}
	defer done()
	if err := q.loadBounds(); err != nil {
		return Page{}, q.fail(err)
	}
	if !q.b.ok {
		return Page{Entries: []Entry{}, ReachedStart: true, ReachedEnd: true}, nil
	}
	switch {
	case req.Before != nil:
		return q.before(req.Before.Key, req.Limit)
	case req.After != nil:
		return q.after(req.After.Key, req.Limit)
	case req.Around != nil:
		return q.around(req.Around.Key, req.Limit)
	}
	return q.around(Key{TimeUnixNano: req.At.UnixNano(), Stream: streamStderr}, req.Limit)
}

func (q *request) before(k Key, n int) (Page, error) {
	s := walkSpec{dir: older, k: k, n: n}
	w, err := q.walk(s)
	if err != nil {
		return Page{}, err
	}
	p := Page{Entries: reversed(w.rows)}
	q.olderSide(&p, w, s)
	switch {
	case q.b.last < k.TimeUnixNano:
		p.ReachedEnd = true
	case len(p.Entries) > 0:
		p.Newer = q.cursor(p.Entries[len(p.Entries)-1].Key)
	default:
		p.Newer = q.cursor(k.pred())
	}
	return p, nil
}

func (q *request) after(k Key, n int) (Page, error) {
	s := walkSpec{dir: newer, k: k, n: n, end: math.MaxInt64}
	w, err := q.walk(s)
	if err != nil {
		return Page{}, err
	}
	p := Page{Entries: append([]Entry{}, w.rows...)}
	q.newerSide(&p, w, s)
	switch {
	case q.b.first > k.TimeUnixNano:
		p.ReachedStart = true
	case len(p.Entries) > 0:
		p.Older = q.cursor(p.Entries[0].Key)
	default:
		p.Older = q.cursor(k.succ())
	}
	return p, nil
}

func (q *request) around(k Key, n int) (Page, error) {
	sb := walkSpec{dir: older, k: k, n: n / 2}
	sa := walkSpec{dir: newer, k: k, inclusive: true, n: n - n/2, end: math.MaxInt64}
	var wb walkOut
	if sb.n > 0 {
		var err error
		if wb, err = q.walk(sb); err != nil {
			return Page{}, err
		}
	}
	wa, err := q.walk(sa)
	if err != nil {
		return Page{}, err
	}
	p := Page{Entries: append(reversed(wb.rows), wa.rows...)}
	switch {
	case sb.n > 0:
		q.olderSide(&p, wb, sb)
	case q.b.first > k.TimeUnixNano:
		p.ReachedStart = true
	default:
		p.Older = q.cursor(k)
	}
	q.newerSide(&p, wa, sa)
	return p, nil
}

func (q *request) olderSide(p *Page, w walkOut, s walkSpec) {
	switch {
	case w.reached:
		p.ReachedStart = true
	case w.scanned:
		p.Older, p.ScannedOlder = q.cursor(w.boundary), true
	default:
		p.Older = q.cursor(w.cont(s))
	}
}

func (q *request) newerSide(p *Page, w walkOut, s walkSpec) {
	switch {
	case w.reached:
		p.ReachedEnd = true
	case w.scanned:
		p.Newer, p.ScannedNewer = q.cursor(w.boundary), true
	default:
		p.Newer = q.cursor(w.cont(s))
	}
}

func reversed(rows []Entry) []Entry {
	out := make([]Entry, len(rows))
	for i, e := range rows {
		out[len(rows)-1-i] = e
	}
	return out
}

// ---- Histogram

// Histogram counts [From, To) into Buckets zero-filled, epoch-aligned buckets (spec §6.7). With a
// search, the bytes probe at the histogram's own step decides how far back the budget reaches,
// newest first; rows older than ScannedTo are then not counted.
func (r *reader) Histogram(ctx context.Context, req HistogramRequest) (Histogram, error) {
	if err := checkCommon(req.Caller, req.Scope, req.Filter); err != nil {
		return Histogram{}, err
	}
	if err := checkHistogram(req.From, req.To, req.Buckets); err != nil {
		return Histogram{}, err
	}
	q, done, err := r.begin(ctx, req.Caller, req.Scope, req.Filter)
	if err != nil {
		return Histogram{}, err
	}
	defer done()
	return q.histogram(req.From, req.To, req.Buckets)
}

func checkHistogram(from, to time.Time, buckets int) error {
	if err := checkRange(from, to); err != nil {
		return err
	}
	if buckets < 1 || buckets > maxBuckets {
		return invalid("buckets is not 1 to 200")
	}
	return nil
}

// histogram is Histogram's body over the request's selector, shared with SearchHistogram.
func (q *request) histogram(from, to time.Time, n int) (Histogram, error) {
	lo, hi := from.UnixNano(), to.UnixNano()
	step, start := histogramStep(lo, hi, n)
	h := Histogram{Step: time.Duration(step), Buckets: make([]Bucket, n)}
	for i := range h.Buckets {
		h.Buckets[i].Start = time.Unix(0, start+int64(i)*step).UTC()
	}
	if q.filter.Q != "" {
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
		if err != nil {
			return Histogram{}, q.fail(err)
		}
		buckets := probeBuckets(older, lo, hi, step, cost)
		if take, _, cut := choose(buckets, q.budget, false); cut {
			lo = buckets[take-1].lo
			h.ScannedTo = q.cursor(olderBoundary(lo))
		}
	}
	err := q.query(histogramQuery(q.sel, q.filter, lo, hi, time.Duration(step)), func(m map[string]string) error {
		t, err1 := parseTime(m["_time"])
		n, err2 := strconv.ParseUint(m["n"], 10, 64)
		i := (t - start) / step
		if err1 != nil || err2 != nil || t < start || i >= int64(len(h.Buckets)) || !validStream(m["log_stream"]) {
			return malformed("histogram")
		}
		if m["log_stream"] == streamStdout {
			h.Buckets[i].Stdout += n
		} else {
			h.Buckets[i].Stderr += n
		}
		h.Total += n
		return nil
	})
	if err != nil {
		return Histogram{}, q.fail(err)
	}
	return h, nil
}

// histogramStep is ceil((to−from)/n) in whole seconds, then the least whole-second step from there
// whose n buckets, starting at from aligned down to a multiple of the step, cover [from, to). A
// step of ceil((to−from)/(n−1)) always covers; one bucket falls back to starting at the epoch.
func histogramStep(from, to int64, n int) (step, start int64) {
	sec := int64(time.Second)
	width := to - from
	step = max(sec, ceilDiv(ceilDiv(width, int64(n)), sec)*sec)
	for range maxStepScan {
		if start = from - from%step; start+int64(n)*step >= to {
			return step, start
		}
		step += sec
	}
	if n > 1 {
		step = ceilDiv(ceilDiv(width, int64(n-1)), sec) * sec
	} else {
		step = ceilDiv(to, sec) * sec
	}
	return step, from - from%step
}

func ceilDiv(a, b int64) int64 { return (a + b - 1) / b }

// ---- Export

// Export streams [From, To) oldest first through emit (D17). It holds one slot throughout; each
// inner walk has its own deadline and budget and resumes from the last one's boundary, so the
// budget paces an export and never truncates it. It stops at LOGSTORE_EXPORT_MAX_LINES, reporting
// truncated when a row beyond the cap exists, or at To.
func (r *reader) Export(ctx context.Context, req ExportRequest, emit func(Entry) error) (n int, truncated bool, err error) {
	if err := checkCommon(req.Caller, req.Scope, req.Filter); err != nil {
		return 0, false, err
	}
	if err := checkRange(req.From, req.To); err != nil {
		return 0, false, err
	}
	release, err := r.slots.acquire(req.Caller)
	if err != nil {
		return 0, false, err
	}
	defer release()
	s := walkSpec{dir: newer, k: Key{TimeUnixNano: req.From.UnixNano(), Stream: streamStderr}, inclusive: true, end: req.To.UnixNano()}
	for {
		s.n = min(maxLimit, r.exportMax-n) // 0 once at the cap: the walk then only asks whether a row is left
		w, err := r.exportWalk(ctx, req, s)
		if err != nil {
			return n, false, err
		}
		for _, e := range w.rows {
			if err := emit(e); err != nil {
				return n, false, err
			}
			n++
		}
		switch {
		case w.reached:
			return n, false, nil
		case w.scanned:
			s.k, s.inclusive = w.boundary, false
		case n >= r.exportMax:
			return n, true, nil
		default:
			s.k, s.inclusive = w.cont(s), false
		}
	}
}

func (r *reader) exportWalk(ctx context.Context, req ExportRequest, s walkSpec) (walkOut, error) {
	dctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	q := &request{r: r, parent: ctx, ctx: dctx, scope: req.Scope, sel: scopeExpr(req.Scope), filter: req.Filter, budget: r.budget}
	if err := q.loadBounds(); err != nil {
		return walkOut{}, q.fail(err)
	}
	if !q.b.ok {
		return walkOut{reached: true}, nil
	}
	return q.walk(s)
}

// ---- Newest

// Newest is the newest key of one stream, Sub included, for the archiver's start-up reconcile
// (D14); ok is false when the stream holds no row.
func (r *reader) Newest(ctx context.Context, caller string, scope Scope, stream string) (Key, bool, error) {
	if err := checkCommon(caller, scope, Filter{}); err != nil {
		return Key{}, false, err
	}
	if !validStream(stream) {
		return Key{}, false, invalid("stream")
	}
	q, done, err := r.begin(ctx, caller, scope, Filter{})
	if err != nil {
		return Key{}, false, err
	}
	defer done()
	last := ""
	if err := q.query(newestTimeQuery(scope, stream), func(m map[string]string) error {
		last = m["last"]
		return nil
	}); err != nil {
		return Key{}, false, q.fail(err)
	}
	if last == "" {
		return Key{}, false, nil
	}
	t, err := parseTime(last)
	if err != nil {
		return Key{}, false, malformed("newest time")
	}
	var k *Key
	err = q.query(newestOrdQuery(scope, stream, t), func(m map[string]string) error {
		m["log_stream"] = stream // the reply carries _time and ord only
		e, err := parseEntry(m)
		if err != nil || k != nil || e.Key.TimeUnixNano != t {
			return malformed("newest row")
		}
		k = &e.Key
		return nil
	})
	switch {
	case err != nil:
		return Key{}, false, q.fail(err)
	case k == nil:
		return Key{}, false, malformed("newest row")
	}
	return *k, true, nil
}
