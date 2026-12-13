// Package historytest holds in-memory fakes of history's two collaborators for history's and api's
// tests (spec L1-M9-B26 §8 step 4): a logstore.Reader (and logstore.Searcher, L1-M9-W22) over
// sorted rows per container that records every call, and a StateSource over one document per host. Import it only from *_test.go files.
// The Reader keeps logstore's page contract (key order, exclusive before and after, around as
// ⌊N/2⌋ older plus the rest from K inclusive, at T as around {T, stderr, 0}, ReachedStart and
// ReachedEnd against the unfiltered bounds) but has no scan budget and no deadline of its own.
package historytest

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// Call is one Reader call: its method ("page", "histogram", "export", "newest", "search" or
// "search-histogram") and request; a search's scopes are in Scopes.
type Call struct {
	Method      string
	Caller      string
	ContainerID string
	Page        logstore.PageRequest
	Scopes      []logstore.Scope
}

// Reader is the fake logstore.Reader. Set the hooks before the first call.
type Reader struct {
	// Hook, when set, runs first in every call; a non-nil error is the call's result.
	Hook func(ctx context.Context, c Call) error
	// ExportRow, when set, runs before each exported row (n rows sent so far); a non-nil error ends
	// the export with it.
	ExportRow func(n int) error

	mu    sync.Mutex
	rows  map[string][]logstore.Entry
	calls []Call
}

// NewReader returns an empty fake.
func NewReader() *Reader { return &Reader{rows: map[string][]logstore.Entry{}} }

var _ logstore.Searcher = (*Reader)(nil)

// Compare is logstore's key order: time, then "stderr" before "stdout", then ord.
func Compare(a, b logstore.Key) int {
	return cmp.Or(cmp.Compare(a.TimeUnixNano, b.TimeUnixNano), strings.Compare(a.Stream, b.Stream), cmp.Compare(a.Ord, b.Ord))
}

// Add stores rows for a container, keeping key order.
func (r *Reader) Add(containerID string, es ...logstore.Entry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows[containerID] = append(r.rows[containerID], es...)
	slices.SortFunc(r.rows[containerID], func(a, b logstore.Entry) int { return Compare(a.Key, b.Key) })
}

// Calls returns the calls so far and forgets them.
func (r *Reader) Calls() []Call {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.calls
	r.calls = nil
	return c
}

func (r *Reader) begin(ctx context.Context, c Call) ([]logstore.Entry, error) {
	r.mu.Lock()
	r.calls = append(r.calls, c)
	rows := slices.Clone(r.rows[c.ContainerID])
	r.mu.Unlock()
	if r.Hook != nil {
		if err := r.Hook(ctx, c); err != nil {
			return nil, err
		}
	}
	return rows, ctx.Err()
}

// Matches is logstore's filter: a literal substring (case-folded unless CaseSensitive), the
// stream, and a minimum level that rows without one never meet.
func Matches(e logstore.Entry, f logstore.Filter) bool {
	switch {
	case f.Stream != "" && e.Key.Stream != f.Stream:
		return false
	case f.MinLevel != loglevel.None && (e.Level == loglevel.None || e.Level < f.MinLevel):
		return false
	case f.Q == "":
		return true
	case f.CaseSensitive:
		return strings.Contains(e.Message, f.Q)
	}
	return strings.Contains(strings.ToLower(e.Message), strings.ToLower(f.Q))
}

func filtered(rows []logstore.Entry, f logstore.Filter) []logstore.Entry {
	var out []logstore.Entry
	for _, e := range rows {
		if Matches(e, f) {
			out = append(out, e)
		}
	}
	return out
}

func cursor(k logstore.Key, id string) *logstore.Cursor {
	return &logstore.Cursor{Key: k, ContainerID: id}
}

// Page serves the four modes over the container's rows.
func (r *Reader) Page(ctx context.Context, req logstore.PageRequest) (logstore.Page, error) {
	id := req.Scope.ContainerID
	all, err := r.begin(ctx, Call{Method: "page", Caller: req.Caller, ContainerID: id, Page: req})
	if err != nil {
		return logstore.Page{}, err
	}
	if len(all) == 0 {
		return logstore.Page{Entries: []logstore.Entry{}, ReachedStart: true, ReachedEnd: true}, nil
	}
	first, last := all[0].Key.TimeUnixNano, all[len(all)-1].Key.TimeUnixNano
	rows := filtered(all, req.Filter)
	below := func(k logstore.Key) []logstore.Entry { // rows < k
		i, _ := slices.BinarySearchFunc(rows, k, func(e logstore.Entry, k logstore.Key) int { return Compare(e.Key, k) })
		return rows[:i]
	}
	from := func(k logstore.Key) []logstore.Entry { // rows ≥ k
		return rows[len(below(k)):]
	}
	var p logstore.Page
	switch {
	case req.Before != nil:
		k, b := req.Before.Key, below(req.Before.Key)
		p.Entries = slices.Clone(b[max(0, len(b)-req.Limit):])
		if p.ReachedStart = len(b) <= req.Limit; !p.ReachedStart {
			p.Older = cursor(p.Entries[0].Key, id)
		}
		if p.ReachedEnd = last < k.TimeUnixNano; !p.ReachedEnd {
			p.Newer = cursor(k, id)
			if n := len(p.Entries); n > 0 {
				p.Newer = cursor(p.Entries[n-1].Key, id)
			}
		}
	case req.After != nil:
		k, a := req.After.Key, from(req.After.Key)
		if len(a) > 0 && Compare(a[0].Key, k) == 0 {
			a = a[1:]
		}
		p.Entries = slices.Clone(a[:min(len(a), req.Limit)])
		if p.ReachedEnd = len(a) <= req.Limit; !p.ReachedEnd {
			p.Newer = cursor(p.Entries[len(p.Entries)-1].Key, id)
		}
		if p.ReachedStart = first > k.TimeUnixNano; !p.ReachedStart {
			p.Older = cursor(k, id)
			if len(p.Entries) > 0 {
				p.Older = cursor(p.Entries[0].Key, id)
			}
		}
	default:
		k := logstore.Key{TimeUnixNano: 0, Stream: "stderr"}
		if req.Around != nil {
			k = req.Around.Key
		} else {
			k.TimeUnixNano = req.At.UnixNano()
		}
		nb, b, a := req.Limit/2, below(k), from(k)
		older, newer := b[max(0, len(b)-nb):], a[:min(len(a), req.Limit-nb)]
		p.Entries = slices.Concat(older, newer)
		switch {
		case nb > 0 && len(b) <= nb, nb == 0 && first > k.TimeUnixNano:
			p.ReachedStart = true
		case nb > 0:
			p.Older = cursor(older[0].Key, id)
		default:
			p.Older = cursor(k, id)
		}
		if p.ReachedEnd = len(a) <= req.Limit-nb; !p.ReachedEnd {
			p.Newer = cursor(newer[len(newer)-1].Key, id)
		}
	}
	if p.Entries == nil {
		p.Entries = []logstore.Entry{}
	}
	return p, nil
}

// Histogram counts [From, To) into Buckets equal whole-second steps from From.
func (r *Reader) Histogram(ctx context.Context, req logstore.HistogramRequest) (logstore.Histogram, error) {
	all, err := r.begin(ctx, Call{Method: "histogram", Caller: req.Caller, ContainerID: req.Scope.ContainerID})
	if err != nil {
		return logstore.Histogram{}, err
	}
	return count(filtered(all, req.Filter), req.From, req.To, req.Buckets), nil
}

// count buckets rows in [from, to) into equal whole-second steps from from.
func count(rows []logstore.Entry, from, to time.Time, buckets int) logstore.Histogram {
	lo, hi := from.UnixNano(), to.UnixNano()
	step := max(int64(time.Second), (hi-lo+int64(buckets)-1)/int64(buckets))
	step = (step + int64(time.Second) - 1) / int64(time.Second) * int64(time.Second)
	h := logstore.Histogram{Step: time.Duration(step), Buckets: make([]logstore.Bucket, buckets)}
	for i := range h.Buckets {
		h.Buckets[i].Start = time.Unix(0, lo+int64(i)*step).UTC()
	}
	for _, e := range rows {
		t := e.Key.TimeUnixNano
		if t < lo || t >= hi {
			continue
		}
		b := &h.Buckets[(t-lo)/step]
		if e.Key.Stream == "stderr" {
			b.Stderr++
		} else {
			b.Stdout++
		}
		h.Total++
	}
	return h
}

// Export emits [From, To) oldest first, running ExportRow before each row.
func (r *Reader) Export(ctx context.Context, req logstore.ExportRequest, emit func(logstore.Entry) error) (int, bool, error) {
	all, err := r.begin(ctx, Call{Method: "export", Caller: req.Caller, ContainerID: req.Scope.ContainerID})
	if err != nil {
		return 0, false, err
	}
	n := 0
	for _, e := range filtered(all, req.Filter) {
		if t := e.Key.TimeUnixNano; t < req.From.UnixNano() || t >= req.To.UnixNano() {
			continue
		}
		if r.ExportRow != nil {
			if err := r.ExportRow(n); err != nil {
				return n, false, err
			}
		}
		if err := ctx.Err(); err != nil {
			return n, false, err
		}
		if err := emit(e); err != nil {
			return n, false, err
		}
		n++
	}
	return n, false, nil
}

// Search serves logstore.Searcher over the rows of each scope's container: a container's rows are
// keyed by its id alone, so one id under two hosts yields identical rows (the multihost shape).
// The order is D3's, a page never splits one key's rows and a page of one key is returned whole
// (D4), as the store's Search does (spec L1-M9-W22 §6.5); there is no scan budget.
func (r *Reader) Search(ctx context.Context, req logstore.SearchRequest) (logstore.SearchPage, error) {
	rows, err := r.searchRows(ctx, Call{Method: "search", Caller: req.Caller, Scopes: slices.Clone(req.Scopes)}, req.Filter)
	if err != nil {
		return logstore.SearchPage{}, err
	}
	k := logstore.Key{TimeUnixNano: math.MaxInt64, Stream: "stdout", Ord: logstore.OrdMax}
	if req.Before != nil {
		k = req.Before.Key
	}
	if req.To != nil {
		if b := (logstore.Key{TimeUnixNano: req.To.UnixNano(), Stream: "stderr"}); Compare(b, k) < 0 {
			k = b
		}
	}
	below := []logstore.SearchEntry{}
	for _, e := range rows {
		if Compare(e.Entry.Key, k) < 0 && (req.From == nil || e.Entry.Key.TimeUnixNano >= req.From.UnixNano()) {
			below = append(below, e)
		}
	}
	p := logstore.SearchPage{Entries: below[:min(len(below), req.Limit)]}
	if len(below) <= req.Limit {
		p.ReachedStart = true
		return p, nil
	}
	last := p.Entries[len(p.Entries)-1].Entry.Key
	if Compare(below[req.Limit].Entry.Key, last) == 0 {
		if i := slices.IndexFunc(p.Entries, func(e logstore.SearchEntry) bool { return Compare(e.Entry.Key, last) == 0 }); i > 0 {
			p.Entries = p.Entries[:i]
		} else {
			j := slices.IndexFunc(below, func(e logstore.SearchEntry) bool { return Compare(e.Entry.Key, last) != 0 })
			if j < 0 {
				j = len(below)
			}
			p.Entries = below[:j]
		}
	}
	p.Older = &logstore.Cursor{Key: p.Entries[len(p.Entries)-1].Entry.Key}
	return p, nil
}

// SearchHistogram counts the scopes' rows in [From, To) as Histogram does.
func (r *Reader) SearchHistogram(ctx context.Context, req logstore.SearchHistogramRequest) (logstore.Histogram, error) {
	rows, err := r.searchRows(ctx, Call{Method: "search-histogram", Caller: req.Caller, Scopes: slices.Clone(req.Scopes)}, req.Filter)
	if err != nil {
		return logstore.Histogram{}, err
	}
	es := make([]logstore.Entry, len(rows))
	for i, e := range rows {
		es[i] = e.Entry
	}
	return count(es, req.From, req.To, req.Buckets), nil
}

// searchRows records the call and returns the scopes' matching rows in D3's order, newest first.
func (r *Reader) searchRows(ctx context.Context, c Call, f logstore.Filter) ([]logstore.SearchEntry, error) {
	r.mu.Lock()
	r.calls = append(r.calls, c)
	var out []logstore.SearchEntry
	for _, sc := range c.Scopes {
		for _, e := range filtered(r.rows[sc.ContainerID], f) {
			out = append(out, logstore.SearchEntry{Scope: sc, Entry: e})
		}
	}
	r.mu.Unlock()
	if r.Hook != nil {
		if err := r.Hook(ctx, c); err != nil {
			return nil, err
		}
	}
	slices.SortStableFunc(out, func(a, b logstore.SearchEntry) int {
		return -cmp.Or(Compare(a.Entry.Key, b.Entry.Key), strings.Compare(a.Scope.HostID, b.Scope.HostID),
			strings.Compare(a.Scope.ContainerID, b.Scope.ContainerID))
	})
	return out, ctx.Err()
}

// Newest is unused by history; it answers the stream's last key.
func (r *Reader) Newest(ctx context.Context, caller string, scope logstore.Scope, stream string) (logstore.Key, bool, error) {
	all, err := r.begin(ctx, Call{Method: "newest", Caller: caller, ContainerID: scope.ContainerID})
	if err != nil {
		return logstore.Key{}, false, err
	}
	for i := len(all) - 1; i >= 0; i-- {
		if all[i].Key.Stream == stream {
			return all[i].Key, true, nil
		}
	}
	return logstore.Key{}, false, nil
}

// State is the fake StateSource: one document per host, or Err for every read.
type State struct {
	Err error
	// Hook, when set, runs first in every read, outside the fake's lock, so reads may overlap; a
	// non-nil error is that read's result. It may block on ctx.
	Hook func(ctx context.Context, host string) error

	mu    sync.Mutex
	docs  map[string]*messagingv1.ArchiveState
	reads int
}

// NewState returns a fake with no document.
func NewState() *State { return &State{docs: map[string]*messagingv1.ArchiveState{}} }

// Put replaces host's document with recs.
func (s *State) Put(host string, recs ...*messagingv1.ArchiveState_ContainerRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.docs[host] = &messagingv1.ArchiveState{SchemaVersion: 1, HostId: host, Containers: recs}
}

// State answers host's document; none is an empty one.
func (s *State) State(ctx context.Context, host string) (*messagingv1.ArchiveState, error) {
	s.mu.Lock()
	s.reads++
	hook := s.Hook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, host); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return nil, s.Err
	}
	if d, ok := s.docs[host]; ok {
		return d, nil
	}
	return &messagingv1.ArchiveState{HostId: host}, nil
}

// Reads returns the reads so far and forgets them.
func (s *State) Reads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.reads
	s.reads = 0
	return n
}

// Container is a record's metadata: compose identity when project is set, else a plain name.
func Container(name, project, service string, number uint32, oneoff bool, created int64) *messagingv1.ArchiveContainer {
	return &messagingv1.ArchiveContainer{Name: name, Image: "img", ComposeProject: project, ComposeService: service,
		ComposeNumber: number, ComposeOneoff: oneoff, CreatedUnixNano: created, StartedUnixNano: created}
}

// Record is one document record.
func Record(id string, c *messagingv1.ArchiveContainer, first, last, removed int64) *messagingv1.ArchiveState_ContainerRecord {
	return &messagingv1.ArchiveState_ContainerRecord{ContainerId: id, Container: c, FirstArchivedUnixNano: first,
		LastArchivedUnixNano: last, RemovedUnixNano: removed}
}
