package logstore

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/asadawan01/frondro/packages/subjects"
)

// MaxSearchScopes bounds one search's container set (invariant 5; spec L1-M9-W22 D21).
const MaxSearchScopes = 500

// Searcher reads many containers' history in one store query (spec L1-M9-W22 D1). It is not part
// of Reader, so no other Reader implementation has to grow it (L1-M9-W21 D19). Each call holds one
// read slot and one LOGSTORE_QUERY_TIMEOUT deadline, as every Reader call does (B24 D8, D16).
//
// The merged order is the key, then Scope.HostID, then Scope.ContainerID, all descending and the
// last two in Go byte order (D3). The store never orders by host_id or container_id: its sort is
// natural, not byte order (§7 F2), so neither may ever join a sort or a string_range here (R11).
type Searcher interface {
	Search(ctx context.Context, req SearchRequest) (SearchPage, error)
	SearchHistogram(ctx context.Context, req SearchHistogramRequest) (Histogram, error)
}

var _ Searcher = (*reader)(nil)

// SearchRequest asks for Limit rows of the Scopes, newest first, strictly below Before.
type SearchRequest struct {
	Caller   string
	Scopes   []Scope // 1–MaxSearchScopes, distinct, each a full Scope
	Filter   Filter
	Limit    int        // 1–1000
	Before   *Cursor    // nil: from the newest row; ContainerID must be "" (D3)
	From, To *time.Time // optional [From, To); From < To when both
}

// SearchEntry is one row and the container it belongs to.
type SearchEntry struct {
	Scope Scope
	Entry Entry
}

// SearchPage is newest first: Key descending, then Scope.HostID, then Scope.ContainerID
// descending, in byte order (D3). Older is a before-cursor with ContainerID "": the key of the
// last entry, or the scan budget's boundary when ScannedOlder. A page never splits the rows of one
// key (D4), so it may exceed Limit by the rest of one such group.
type SearchPage struct {
	Entries      []SearchEntry
	Older        *Cursor
	ReachedStart bool
	ScannedOlder bool
}

// SearchHistogramRequest counts the Scopes' rows in [From, To) into Buckets equal buckets.
type SearchHistogramRequest struct {
	Caller   string
	Scopes   []Scope
	Filter   Filter
	From, To time.Time // required, From < To
	Buckets  int       // 1–200
}

// maxGroupRows bounds one tie group read whole (D4): maxLimit, as a page is.
const maxGroupRows = maxLimit

func checkScopes(caller string, scopes []Scope, f Filter) (map[Scope]bool, error) {
	if caller == "" {
		return nil, invalid("no caller")
	}
	if len(scopes) < 1 || len(scopes) > MaxSearchScopes {
		return nil, invalid("scopes is not 1 to " + strconv.Itoa(MaxSearchScopes))
	}
	set := make(map[Scope]bool, len(scopes))
	for _, s := range scopes {
		switch {
		case subjects.ValidateHostID(s.HostID) != nil:
			return nil, invalid("host_id")
		case !isFullContainerID(s.ContainerID):
			return nil, invalid("container_id is not 64 lowercase hex")
		case set[s]:
			return nil, invalid("a repeated scope")
		}
		set[s] = true
	}
	return set, checkFilter(f)
}

func (req *SearchRequest) validate() (map[Scope]bool, error) {
	set, err := checkScopes(req.Caller, req.Scopes, req.Filter)
	switch {
	case err != nil:
		return nil, err
	case req.Limit < 1 || req.Limit > maxLimit:
		return nil, invalid("limit is not 1 to 1000")
	case req.Before != nil && (!req.Before.valid() || req.Before.ContainerID != ""):
		return nil, invalid("cursor")
	case req.From != nil && !validTime(*req.From), req.To != nil && !validTime(*req.To):
		return nil, invalid("from and to")
	case req.From != nil && req.To != nil && !req.From.Before(*req.To):
		return nil, invalid("from and to")
	}
	return set, nil
}

// beginSearch is begin over a set of streams: their selector, and the members every row is
// checked against.
func (r *reader) beginSearch(ctx context.Context, caller string, set map[Scope]bool, scopes []Scope, f Filter) (*request, func(), error) {
	q, done, err := r.begin(ctx, caller, Scope{}, f)
	if err != nil {
		return nil, nil, err
	}
	q.sel, q.members = scopeSetExpr(scopes), set
	return q, done, nil
}

// Search reads one merged page, newest first (spec L1-M9-W22 §6.5): one walk older from Before
// (or the newest row), bounded by To and floored at From, then D4's tie-group rule.
func (r *reader) Search(ctx context.Context, req SearchRequest) (SearchPage, error) {
	set, err := req.validate()
	if err != nil {
		return SearchPage{}, err
	}
	q, done, err := r.beginSearch(ctx, req.Caller, set, req.Scopes, req.Filter)
	if err != nil {
		return SearchPage{}, err
	}
	defer done()
	if err := q.loadBounds(); err != nil {
		return SearchPage{}, q.fail(err)
	}
	if !q.b.ok {
		return SearchPage{Entries: []SearchEntry{}, ReachedStart: true}, nil
	}
	k := Key{TimeUnixNano: math.MaxInt64, Stream: streamStdout, Ord: OrdMax}
	if req.Before != nil {
		k = req.Before.Key
	}
	if req.To != nil {
		if b := olderBoundary(req.To.UnixNano()); b.compare(k) < 0 {
			k = b
		}
	}
	s := walkSpec{dir: older, k: k, n: req.Limit}
	if req.From != nil {
		s.floor = req.From.UnixNano()
	}
	w, err := q.walk(s)
	if err != nil {
		return SearchPage{}, err
	}
	p := SearchPage{Entries: make([]SearchEntry, len(w.rows))}
	for i, e := range w.rows {
		p.Entries[i] = SearchEntry{Scope: w.scopes[i], Entry: e}
	}
	if n := len(p.Entries); w.more && w.next != nil && n > 0 && w.next.Key == p.Entries[n-1].Entry.Key {
		if p.Entries, err = q.wholeGroups(p.Entries); err != nil {
			return SearchPage{}, err
		}
		p.Older = q.cursor(p.Entries[len(p.Entries)-1].Entry.Key)
	} else {
		var pg Page
		q.olderSide(&pg, w, s)
		p.Older, p.ReachedStart, p.ScannedOlder = pg.Older, pg.ReachedStart, pg.ScannedOlder
	}
	slices.SortStableFunc(p.Entries, func(a, b SearchEntry) int {
		return -cmp.Or(a.Entry.Key.compare(b.Entry.Key), strings.Compare(a.Scope.HostID, b.Scope.HostID),
			strings.Compare(a.Scope.ContainerID, b.Scope.ContainerID))
	})
	return p, nil
}

// wholeGroups applies D4 to a page whose limit cut through the rows of its last key: with other
// keys on the page, that trailing group is dropped for the next page; a page that is one group
// is completed by one exact-key query, at most maxGroupRows rows and maxPageBytes of _msg.
func (q *request) wholeGroups(es []SearchEntry) ([]SearchEntry, error) {
	last := es[len(es)-1].Entry.Key
	if i := slices.IndexFunc(es, func(e SearchEntry) bool { return e.Entry.Key == last }); i > 0 {
		return es[:i], nil
	}
	var group []SearchEntry
	bytes := 0
	err := q.query(groupQuery(q.sel, q.filter, last, maxGroupRows+1), func(m map[string]string) error {
		e, err := parseEntry(m)
		if err != nil {
			return err
		}
		sc, err := q.member(m)
		if err != nil {
			return err
		}
		if e.Key != last {
			return malformed("tie group key")
		}
		if bytes += len(e.Message); len(group) == maxGroupRows || bytes > maxPageBytes {
			return fmt.Errorf("%w: query: a tie group over %d rows or %d bytes", ErrUnavailable, maxGroupRows, maxPageBytes)
		}
		group = append(group, SearchEntry{Scope: sc, Entry: e})
		return nil
	})
	if err != nil {
		return nil, q.fail(err)
	}
	if len(group) < len(es) {
		return nil, malformed("tie group")
	}
	return group, nil
}

// SearchHistogram is Histogram over the Scopes' selector (spec L1-M9-W22 §6.5): the same probe,
// budget and ScannedTo, whose cursor carries c "".
func (r *reader) SearchHistogram(ctx context.Context, req SearchHistogramRequest) (Histogram, error) {
	set, err := checkScopes(req.Caller, req.Scopes, req.Filter)
	if err != nil {
		return Histogram{}, err
	}
	if err := checkHistogram(req.From, req.To, req.Buckets); err != nil {
		return Histogram{}, err
	}
	q, done, err := r.beginSearch(ctx, req.Caller, set, req.Scopes, req.Filter)
	if err != nil {
		return Histogram{}, err
	}
	defer done()
	return q.histogram(req.From, req.To, req.Buckets)
}
