package history

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

// Cross-container search (spec L1-M9-W22 §6.4): the targets are every archive record of the
// viewable hosts that passes the selectors and the per-record authorization cut (D6, D7), read in
// one logstore.Searcher call (D1). One host's failed state read leaves it out and never fails
// another host's results (D9; invariant 9).

// maxParallelStateReads bounds one search's concurrent state reads (invariant 5; D21).
const maxParallelStateReads = 16

// SearchRequest selects targets across hosts. Every non-empty list narrows (AND across lists, OR
// within one); Hosts is the registered set the caller resolved (D7).
type SearchRequest struct {
	Hosts                       []string
	Containers, Names, Services []string
	Filter                      logstore.Filter
	Limit                       int              // 1–1000
	Before                      *logstore.Cursor // ContainerID "" (D3)
	From, To                    *time.Time       // [From, To), optional
}

// SearchHistogramRequest counts the same selection; nil bounds take D11's defaults.
type SearchHistogramRequest struct {
	Hosts                       []string
	Containers, Names, Services []string
	Filter                      logstore.Filter
	From, To                    *time.Time
	Buckets                     int
}

// SearchLine is one row of one host's container.
type SearchLine struct {
	HostID string
	Line
}

// HostRecord is one host's archive record.
type HostRecord struct {
	HostID string
	Record
}

// HostFailure is a viewable host left out of the search: Err wraps ErrStateUnavailable or is
// ErrNotArchived.
type HostFailure struct {
	HostID string
	Err    error
}

// SearchPage is one merged page, newest first (D3).
type SearchPage struct {
	Lines        []SearchLine
	Older        *logstore.Cursor // nil iff ReachedStart
	ReachedStart bool
	ScannedTo    *time.Time
	Records      []HostRecord // of Lines' containers, by HostID then ID
	Searched     int
	NotSearched  int
	Unsearched   []HostFailure
}

// SearchHistogram is the selection's counts.
type SearchHistogram struct {
	Histogram
	Searched, NotSearched int
	Unsearched            []HostFailure
}

// selectors narrow a host's records (D7): an id exactly, a name with one leading "/" ignored on
// both sides, a compose service exactly.
type selectors struct{ containers, names, services []string }

func (sel selectors) match(r Record) bool {
	name := strings.TrimPrefix(r.Container.GetName(), "/")
	return (len(sel.containers) == 0 || slices.Contains(sel.containers, r.ID)) &&
		(len(sel.names) == 0 || slices.ContainsFunc(sel.names, func(n string) bool { return strings.TrimPrefix(n, "/") == name })) &&
		(len(sel.services) == 0 || slices.Contains(sel.services, r.Container.GetComposeService()))
}

type target struct {
	host string
	rec  Record
}

// selection is one request's resolved targets, newest LastArchived first and capped.
type selection struct {
	targets     []target
	notSearched int
	unsearched  []HostFailure
}

func (sel selection) scopes() []logstore.Scope {
	out := make([]logstore.Scope, len(sel.targets))
	for i, t := range sel.targets {
		out[i] = logstore.Scope{HostID: t.host, ContainerID: t.rec.ID}
	}
	return out
}

// hostRead is one host's worker result: its selected, viewable records, whether its document held
// any record at all, or its error.
type hostRead struct {
	recs []Record
	any  bool
	err  error
}

// resolveSearch cuts the hosts by CanViewHost, reads the viewable hosts' states in parallel, and applies
// D9's rule: a failed or empty host is unsearched; no viewable host with a record fails the request
// with ErrStateUnavailable when a read failed, else ErrNotArchived.
func (s *Service) resolveSearch(ctx context.Context, u auth.User, hostIDs []string, sel selectors) (selection, error) {
	if s.searcher == nil {
		return selection{}, fmt.Errorf("%w: no searcher", ErrInvalidConfig)
	}
	var viewable []string
	for _, h := range hostIDs {
		ok, err := s.authorizer.CanViewHost(ctx, u, h)
		if err != nil {
			return selection{}, fmt.Errorf("%w: host %s: %w", ErrAuthz, h, err)
		}
		if ok {
			viewable = append(viewable, h)
		}
	}
	reads := s.readHosts(ctx, u, viewable, sel)
	if err := ctx.Err(); err != nil {
		return selection{}, err
	}
	for _, r := range reads {
		if errors.Is(r.err, ErrAuthz) {
			return selection{}, r.err
		}
	}
	var out selection
	var failed error
	recorded := false
	for i, h := range viewable {
		r := reads[i]
		switch {
		case r.err != nil:
			out.unsearched = append(out.unsearched, HostFailure{HostID: h, Err: r.err})
			failed = cmp.Or(failed, r.err)
		case !r.any:
			out.unsearched = append(out.unsearched, HostFailure{HostID: h, Err: ErrNotArchived})
		default:
			recorded = true
			for _, rec := range r.recs {
				out.targets = append(out.targets, target{host: h, rec: rec})
			}
		}
	}
	switch {
	case len(viewable) > 0 && !recorded && failed != nil:
		return selection{}, failed
	case len(viewable) > 0 && !recorded:
		return selection{}, ErrNotArchived
	}
	slices.SortFunc(out.targets, func(a, b target) int {
		return cmp.Or(cmp.Compare(b.rec.LastArchived, a.rec.LastArchived), strings.Compare(a.host, b.host), strings.Compare(a.rec.ID, b.rec.ID))
	})
	if n := len(out.targets); n > logstore.MaxSearchScopes {
		out.targets, out.notSearched = out.targets[:logstore.MaxSearchScopes], n-logstore.MaxSearchScopes
	}
	return out, nil
}

// readHosts reads each host's state on this call's own workers, at most maxParallelStateReads at
// once, and returns after every worker has finished, indexed like hosts. Nothing is shared between
// hosts, so a slow or failing host holds back no other host's read (invariant 9).
func (s *Service) readHosts(ctx context.Context, u auth.User, hosts []string, sel selectors) []hostRead {
	out := make([]hostRead, len(hosts))
	if len(hosts) == 0 {
		return out
	}
	slots := make(chan struct{}, min(len(hosts), maxParallelStateReads))
	var wg sync.WaitGroup
	for i, h := range hosts {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			out[i] = s.readHost(ctx, u, h, sel)
		})
	}
	wg.Wait()
	return out
}

func (s *Service) readHost(ctx context.Context, u auth.User, host string, sel selectors) hostRead {
	st, err := s.state.State(ctx, host)
	if err != nil {
		if !errors.Is(err, ErrStateUnavailable) {
			err = fmt.Errorf("%w: %w", ErrStateUnavailable, err)
		}
		return hostRead{err: err}
	}
	recs := records(st)
	out := hostRead{any: len(recs) > 0}
	for _, r := range recs {
		if !sel.match(r) {
			continue
		}
		ok, err := s.canView(ctx, u, host, r.ID)
		if err != nil {
			return hostRead{err: err}
		}
		if ok {
			out.recs = append(out.recs, r)
		}
	}
	return out
}

// Search reads one merged page of the selection in one Searcher call, as u (spec §6.4).
func (s *Service) Search(ctx context.Context, u auth.User, req SearchRequest) (SearchPage, error) {
	sel, err := s.resolveSearch(ctx, u, req.Hosts, selectors{req.Containers, req.Names, req.Services})
	if err != nil {
		return SearchPage{}, err
	}
	p := SearchPage{Lines: []SearchLine{}, Records: []HostRecord{}, Searched: len(sel.targets), NotSearched: sel.notSearched, Unsearched: sel.unsearched}
	if len(sel.targets) == 0 {
		p.ReachedStart = true
		return p, nil
	}
	r, err := s.searcher.Search(ctx, logstore.SearchRequest{Caller: u.Username, Scopes: sel.scopes(), Filter: req.Filter, Limit: req.Limit,
		Before: req.Before, From: req.From, To: req.To})
	if err != nil {
		return SearchPage{}, err
	}
	byScope := make(map[logstore.Scope]Record, len(sel.targets))
	for _, t := range sel.targets {
		byScope[logstore.Scope{HostID: t.host, ContainerID: t.rec.ID}] = t.rec
	}
	seen := map[logstore.Scope]bool{}
	for _, e := range r.Entries {
		p.Lines = append(p.Lines, SearchLine{HostID: e.Scope.HostID, Line: Line{ContainerID: e.Scope.ContainerID, Entry: e.Entry}})
		if !seen[e.Scope] {
			seen[e.Scope] = true
			p.Records = append(p.Records, HostRecord{HostID: e.Scope.HostID, Record: byScope[e.Scope]})
		}
	}
	slices.SortFunc(p.Records, func(a, b HostRecord) int {
		return cmp.Or(strings.Compare(a.HostID, b.HostID), strings.Compare(a.ID, b.ID))
	})
	p.Older, p.ReachedStart = r.Older, r.ReachedStart
	if r.ScannedOlder && r.Older != nil {
		p.ScannedTo = scannedAt(r.Older)
	}
	return p, nil
}

// SearchHistogram counts the selection over D11's window in one Searcher call, as u. With no
// target it makes no call and answers empty buckets.
func (s *Service) SearchHistogram(ctx context.Context, u auth.User, req SearchHistogramRequest) (SearchHistogram, error) {
	sel, err := s.resolveSearch(ctx, u, req.Hosts, selectors{req.Containers, req.Names, req.Services})
	if err != nil {
		return SearchHistogram{}, err
	}
	from, to, err := s.searchWindow(sel.targets, req.From, req.To)
	if err != nil {
		return SearchHistogram{}, err
	}
	out := SearchHistogram{Histogram: Histogram{From: from, To: to, Buckets: []logstore.Bucket{}}, Searched: len(sel.targets),
		NotSearched: sel.notSearched, Unsearched: sel.unsearched}
	if len(sel.targets) == 0 {
		return out, nil
	}
	h, err := s.searcher.SearchHistogram(ctx, logstore.SearchHistogramRequest{Caller: u.Username, Scopes: sel.scopes(), Filter: req.Filter,
		From: from, To: to, Buckets: req.Buckets})
	if err != nil {
		return SearchHistogram{}, err
	}
	out.Step, out.Buckets, out.Total = h.Step, h.Buckets, h.Total
	if h.ScannedTo != nil {
		out.ScannedTo = scannedAt(h.ScannedTo)
	}
	return out, nil
}

// searchWindow is D11: from is the earliest FirstArchived among the targets, to is max(the latest
// LastArchived + 1 ns, now); with no target, now − 24 h and now. An effective from that is not
// before to is ErrInvalidRange.
func (s *Service) searchWindow(ts []target, from, to *time.Time) (time.Time, time.Time, error) {
	now := s.now().UTC()
	f, t := now.Add(-24*time.Hour), now
	if len(ts) > 0 {
		earliest, latest := int64(math.MaxInt64), int64(0)
		for _, tg := range ts {
			earliest, latest = min(earliest, tg.rec.FirstArchived), max(latest, tg.rec.LastArchived)
		}
		f = time.Unix(0, max(0, earliest)).UTC()
		if latest < math.MaxInt64 {
			latest++
		}
		if last := time.Unix(0, latest).UTC(); last.After(t) {
			t = last
		}
	}
	if from != nil {
		f = *from
	}
	if to != nil {
		t = *to
	}
	if !f.Before(t) {
		return time.Time{}, time.Time{}, ErrInvalidRange
	}
	return f, t, nil
}
