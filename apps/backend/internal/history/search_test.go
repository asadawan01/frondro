package history

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const hostA, hostB, hostC = "host_a", "host_b", "host_c"

// searchFixture puts on host A a live "/web" (cid 1, service web) and "api" (cid 2, service api),
// and on host B a removed "/web" (cid 3, service web), each with one row; hostsRead records every
// state read's host.
func searchFixture(t *testing.T) (*fixture, func() []string) {
	t.Helper()
	f := newFixture(t)
	f.state.Put(hostA, historytest.Record(cid(1), historytest.Container("/web", "p", "web", 1, false, 100), 101, 300, 0),
		historytest.Record(cid(2), historytest.Container("api", "p", "api", 1, false, 100), 101, 200, 0))
	f.state.Put(hostB, historytest.Record(cid(3), historytest.Container("/web", "p", "web", 1, false, 100), 101, 250, 260))
	for n := 1; n <= 3; n++ {
		f.reader.Add(cid(n), logstore.Entry{Key: logstore.Key{TimeUnixNano: int64(100 + n), Stream: "stdout"}, Message: fmt.Sprintf("row %d", n)})
	}
	var mu sync.Mutex
	var read []string
	f.state.Hook = func(_ context.Context, host string) error {
		mu.Lock()
		defer mu.Unlock()
		read = append(read, host)
		return nil
	}
	return f, func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := slices.Sorted(slices.Values(read))
		read = nil
		return out
	}
}

// searched is the one search call's scopes as "host/n", or nil when no call was made.
func searched(t *testing.T, calls []historytest.Call) []string {
	t.Helper()
	if len(calls) == 0 {
		return nil
	}
	if len(calls) != 1 || calls[0].Method != "search" {
		t.Fatalf("calls %+v, want one search", calls)
	}
	out := []string{}
	for _, s := range calls[0].Scopes {
		out = append(out, fmt.Sprintf("%s/%d", s.HostID, num(s.ContainerID)))
	}
	return out
}

func searchReq(hosts ...string) SearchRequest { return SearchRequest{Hosts: hosts, Limit: 100} }

// H1a (D5, D7; AC3) — names match with a leading "/" ignored and take removed records too; keys AND
// together, so a name and a service no record has select nothing and make no Searcher call; an
// id selects exactly its record.
func TestSearchSelectors(t *testing.T) {
	f, _ := searchFixture(t)
	req := searchReq(hostA, hostB)
	req.Names = []string{"web"}
	p, err := f.svc.Search(t.Context(), user, req)
	if got := searched(t, f.reader.Calls()); err != nil || !slices.Equal(got, []string{"host_a/1", "host_b/3"}) || len(p.Lines) != 2 || len(p.Records) != 2 {
		t.Errorf("names=web: scopes %v, %d lines, %d records, err %v; want host_a/1 and the removed host_b/3", got, len(p.Lines), len(p.Records), err)
	}
	req.Services = []string{"api"}
	p, err = f.svc.Search(t.Context(), user, req)
	if got := searched(t, f.reader.Calls()); err != nil || got != nil || !p.ReachedStart || len(p.Lines) != 0 || p.Searched != 0 {
		t.Errorf("names=web&services=api: scopes %v, page %+v, err %v; want no call and an empty, reached page", got, p, err)
	}
	req = searchReq(hostA, hostB)
	req.Containers = []string{cid(2)}
	if _, err = f.svc.Search(t.Context(), user, req); err != nil || !slices.Equal(searched(t, f.reader.Calls()), []string{"host_a/2"}) {
		t.Errorf("containers=cid2: err %v; want exactly host_a/2", err)
	}
}

// H1b (D6; AC3) — a host CanViewHost refuses is never read and contributes no scope, a refused
// record is silently absent, and an authorizer error fails the request with ErrAuthz before any
// Searcher call.
func TestSearchAuthorizationCut(t *testing.T) {
	f, reads := searchFixture(t)
	f.authz.deny[hostB] = true
	if _, err := f.svc.Search(t.Context(), user, searchReq(hostA, hostB)); err != nil ||
		!slices.Equal(reads(), []string{hostA}) || !slices.Equal(searched(t, f.reader.Calls()), []string{"host_a/1", "host_a/2"}) {
		t.Errorf("denied host: err %v; want only host_a read and searched", err)
	}
	f.authz.deny[hostB], f.authz.deny[cid(1)] = false, true
	if _, err := f.svc.Search(t.Context(), user, searchReq(hostA, hostB)); err != nil ||
		!slices.Equal(searched(t, f.reader.Calls()), []string{"host_b/3", "host_a/2"}) {
		t.Errorf("denied record: err %v; want host_a/1 absent", err)
	}
	f.authz.errs[cid(2)] = errors.New("policy store down")
	if _, err := f.svc.Search(t.Context(), user, searchReq(hostA, hostB)); !errors.Is(err, ErrAuthz) || len(f.reader.Calls()) != 0 {
		t.Errorf("authorizer error: %v; want ErrAuthz and no Searcher call", err)
	}
}

// H1c (D21; AC3, invariant 5) — 501 matching records: the Searcher gets the 500 newest by
// LastArchived and the overflow is counted, never silently dropped.
func TestSearchCapsTargets(t *testing.T) {
	f := newFixture(t)
	var recs []*messagingv1.ArchiveState_ContainerRecord
	for i := range logstore.MaxSearchScopes + 1 {
		recs = append(recs, historytest.Record(cid(i), historytest.Container("web", "", "", 0, false, 1), 1, int64(10+i), 0))
	}
	f.state.Put(hostA, recs...)
	p, err := f.svc.Search(t.Context(), user, searchReq(hostA))
	got := searched(t, f.reader.Calls())
	if err != nil || len(got) != logstore.MaxSearchScopes || slices.Contains(got, "host_a/0") || got[0] != fmt.Sprintf("host_a/%d", logstore.MaxSearchScopes) ||
		p.Searched != logstore.MaxSearchScopes || p.NotSearched != 1 {
		t.Errorf("%d scopes (first %v), searched %d, notSearched %d, err %v; want the 500 newest, 500 and 1", len(got), got[:min(1, len(got))], p.Searched, p.NotSearched, err)
	}
}

// H2a (D9; AC4, invariant 9) — a host whose state read fails and a host with no record are
// unsearched while the rest are searched; with no host holding a record, the request fails 503-
// style when a read failed and 404-style otherwise.
func TestSearchDegradedHosts(t *testing.T) {
	f, _ := searchFixture(t)
	f.state.Put(hostC)
	failB := func(_ context.Context, host string) error {
		if host == hostB {
			return fmt.Errorf("%w: direct get timed out", ErrStateUnavailable)
		}
		return nil
	}
	f.state.Hook = failB
	p, err := f.svc.Search(t.Context(), user, searchReq(hostA, hostB, hostC))
	if err != nil || len(p.Lines) != 2 || len(p.Unsearched) != 2 || p.Unsearched[0].HostID != hostB || !errors.Is(p.Unsearched[0].Err, ErrStateUnavailable) ||
		p.Unsearched[1].HostID != hostC || !errors.Is(p.Unsearched[1].Err, ErrNotArchived) {
		t.Fatalf("page %+v, err %v; want host_a's 2 lines, host_b unavailable then host_c not archived", p, err)
	}
	f.state.Put(hostA)
	if _, err := f.svc.Search(t.Context(), user, searchReq(hostA, hostB, hostC)); !errors.Is(err, ErrStateUnavailable) {
		t.Errorf("no record anywhere, host_b failed: %v; want ErrStateUnavailable", err)
	}
	f.state.Hook = nil
	f.state.Put(hostB)
	if _, err := f.svc.SearchHistogram(t.Context(), user, SearchHistogramRequest{Hosts: []string{hostA, hostB, hostC}, Buckets: 10}); !errors.Is(err, ErrNotArchived) {
		t.Errorf("no record anywhere, none failed: %v; want ErrNotArchived", err)
	}
	if calls := f.reader.Calls(); len(calls) != 1 {
		t.Errorf("%d Searcher calls, want only the first request's", len(calls))
	}
}

// H2b (invariant 9; AC4) — state reads run in parallel: host_b, read first, waits for host_a's read
// to start, which a sequential resolver would never reach before host_b's deadline.
func TestSearchReadsHostsInParallel(t *testing.T) {
	f, _ := searchFixture(t)
	aStarted := make(chan struct{})
	f.state.Hook = func(ctx context.Context, host string) error {
		if host == hostA {
			close(aStarted)
			return nil
		}
		select {
		case <-aStarted:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	p, err := f.svc.Search(ctx, user, searchReq(hostB, hostA))
	if got := searched(t, f.reader.Calls()); err != nil || len(p.Unsearched) != 0 || !slices.Equal(got, []string{"host_a/1", "host_b/3", "host_a/2"}) {
		t.Errorf("scopes %v, unsearched %+v, err %v; want both hosts searched", got, p.Unsearched, err)
	}
}
