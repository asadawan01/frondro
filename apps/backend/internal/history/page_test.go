package history

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const host = "host_01"

var user = auth.User{Username: "alice"}

// authorizer allows every view except deny's ids, host or container; an id in errs fails.
type authorizer struct {
	mu   sync.Mutex
	deny map[string]bool
	errs map[string]error
}

func (a *authorizer) CanViewHost(_ context.Context, _ auth.User, host string) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return !a.deny[host], a.errs[host]
}

func (a *authorizer) CanViewContainer(_ context.Context, _ auth.User, _, id string) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return !a.deny[id], a.errs[id]
}

func (a *authorizer) CanAdminister(context.Context, auth.User) (bool, error) { return false, nil }

type fixture struct {
	svc    *Service
	reader *historytest.Reader
	state  *historytest.State
	authz  *authorizer
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{reader: historytest.NewReader(), state: historytest.NewState(), authz: &authorizer{deny: map[string]bool{}, errs: map[string]error{}}}
	svc, err := New(Config{Reader: f.reader, State: f.state, Authorizer: f.authz, QueryTimeout: 10 * time.Second, ExportMaxLines: 1000})
	if err != nil {
		t.Fatal(err)
	}
	f.svc = svc
	return f
}

// chainOf stores n compose members of one service, C0 the newest: Ci is created at 10_000·(n−i)
// and holds rows stdout ords 0..rows-1 at created+1…; extra records join the document as given.
func (f *fixture) chainOf(n, rows int, extra ...*messagingv1.ArchiveState_ContainerRecord) {
	recs := slices.Clone(extra)
	for i := range n {
		created := int64(10_000 * (n - i))
		for j := range rows {
			f.reader.Add(cid(i), logstore.Entry{Key: logstore.Key{TimeUnixNano: created + 1 + int64(j), Stream: "stdout", Ord: logstore.OrdOf(uint32(j), 0)},
				Message: fmt.Sprintf("C%d row %d", i, j)})
		}
		recs = append(recs, historytest.Record(cid(i), historytest.Container("web", "p", "web", 1, false, created), created+1, created+int64(rows), 0))
	}
	f.state.Put(host, recs...)
}

func q(chain bool) Query { return Query{HostID: host, ContainerID: cid(0), Chain: chain} }

func end(i int) *logstore.Cursor { c := endCursor(cid(i)); return &c }

// shape renders a page's items as "Ci:ord" for a line and "D(i)" for a divider.
func shape(p Page) []string {
	var out []string
	for _, it := range p.Items {
		if it.Divider != nil {
			out = append(out, fmt.Sprintf("D(%d)", num(it.Divider.Older.ID)))
		} else {
			out = append(out, fmt.Sprintf("C%d:%d", num(it.Line.ContainerID), it.Line.Entry.Key.Ordinal()))
		}
	}
	return out
}

func scopes(calls []historytest.Call) []string {
	var out []string
	for _, c := range calls {
		s := fmt.Sprintf("%s C%d", c.Method, num(c.ContainerID))
		if c.Page.At != nil && c.Page.At.UnixNano() == 0 && c.Page.Limit == 1 {
			s = fmt.Sprintf("probe C%d", num(c.ContainerID))
		}
		out = append(out, s)
	}
	return out
}

// T5 (D6; AC2) — startReason comes from evidence only: an oldest stored row newer than
// first_archived, or a record with no row, is retention and stops the chain although a predecessor
// links; no candidate is container-start, as is chain=false at C0's start; the probe runs only when
// the page is filtered or holds none of the member's oldest row.
func TestStartReasons(t *testing.T) {
	check := func(name string, p Page, err error, reason StartReason, calls []string, got []historytest.Call) {
		t.Helper()
		if err != nil || !p.ReachedStart || p.StartReason != reason || p.Older != nil || !slices.Equal(scopes(got), calls) {
			t.Errorf("%s: err %v, reachedStart %v %q older %v after %v; want %q after %v", name, err, p.ReachedStart, p.StartReason, p.Older, scopes(got), reason, calls)
		}
	}
	f := newFixture(t)
	f.chainOf(2, 3)
	// C0's record says its archive began at 1 ns before its oldest stored row: the store dropped it.
	f.state.Put(host, historytest.Record(cid(0), historytest.Container("web", "p", "web", 1, false, 20_000), 20_000, 20_003, 0),
		historytest.Record(cid(1), historytest.Container("web", "p", "web", 1, false, 10_000), 10_001, 10_003, 0))
	p, err := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 10, Before: end(0)})
	check("retention", p, err, ReasonRetention, []string{"page C0"}, f.reader.Calls())

	f = newFixture(t)
	f.state.Put(host, historytest.Record(cid(0), historytest.Container("web", "p", "web", 1, false, 20_000), 20_001, 20_003, 0),
		historytest.Record(cid(1), historytest.Container("web", "p", "web", 1, false, 10_000), 10_001, 10_003, 0))
	p, err = f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 10, Before: end(0)})
	check("no_rows", p, err, ReasonRetention, []string{"page C0", "probe C0"}, f.reader.Calls())

	f = newFixture(t)
	f.chainOf(2, 3)
	p, err = f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 10, Before: end(0)})
	check("container_start", p, err, ReasonContainerStart, []string{"page C0", "page C1"}, f.reader.Calls())
	if want := []string{"C1:0", "C1:1", "C1:2", "D(1)", "C0:0", "C0:1", "C0:2"}; !slices.Equal(shape(p), want) {
		t.Errorf("container_start: items %v, want %v", shape(p), want)
	}
	p, err = f.svc.Page(t.Context(), user, PageRequest{Query: q(false), Limit: 10, Before: end(0)})
	check("chain_false", p, err, ReasonContainerStart, []string{"page C0"}, f.reader.Calls())
	filtered := q(true)
	filtered.Filter.Q = "row 2"
	p, err = f.svc.Page(t.Context(), user, PageRequest{Query: filtered, Limit: 10, Before: end(0)})
	check("filtered", p, err, ReasonContainerStart, []string{"page C0", "probe C0", "page C1", "probe C1"}, f.reader.Calls())
	if want := []string{"C1:2", "D(1)", "C0:2"}; !slices.Equal(shape(p), want) {
		t.Errorf("filtered: items %v, want %v", shape(p), want)
	}
}

// T6 (D8; AC3) — a cursor's c picks its block: "" is the path container and a member its own; an
// archived non-member, a predecessor under chain=false and a member cut by authz are
// ErrCursorScope with no Reader call. Every call carries the session user as the pool's caller.
func TestCursorScope(t *testing.T) {
	f := newFixture(t)
	f.chainOf(2, 3, historytest.Record(cid(9), historytest.Container("db", "p", "db", 1, false, 5_000), 5_001, 5_002, 0))
	at := func(c logstore.Cursor) *logstore.Cursor { return &c }
	for _, r := range []struct {
		name   string
		query  Query
		cursor *logstore.Cursor
		deny   string
		first  string // the first call's scope, or "" for ErrCursorScope
	}{
		{"path", q(true), at(logstore.Cursor{Key: end(0).Key}), "", "page C0"},
		{"member", q(true), end(1), "", "page C1"},
		{"non_member", q(true), end(9), "", ""},
		{"chain_false", q(false), end(1), "", ""},
		{"denied_member", q(true), end(1), cid(1), ""},
	} {
		f.authz.deny = map[string]bool{r.deny: true}
		_, err := f.svc.Page(t.Context(), user, PageRequest{Query: r.query, Limit: 2, Before: r.cursor})
		calls := f.reader.Calls()
		switch {
		case r.first == "" && (!errors.Is(err, ErrCursorScope) || len(calls) != 0):
			t.Errorf("%s: err %v after calls %v, want ErrCursorScope and no call", r.name, err, scopes(calls))
		case r.first != "" && (err != nil || len(calls) == 0 || scopes(calls)[0] != r.first || calls[0].Caller != user.Username):
			t.Errorf("%s: err %v after calls %v, want %q first, by %q", r.name, err, calls, r.first, user.Username)
		}
	}
}

// T7 (D9; AC3) — the authorization cut: a denied member ends the chain at the one before it with
// container-start and is never read; a denied candidate is omitted; an authorizer error is ErrAuthz.
func TestAuthzCut(t *testing.T) {
	f := newFixture(t)
	f.chainOf(3, 2)
	f.authz.deny = map[string]bool{cid(1): true}
	p, err := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 10, Before: end(0)})
	calls := f.reader.Calls()
	if err != nil || !p.ReachedStart || p.StartReason != ReasonContainerStart || slices.ContainsFunc(calls, func(c historytest.Call) bool { return c.ContainerID != cid(0) }) {
		t.Errorf("denied C1: err %v, reachedStart %v %q, calls %v; want container-start and only C0 read", err, p.ReachedStart, p.StartReason, scopes(calls))
	}

	// Two immediate candidates of C0 (they overlap): deny one, and the other is listed alone.
	f = newFixture(t)
	f.state.Put(host, historytest.Record(cid(0), historytest.Container("web", "p", "web", 1, false, 300), 301, 400, 0),
		historytest.Record(cid(1), historytest.Container("web", "p", "web", 1, false, 200), 201, 280, 0),
		historytest.Record(cid(2), historytest.Container("web", "p", "web", 1, false, 100), 101, 250, 0))
	f.reader.Add(cid(0), logstore.Entry{Key: logstore.Key{TimeUnixNano: 301, Stream: "stdout"}, Message: "C0 row 0"})
	f.authz.deny = map[string]bool{cid(1): true}
	p, err = f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 10, Before: end(0)})
	if err != nil || p.StartReason != ReasonAmbiguous || len(p.Candidates) != 1 || p.Candidates[0].ID != cid(2) {
		t.Errorf("denied candidate: err %v, %q, candidates %v; want ambiguous-predecessor listing only C2", err, p.StartReason, p.Candidates)
	}
	f.authz.errs = map[string]error{cid(2): errors.New("policy down")}
	if _, err := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 10, Before: end(0)}); !errors.Is(err, ErrAuthz) {
		t.Errorf("authorizer error: %v, want ErrAuthz", err)
	}
}

// T8 (D12; AC3) — at most maxReaderCalls Reader calls per request: six one-row members read before
// C0's end with limit 10 make 4 calls, a divider per crossing visited and older = endCursor of the
// next member; with less than QueryTimeout left after the first call, exactly one call runs.
func TestCallBound(t *testing.T) {
	f := newFixture(t)
	f.chainOf(6, 1)
	p, err := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 10, Before: end(0)})
	want := []string{"D(4)", "C3:0", "D(3)", "C2:0", "D(2)", "C1:0", "D(1)", "C0:0"}
	if calls := f.reader.Calls(); err != nil || len(calls) != maxReaderCalls || !slices.Equal(shape(p), want) || p.Older == nil || *p.Older != *end(4) || p.ReachedStart {
		t.Errorf("six members: err %v, %d calls, items %v, older %v; want %d calls, %v, older endCursor(C4)", err, len(calls), shape(p), p.Older, maxReaderCalls, want)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second) // below the 10 s QueryTimeout
	defer cancel()
	p, err = f.svc.Page(ctx, user, PageRequest{Query: q(true), Limit: 10, Before: end(0)})
	if calls := f.reader.Calls(); err != nil || len(calls) != 1 || p.Older == nil || *p.Older != *end(1) || !slices.Equal(shape(p), []string{"D(1)", "C0:0"}) {
		t.Errorf("short budget: err %v, %d calls, items %v, older %v; want 1 call, [D(1) C0:0], older endCursor(C1)", err, len(calls), shape(p), p.Older)
	}
}

// T1 of L1-M9-B27 (D4; AC2) — Until and Since across C1 ← C0 with a gap between: Until inside C0 is C0's
// rows ≤ T with older continuing; Until in the gap starts in C1's newest rows; Since inside C1 walks forward
// across exactly one divider into C0; Until at MaxInt64 is the newest page; Since at 0 is ErrInvalidRange
// before any read.
func TestUntilSince(t *testing.T) {
	f := newFixture(t)
	f.chainOf(2, 3) // C1 rows at 10_001…10_003, C0 rows at 20_001…20_003
	at := func(ns int64) *time.Time { v := time.Unix(0, ns); return &v }
	for _, r := range []struct {
		name string
		req  PageRequest
		want []string
	}{
		{"until_inside_C0", PageRequest{Limit: 1, Until: at(20_002)}, []string{"C0:1"}},
		{"until_in_the_gap", PageRequest{Limit: 2, Until: at(15_000)}, []string{"C1:1", "C1:2", "D(1)"}},
		{"since_inside_C1", PageRequest{Limit: 10, Since: at(10_002)}, []string{"C1:1", "C1:2", "D(1)", "C0:0", "C0:1", "C0:2"}},
	} {
		r.req.Query = q(true)
		p, err := f.svc.Page(t.Context(), user, r.req)
		f.reader.Calls()
		if err != nil || !slices.Equal(shape(p), r.want) {
			t.Errorf("%s: err %v, items %v; want %v", r.name, err, shape(p), r.want)
		}
		if r.name == "until_inside_C0" && (p.Older == nil || p.Older.ContainerID != cid(0) || p.Older.TimeUnixNano != 20_002) {
			t.Errorf("%s: older %v; want a cursor at C0's row 1 that continues older", r.name, p.Older)
		}
	}
	newest, err := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 2, Before: &logstore.Cursor{Key: endCursor("").Key}})
	until, err2 := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 2, Until: at(math.MaxInt64)})
	if err != nil || err2 != nil || fmt.Sprint(shape(until), until.Older, until.Newer) != fmt.Sprint(shape(newest), newest.Older, newest.Newer) {
		t.Errorf("until MaxInt64: %v %v %v (%v); want the newest page %v %v %v", shape(until), until.Older, until.Newer, err2, shape(newest), newest.Older, newest.Newer)
	}
	f.reader.Calls()
	f.state.Reads()
	if _, err := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 2, Since: at(0)}); !errors.Is(err, ErrInvalidRange) ||
		len(f.reader.Calls()) != 0 || f.state.Reads() != 0 {
		t.Errorf("since 0: %v; want ErrInvalidRange with no state read and no Reader call", err)
	}
}

// T9 (§6.4; AC2, AC3) — around never hops: in a middle member with few rows it has a divider at
// both ends, older = endCursor(C2) and newer = startCursor(C0); at T in the gap between two members
// reads the newer one.
func TestAroundAndAtEdges(t *testing.T) {
	f := newFixture(t)
	f.chainOf(3, 2)
	mid := logstore.Cursor{Key: logstore.Key{TimeUnixNano: 20_002, Stream: "stdout"}, ContainerID: cid(1)}
	p, err := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 10, Around: &mid})
	start0 := startCursor(cid(0))
	if calls := f.reader.Calls(); err != nil || len(calls) != 1 || !slices.Equal(shape(p), []string{"D(2)", "C1:0", "C1:1", "D(1)"}) ||
		p.Older == nil || *p.Older != *end(2) || p.Newer == nil || *p.Newer != start0 {
		t.Errorf("around in C1: err %v, %d calls, items %v, older %v, newer %v; want one call, [D(2) C1:0 C1:1 D(1)], endCursor(C2), startCursor(C0)",
			err, len(calls), shape(p), p.Older, p.Newer)
	}
	gap := time.Unix(0, 25_000) // after C1's last line (20_002), before C0's first (30_001)
	if _, err := f.svc.Page(t.Context(), user, PageRequest{Query: q(true), Limit: 2, At: &gap}); err != nil {
		t.Fatal(err)
	}
	if calls := f.reader.Calls(); len(calls) == 0 || calls[0].ContainerID != cid(0) {
		t.Errorf("at the gap: calls %v, want C0 first", scopes(calls))
	}
}
