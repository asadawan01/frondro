//go:build integration

package logstore

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
)

// The search seed (spec L1-M9-W22 §10 LS1): C1 under hosts a and b with identical rows (the
// multihost duplicate, so each C1 key is a two-row tie group), C2 on host a between them in time,
// and C3 on host c at C1's keys, outside every request. The window [from, to) leaves out C2's
// oldest and newest rows; inside it every C1 group follows a single C2 row, so a limit of 2 cuts
// through each group once.
type searchSeed struct {
	set      []Scope
	from, to time.Time
	all      []SearchEntry // every row of set, in D3's order
}

var searchSeedOnce struct {
	once sync.Once
	sd   *searchSeed
}

func searchSeeded(t *testing.T) (*itStore, *searchSeed) {
	t.Helper()
	s := store(t)
	searchSeedOnce.once.Do(func() { searchSeedOnce.sd = makeSearchSeed(t, s) })
	if searchSeedOnce.sd == nil {
		t.Fatal("the search seed failed in an earlier test")
	}
	return s, searchSeedOnce.sd
}

func makeSearchSeed(t *testing.T, s *itStore) *searchSeed {
	t0 := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	at := func(ms int) int64 { return t0.Add(time.Duration(ms) * time.Millisecond).UnixNano() }
	c1, c2, c3 := randomHex(32), randomHex(32), randomHex(32)
	a1, b1 := Scope{"w22_host_a", c1}, Scope{"w22_host_b", c1}
	a2, c3s := Scope{"w22_host_a", c2}, Scope{"w22_host_c", c3}
	rows := map[Scope][]Row{}
	add := func(sc Scope, ms int, stream string, ord uint32) {
		rows[sc] = append(rows[sc], Row{HostID: sc.HostID, ContainerID: sc.ContainerID, TimeUnixNano: at(ms), Stream: stream, Ordinal: ord,
			Message: fmt.Sprintf("w22 %s row %d", sc.HostID, ord), Container: Container{Name: "w22", Image: "busybox"}})
	}
	add(a2, 0, streamStdout, 0)
	for i, ms := range []int{10, 20, 30, 40} {
		for _, sc := range []Scope{a1, b1, c3s} {
			add(sc, ms, streamStdout, uint32(i))
		}
		stream := streamStdout
		if i == 1 {
			stream = streamStderr
		}
		add(a2, ms+5, stream, uint32(i+1))
	}
	add(a2, 100, streamStdout, 9)
	add(c3s, 120, streamStdout, 9)
	sd := &searchSeed{set: []Scope{a1, b1, a2}, from: t0.Add(time.Millisecond), to: t0.Add(50 * time.Millisecond)}
	for sc, rs := range rows {
		s.write(t, sc, rs, len(rs))
		if sc == c3s {
			continue
		}
		for _, r := range rs {
			sd.all = append(sd.all, SearchEntry{Scope: sc, Entry: Entry{Key: Key{r.TimeUnixNano, r.Stream, OrdOf(r.Ordinal, 0)}}})
		}
	}
	slices.SortFunc(sd.all, func(x, y SearchEntry) int {
		return -cmp.Or(x.Entry.Key.compare(y.Entry.Key), strings.Compare(x.Scope.HostID, y.Scope.HostID), strings.Compare(x.Scope.ContainerID, y.Scope.ContainerID))
	})
	return sd
}

// traverse follows Older from the newest row until ReachedStart and returns every entry and page.
func traverse(t *testing.T, r *reader, req SearchRequest) (all []SearchEntry, pages []SearchPage) {
	t.Helper()
	for range 100 {
		p, err := r.Search(t.Context(), req)
		if err != nil {
			t.Fatalf("page %d: %v", len(pages)+1, err)
		}
		pages, all = append(pages, p), append(all, p.Entries...)
		if p.ReachedStart {
			if p.Older != nil {
				t.Fatalf("page %d reached the start with older %+v", len(pages), p.Older)
			}
			return all, pages
		}
		if p.Older == nil || p.Older.ContainerID != "" {
			t.Fatalf("page %d: older %+v, want a cursor with c \"\"", len(pages), p.Older)
		}
		enc, err := DecodeCursor(p.Older.Encode())
		if err != nil || enc != *p.Older {
			t.Fatalf("page %d: older does not round-trip: %v", len(pages), err)
		}
		req.Before = p.Older
	}
	t.Fatal("no start after 100 pages")
	return nil, nil
}

func sameEntries(t *testing.T, got, want []SearchEntry) {
	t.Helper()
	key := func(es []SearchEntry) []string {
		out := make([]string, len(es))
		for i, e := range es {
			out[i] = fmt.Sprintf("%s/%s %+v", e.Scope.HostID, e.Scope.ContainerID[:6], e.Entry.Key)
		}
		return out
	}
	if g, w := key(got), key(want); !slices.Equal(g, w) {
		t.Fatalf("traversal:\n got %v\nwant %v", g, w)
	}
}

// LS1a (AC2, AC3) — over {a/C1, b/C1, a/C2} in [from, to) at limit 2, following older yields every
// row of the window once in D3's order, each page at most 2 (D4 shrinks a page whose limit cuts a
// tie group), only requested scopes (C3 shares C1's keys) and the histogram totals the same rows.
// It is also the proof that v1.54.0 takes `container_id in (…)` in a stream filter (§7 F1).
func TestSearchWindowShrinksAtTies(t *testing.T) {
	s, sd := searchSeeded(t)
	r := s.reader(t, readerOptions{})
	all, pages := traverse(t, r, SearchRequest{Caller: "it", Scopes: sd.set, Limit: 2, From: &sd.from, To: &sd.to})
	var want []SearchEntry
	for _, e := range sd.all {
		if ns := e.Entry.Key.TimeUnixNano; ns >= sd.from.UnixNano() && ns < sd.to.UnixNano() {
			want = append(want, e)
		}
	}
	sameEntries(t, all, want)
	shrunk := 0
	for i, p := range pages {
		if len(p.Entries) > 2 {
			t.Errorf("page %d holds %d entries, want at most 2", i+1, len(p.Entries))
		}
		if len(p.Entries) == 1 && !p.ReachedStart {
			shrunk++
		}
	}
	if shrunk < 2 {
		t.Errorf("%d pages shrank at a tie group, want at least 2 (the seed straddles four)", shrunk)
	}
	h, err := r.SearchHistogram(t.Context(), SearchHistogramRequest{Caller: "it", Scopes: sd.set, From: sd.from, To: sd.to, Buckets: 10})
	if err != nil || h.Total != uint64(len(all)) || h.ScannedTo != nil {
		t.Errorf("histogram: total %d, scannedTo %v, err %v; want %d rows", h.Total, h.ScannedTo, err, len(all))
	}
}

// LS1b (AC2) — with no window and limit 1, a page that meets a two-row tie group holds both rows
// (D4's exact-key read), the next page starts strictly below that key, and the whole traversal is
// every row of the set once in D3's order.
func TestSearchExtendsTieGroup(t *testing.T) {
	s, sd := searchSeeded(t)
	r := s.reader(t, readerOptions{})
	all, pages := traverse(t, r, SearchRequest{Caller: "it", Scopes: sd.set, Limit: 1})
	sameEntries(t, all, sd.all)
	groups := 0
	for i, p := range pages {
		if len(p.Entries) != 2 {
			continue
		}
		groups++
		k := p.Entries[0].Entry.Key
		if p.Entries[1].Entry.Key != k || p.Entries[0].Scope.HostID != "w22_host_b" || p.Older.Key != k {
			t.Errorf("page %d: %+v older %+v, want b then a at one key and older at it", i+1, p.Entries, p.Older)
		}
		if i+1 < len(pages) && len(pages[i+1].Entries) > 0 && pages[i+1].Entries[0].Entry.Key.compare(k) >= 0 {
			t.Errorf("page %d starts at %+v, not below %+v", i+2, pages[i+1].Entries[0].Entry.Key, k)
		}
	}
	if groups != 4 {
		t.Errorf("%d pages held a whole tie group, want 4", groups)
	}
}

// D-343 (owner hotfix 2026-11-29): the pinned store at logstoretest.MaxQueryLen accepts a search
// over MaxSearchScopes containers, each on its own 64-byte host. The seed's set plus 497 empty
// scopes, read at limit 1, gives exactly the seed's rows. That covers bounds, probe, page and
// tie-group queries over a selector longer than the store's 16 KiB default, which refused one
// over ~240 containers. The same selector with the longest search text pages and charts nothing,
// and without the text the histogram counts every row.
func TestSearchOverMaxScopes(t *testing.T) {
	s, sd := searchSeeded(t)
	r := s.reader(t, readerOptions{})
	scopes := slices.Clone(sd.set)
	for i := len(scopes); i < MaxSearchScopes; i++ {
		scopes = append(scopes, Scope{HostID: fmt.Sprintf("h%063d", i), ContainerID: fmt.Sprintf("%064x", i)})
	}
	if n := len(scopeSetExpr(scopes)); n <= 16<<10 {
		t.Fatalf("the selector is %d bytes, inside the store's 16 KiB default: the test proves nothing", n)
	}
	all, pages := traverse(t, r, SearchRequest{Caller: "it", Scopes: scopes, Limit: 1})
	sameEntries(t, all, sd.all)
	if !slices.ContainsFunc(pages, func(p SearchPage) bool { return len(p.Entries) == 2 }) {
		t.Error("no page held a whole tie group: the tie-group query did not run")
	}
	longest := Filter{Q: strings.Repeat("\U000E0001", maxQueryRunes), Stream: streamStderr, MinLevel: loglevel.Trace}
	p, err := r.Search(t.Context(), SearchRequest{Caller: "it", Scopes: scopes, Filter: longest, Limit: maxLimit})
	if err != nil || len(p.Entries) != 0 || !p.ReachedStart {
		t.Errorf("longest search text: %d entries, reached start %v, %v; want none, the start, no error", len(p.Entries), p.ReachedStart, err)
	}
	from := time.Unix(0, sd.all[len(sd.all)-1].Entry.Key.TimeUnixNano).Add(-time.Second)
	to := time.Unix(0, sd.all[0].Entry.Key.TimeUnixNano).Add(time.Second)
	for _, c := range []struct {
		f    Filter
		want int
	}{{longest, 0}, {Filter{}, len(sd.all)}} {
		h, err := r.SearchHistogram(t.Context(), SearchHistogramRequest{Caller: "it", Scopes: scopes, Filter: c.f, From: from, To: to, Buckets: 10})
		if err != nil || h.Total != uint64(c.want) || h.ScannedTo != nil {
			t.Errorf("histogram (q %d bytes): total %d, scannedTo %v, %v; want %d rows", len(c.f.Q), h.Total, h.ScannedTo, err, c.want)
		}
	}
}
