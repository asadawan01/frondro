package history

import (
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
)

func cid(n int) string { return fmt.Sprintf("%064x", n) }

func num(id string) int { n, _ := strconv.ParseInt(id, 16, 64); return int(n) }

// rec is a record whose container is created at created, with lines in [first, last].
func rec(n int, name, project, service string, number uint32, oneoff bool, created, first, last int64) Record {
	return Record{ID: cid(n), Container: historytest.Container(name, project, service, number, oneoff, created), FirstArchived: first, LastArchived: last}
}

func compose(n int, service string, number uint32, created, last int64) Record {
	return rec(n, "web", "p", service, number, false, created, created+1, last)
}

// T1–T4 (spec §6.5, D16; AC3) — the linking rules over one document each: a compose replica links
// only to its own immediate predecessor and a plain container by name only; a one-off never links
// either way; an overlapping only candidate and two immediate candidates both stop the chain as
// ambiguous-predecessor, listing them.
func TestLinking(t *testing.T) {
	type want struct {
		of, link int   // link 0: none
		cands    []int // the listed candidates, newest created first
	}
	for _, r := range []struct {
		name  string
		recs  []Record
		wants []want
	}{
		{"T1_replicas_and_names", []Record{
			compose(1, "web", 1, 100, 190), compose(2, "web", 1, 200, 290), compose(3, "web", 1, 300, 390),
			compose(4, "web", 2, 150, 250), compose(5, "web", 2, 260, 400), // replica 2 overlaps replica 1 and never crosses
			compose(6, "api", 1, 280, 295),                                                                 // another service between #2 and #3
			rec(7, "web", "", "", 0, false, 120, 121, 180), rec(8, "web", "", "", 0, false, 310, 311, 400), // plain "web"
		}, []want{{of: 3, link: 2}, {of: 2, link: 1}, {of: 1}, {of: 5, link: 4}, {of: 4}, {of: 8, link: 7}, {of: 7}, {of: 6}}},
		{"T2_one_off", []Record{
			compose(1, "web", 1, 100, 190), compose(2, "web", 1, 200, 290),
			rec(3, "web", "p", "web", 1, true, 195, 196, 199), // a `compose run` between them
			rec(4, "web", "p", "web", 1, true, 300, 301, 310),
		}, []want{{of: 2, link: 1}, {of: 4}}},
		{"T3_overlap", []Record{compose(1, "web", 1, 200, 350), compose(2, "web", 1, 300, 400)},
			[]want{{of: 2, cands: []int{1}}}},
		{"T4_two_immediate", []Record{compose(1, "web", 1, 100, 250), compose(2, "web", 1, 200, 280), compose(3, "web", 1, 300, 400)},
			[]want{{of: 3, cands: []int{2, 1}}}},
	} {
		l := newLinker(r.recs)
		for _, w := range r.wants {
			of := r.recs[slices.IndexFunc(r.recs, func(x Record) bool { return x.ID == cid(w.of) })]
			link, cands := l.predecessor(of)
			got, gotCands := 0, []int{}
			if link != nil {
				got = num(link.ID)
			}
			for _, c := range cands {
				gotCands = append(gotCands, num(c.ID))
			}
			if got != w.link || !slices.Equal(gotCands, append([]int{}, w.cands...)) {
				t.Errorf("%s: predecessor(#%d) = #%d, candidates %v; want #%d, %v", r.name, w.of, got, gotCands, w.link, w.cands)
			}
		}
	}
}
