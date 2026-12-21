package history

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/history/historytest"
)

// T1–T6 (spec L2-M4-B10 §6.1, D5, D6; AC2) — ResolveChain walks the unchanged linker over the
// authorization cut, stops at a member starting at or before since with no reason, and stops at
// 32 members with chain-limit only when a further viewable link exists.
func TestResolveChain(t *testing.T) {
	for _, r := range []struct {
		name       string
		setup      func(f *fixture)
		since      int64
		members    []int
		reason     StartReason
		candidates []int
	}{
		{"T1_two_linked", func(f *fixture) { f.chainOf(2, 1) }, 1, []int{0, 1}, ReasonContainerStart, nil},
		// The oldest's authorizer errors: asking about it would fail the call, so the walk is bounded by since.
		{"T2_since_stops", func(f *fixture) { f.chainOf(3, 1); f.authz.errs[cid(2)] = errors.New("boom") }, 25_000, []int{0, 1}, "", nil},
		{"T3_denied_link", func(f *fixture) { f.chainOf(2, 1); f.authz.deny[cid(1)] = true }, 1, []int{0}, ReasonContainerStart, nil},
		{"T4_denied_candidate", func(f *fixture) {
			f.state.Put(host,
				historytest.Record(cid(0), historytest.Container("web", "p", "web", 1, false, 300), 301, 400, 0),
				historytest.Record(cid(1), historytest.Container("web", "p", "web", 1, false, 200), 201, 280, 0),
				historytest.Record(cid(2), historytest.Container("web", "p", "web", 1, false, 100), 101, 250, 0))
			f.authz.deny[cid(2)] = true
		}, 1, []int{0}, ReasonAmbiguous, []int{1}},
		{"T5_chain_limit", func(f *fixture) { f.chainOf(33, 1) }, 1, seq(32), ReasonChainLimit, nil},
		{"T6_exactly_the_cap", func(f *fixture) { f.chainOf(32, 1) }, 1, seq(32), ReasonContainerStart, nil},
	} {
		t.Run(r.name, func(t *testing.T) {
			f := newFixture(t)
			r.setup(f)
			lin, err := f.svc.ResolveChain(context.Background(), user, host, cid(0), time.Unix(0, r.since))
			if err != nil {
				t.Fatal(err)
			}
			if got := ids(lin.Members); !slices.Equal(got, r.members) {
				t.Errorf("members %v, want %v", got, r.members)
			}
			if lin.StartReason != r.reason {
				t.Errorf("startReason %q, want %q", lin.StartReason, r.reason)
			}
			if got := ids(lin.Candidates); !slices.Equal(got, r.candidates) {
				t.Errorf("candidates %v, want %v", got, r.candidates)
			}
		})
	}
}

func seq(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func ids(rs []Record) []int {
	var out []int
	for _, r := range rs {
		out = append(out, num(r.ID))
	}
	return out
}
