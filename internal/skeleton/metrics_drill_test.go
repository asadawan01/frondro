package skeleton

import (
	"reflect"
	"slices"
	"testing"
)

// L2-M1-X02's gap judge (spec §6.3.6): one series' stored sample times over a leg's window, and the
// one-span loss of a killed agent. Untagged, so `go test ./...` proves it fires before the destructive
// drill (metrics_drill_integration_test.go) relies on it.

// x02Gaps is one series' stored timestamps (ms, daemon clock) judged over [from, to]. Edges count:
// first − from and to − last are gaps too.
type x02Gaps struct {
	Samples  int
	MaxGapMs int64
	Spans    [][2]int64 // every gap > gapMs: {last stored before, first stored after}; from/to at an edge
	Edges    int        // how many Spans touch from or to (an empty series is one span, from to to)
}

// x02Judge judges ts over [from, to]; ts may be unsorted and may hold out-of-range points.
func x02Judge(ts []int64, from, to, gapMs int64) x02Gaps {
	in := make([]int64, 0, len(ts))
	for _, t := range ts {
		if t >= from && t <= to {
			in = append(in, t)
		}
	}
	slices.Sort(in)
	g := x02Gaps{Samples: len(in)}
	prev := from
	for i, t := range append(in, to) {
		if d := t - prev; d > g.MaxGapMs {
			g.MaxGapMs = d
		}
		if t-prev > gapMs {
			g.Spans = append(g.Spans, [2]int64{prev, t})
			if i == 0 || i == len(in) {
				g.Edges++
			}
		}
		prev = t
	}
	return g
}

// x02Loss judges a killed or stopped agent's series. ok is false unless there is exactly one span, it
// lies between two stored samples and it contains killMs (span[0] ≤ killMs ≤ span[1]).
// lostMs = killMs − span[0]; resumeMs = span[1] − startMs.
func x02Loss(g x02Gaps, killMs, startMs int64) (lostMs, resumeMs int64, ok bool) {
	if len(g.Spans) != 1 || g.Edges != 0 {
		return 0, 0, false
	}
	s := g.Spans[0]
	if killMs < s[0] || killMs > s[1] {
		return 0, 0, false
	}
	return killMs - s[0], s[1] - startMs, true
}

// TestX02Judge (spec §10 case 1): each row is a way the drill's verdict could lie: a missed edge, a
// second gap accepted, a kill outside its gap, unsorted or out-of-range input.
func TestX02Judge(t *testing.T) {
	const from, to, gap = 10_000, 40_000, 5_000
	every := func(a, b, step int64) []int64 {
		var out []int64
		for v := a; v <= b; v += step {
			out = append(out, v)
		}
		return out
	}
	rows := []struct {
		name            string
		ts              []int64
		kill, start     int64
		wantSpans       [][2]int64
		wantMax         int64
		wantEdges       int
		lost, resume    int64
		wantOK          bool
		judgeSampleWant int
	}{
		{name: "clean, unsorted, out-of-range points ignored", ts: append([]int64{50_000, 39_000, 1_000}, every(10_000, 38_000, 1_000)...),
			wantMax: 1_000, judgeSampleWant: 30},
		{name: "one span holding the kill", ts: append(every(10_000, 20_000, 1_000), every(32_000, 40_000, 1_000)...), kill: 25_000, start: 30_000,
			wantSpans: [][2]int64{{20_000, 32_000}}, wantMax: 12_000, lost: 5_000, resume: 2_000, wantOK: true, judgeSampleWant: 20},
		{name: "kill outside its span", ts: append(every(10_000, 20_000, 1_000), every(32_000, 40_000, 1_000)...), kill: 35_000, start: 30_000,
			wantSpans: [][2]int64{{20_000, 32_000}}, wantMax: 12_000, judgeSampleWant: 20},
		{name: "a second gap", ts: append(append(every(10_000, 15_000, 1_000), every(22_000, 28_000, 1_000)...), every(35_000, 40_000, 1_000)...),
			kill: 18_000, start: 20_000, wantSpans: [][2]int64{{15_000, 22_000}, {28_000, 35_000}}, wantMax: 7_000, judgeSampleWant: 19},
		{name: "empty series", kill: 20_000, wantSpans: [][2]int64{{from, to}}, wantMax: 30_000, wantEdges: 1},
		{name: "late first and early last at the edges", ts: every(16_000, 34_000, 1_000), kill: 12_000,
			wantSpans: [][2]int64{{from, 16_000}, {34_000, to}}, wantMax: 6_000, wantEdges: 2, judgeSampleWant: 19},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			g := x02Judge(r.ts, from, to, gap)
			if g.Samples != r.judgeSampleWant || g.MaxGapMs != r.wantMax || g.Edges != r.wantEdges || !reflect.DeepEqual(g.Spans, r.wantSpans) {
				t.Errorf("x02Judge = %+v; want samples %d, max gap %d, spans %v, %d at an edge", g, r.judgeSampleWant, r.wantMax, r.wantSpans, r.wantEdges)
			}
			lost, resume, ok := x02Loss(g, r.kill, r.start)
			if ok != r.wantOK || (ok && (lost != r.lost || resume != r.resume)) {
				t.Errorf("x02Loss = lost %d, resume %d, ok %v; want %d, %d, %v", lost, resume, ok, r.lost, r.resume, r.wantOK)
			}
		})
	}
}
