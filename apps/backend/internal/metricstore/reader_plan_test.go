package metricstore

import (
	"testing"
	"time"
)

// T1 (L2-M2-B05 AC2; D21–D23; L2-M2-B08 T1, AC2 a, b; D2, D5) — the step and tier plan: the ladder
// step ≥ max(2 s, 2 × the host's resolution) whose window ends, the step multiples in (from, to],
// fit in points, so no point is after to; the rollup tier for points at or before the watermark when
// the step is ≥ R or the range starts within the raw edge, which raises the step to ≥ R; raw only
// with no watermark. W = now − 25 h (the usual delay plus a chunk).
func TestPlan(t *testing.T) {
	now := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	w := now.Add(-25 * time.Hour).UnixNano()
	const day = 24 * time.Hour
	edge := now.Add(-30*day + rawEdgeGuard)
	for _, c := range []struct {
		name     string
		from, to time.Time
		points   int
		res      time.Duration
		wm       int64
		r        time.Duration
		step     time.Duration // 0: any whole-day step
		n, k     int           // -1: not pinned
	}{
		{"a 1h raw", now.Add(-time.Hour), now, 300, time.Second, w, time.Minute, 15 * time.Second, 240, 0},
		{"b 7d two segments", now.Add(-7 * day), now, 300, time.Second, w, time.Minute, time.Hour, 168, 143},
		{"b' 24h raw", now.Add(-day), now, 300, time.Second, w, time.Minute, 5 * time.Minute, 288, 0},
		{"c 1h 3d ago raw", now.Add(-3 * day), now.Add(-3*day + time.Hour), 300, time.Second, w, time.Minute, 15 * time.Second, 240, 0},
		{"d 1h 60d ago rollup", now.Add(-60 * day), now.Add(-60*day + time.Hour), 300, time.Second, w, time.Minute, time.Minute, 60, 60},
		{"e no watermark", now.Add(-60 * day), now.Add(-60*day + time.Hour), 300, time.Second, 0, time.Minute, 15 * time.Second, 240, 0},
		{"f res 1.5s", now.Add(-10 * time.Second), now, 1000, 1500 * time.Millisecond, w, time.Minute, 5 * time.Second, 2, 0},
		{"g 366d at 10", now.Add(-366 * day), now, 10, time.Second, w, time.Minute, 0, -1, -1},
		{"h unaligned fits at the first step", now.Add(-time.Hour + 7*time.Second), now.Add(-time.Hour + 107*time.Second), 10, time.Second, w, time.Minute, 10 * time.Second, 10, 0},
		{"i within the edge guard", edge.Add(-30 * time.Minute), edge.Add(30 * time.Minute), 300, time.Second, w, time.Minute, time.Minute, 60, 60},
		{"j R 7m", now.Add(-60 * day), now.Add(-60*day + time.Hour), 300, time.Second, w, 7 * time.Minute, 10 * time.Minute, 6, 6},
	} {
		from, to := c.from, c.to
		p := plan(planInput{from: from, to: to, points: c.points, resolution: c.res, watermark: c.wm, now: now,
			rawRetention: 30 * day, rollupResolution: c.r})
		sec := int64(p.step / time.Second)
		first, last := time.Unix(p.first, 0), time.Unix(p.first+int64(p.n-1)*sec, 0)
		switch {
		case p.n < 1 || p.n > c.points || p.step%time.Second != 0 || p.step < max(2*time.Second, 2*c.res) || p.first%sec != 0:
			t.Errorf("%s: %+v; want 1..%d points, a whole-second step ≥ the floor, times on the step", c.name, p, c.points)
		case first.Add(-p.step).After(from) || !first.After(from) || last.After(to) || !last.Add(p.step).After(to): // first − step ≤ from < first; last ≤ to < last + step
			t.Errorf("%s: %+v has window ends %v..%v; want the step multiples in (%v, %v]", c.name, p, first, last, from, to)
		case p.k > 0 && p.step < c.r:
			t.Errorf("%s: %+v has a rollup part at a step under R %v", c.name, p, c.r)
		case c.step != 0 && (p.step != c.step || p.n != c.n || p.k != c.k):
			t.Errorf("%s: step %v, %d points, %d rollup; want %v, %d, %d", c.name, p.step, p.n, p.k, c.step, c.n, c.k)
		case c.step == 0 && (p.step%day != 0 || p.step < 37*day):
			t.Errorf("%s: step %v; want a whole-day step of at least 37d", c.name, p.step)
		}
		if p.k > 0 { // the split: the last rollup point is ≤ W and the first raw point after it
			if lastRollup := (p.first + int64(p.k-1)*sec) * int64(time.Second); lastRollup > c.wm ||
				(p.k < p.n && (p.first+int64(p.k)*sec)*int64(time.Second) <= c.wm) {
				t.Errorf("%s: %+v splits off the watermark", c.name, p)
			}
		}
	}
}
