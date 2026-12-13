package main

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
)

// t0ms is a whole, even minute: every row's windows start on the grid of both R = 1m and R = 2m.
const t0ms = int64(29_916_660) * 60_000

func rawSeries(name string, labels map[string]string, pts ...metricstore.Sample) metricstore.Series {
	return metricstore.Series{Name: name, Scope: metricstore.Scope{HostID: "host_a", ContainerID: cid(1)}, Labels: labels, Samples: pts}
}

// at is a sample sec seconds after t0ms.
func at(sec, v float64) metricstore.Sample {
	return metricstore.Sample{UnixMilli: t0ms + int64(math.Round(sec*1000)), Value: v}
}

// U3 (L2-M1-B03 AC2; D4, D6, D22, §6.5) — aggregate equals the Go reference at the writer level
// (D29 (a), D-180) on every row, stamps only window ends in (from, to] on the R grid, emits only
// valid series, and on the edge rows gives the explicit values: last/avg/max; the "prev" pair in
// its second sample's window and none past to; no rate across a gap over 2R; a full reset (→ b)
// and a partial drop (→ 0); coarse peaks raising the peak and :max but not :avg; no point without
// an input; samples at or before from in no aggregate; R = 2m; one series per label set; and
// chunked calls equal to one over the range.
func TestRollupAggregate(t *testing.T) {
	const m = int64(60_000)
	lbl := map[string]string{"container_name": "web"}
	var full []metricstore.Series // row (a): 1 s samples of all six series for 3 minutes
	{
		var cpu, mem, lim, rx, tx, cpus []metricstore.Sample
		for i := 1; i <= 180; i++ {
			s := float64(i)
			cpu, mem = append(cpu, at(s, s*0.25)), append(mem, at(s, 1e6+float64(i%7)*1000))
			lim, rx = append(lim, at(s, 1<<30)), append(rx, at(s, s*1000))
			tx, cpus = append(tx, at(s, s*500)), append(cpus, at(s, 2))
		}
		full = []metricstore.Series{rawSeries(seriesCPU, lbl, cpu...), rawSeries(seriesMemory, lbl, mem...),
			rawSeries(seriesLimit, lbl, lim...), rawSeries(seriesRx, lbl, rx...), rawSeries(seriesTx, lbl, tx...), rawSeries(seriesCPUs, lbl, cpus...)}
	}
	rows := []struct {
		name          string
		raw           []metricstore.Series
		from, to, rMs int64 // from and to as offsets from t0ms
		want          map[string]map[int64]float64
		absent        []string
		series        map[string]int // output series per name
	}{
		{name: "(a) last, avg, max at window ends", raw: full, from: 0, to: 3 * m, rMs: m,
			want: map[string]map[int64]float64{rollupCPU: {m: 15, 2 * m: 30}, rollupLimit: {m: 1 << 30}, rollupRx: {3 * m: 180_000},
				rollupTx: {m: 30_000}, rollupCPUs: {2 * m: 2}, rollupPeak: {m: 25}}},
		{name: "(b) prev: the pair from the previous window counts, one past to does not",
			raw:  []metricstore.Series{rawSeries(seriesCPU, nil, at(50, 1), at(70, 3), at(110, 5), at(130, 9))},
			from: m, to: 2 * m, rMs: m, want: map[string]map[int64]float64{rollupPeak: {2 * m: 10}, rollupCPU: {2 * m: 5}}},
		{name: "(c) no rate across a gap over 2R",
			raw:  []metricstore.Series{rawSeries(seriesCPU, nil, at(10, 1), at(200, 2))},
			from: 0, to: 4 * m, rMs: m, want: map[string]map[int64]float64{rollupCPU: {m: 1, 4 * m: 2}}, absent: []string{rollupPeak}},
		{name: "(d) a full reset gives b, a partial drop gives 0",
			raw:  []metricstore.Series{rawSeries(seriesCPU, nil, at(57, 100), at(58, 101), at(59, 2), at(61, 1.9))},
			from: 0, to: 2 * m, rMs: m, want: map[string]map[int64]float64{rollupPeak: {m: 200, 2 * m: 0}}},
		{name: "(e) coarse: raw peaks raise the peak, memory peaks :max and not :avg",
			raw: []metricstore.Series{rawSeries(seriesCPU, nil, at(10, 0), at(20, 1), at(30, 2), at(40, 3), at(50, 4), at(60, 5)),
				rawSeries(seriesCPUPeak, nil, at(20, 12), at(40, 85), at(60, 30)),
				rawSeries(seriesMemory, nil, at(10, 100), at(20, 200), at(30, 100), at(40, 200), at(50, 100), at(60, 200)),
				rawSeries(seriesMemPeak, nil, at(30, 500))},
			from: 0, to: m, rMs: m, want: map[string]map[int64]float64{rollupPeak: {m: 85}, rollupMemMax: {m: 500}, rollupMemAvg: {m: 150}}},
		{name: "(f) no limit or cpus input, no point",
			raw:  []metricstore.Series{rawSeries(seriesCPU, nil, at(10, 1), at(20, 2)), rawSeries(seriesMemory, nil, at(10, 5))},
			from: 0, to: m, rMs: m, absent: []string{rollupLimit, rollupCPUs, rollupRx, rollupTx}},
		{name: "(g) samples at or before from enter no aggregate",
			raw: []metricstore.Series{rawSeries(seriesCPU, nil, at(30, 9), at(60, 10), at(90, 11)),
				rawSeries(seriesMemory, nil, at(30, 1e9), at(60, 2e9), at(90, 100))},
			from: m, to: 2 * m, rMs: m,
			want: map[string]map[int64]float64{rollupCPU: {2 * m: 11}, rollupMemMax: {2 * m: 100}, rollupMemAvg: {2 * m: 100}, rollupPeak: {2 * m: 100.0 / 30}}},
		{name: "(h) R = 2m stamps at even minutes",
			raw:  []metricstore.Series{rawSeries(seriesCPU, nil, at(30, 1), at(90, 2), at(150, 3), at(210, 4))},
			from: 0, to: 4 * m, rMs: 2 * m, want: map[string]map[int64]float64{rollupCPU: {2 * m: 2, 4 * m: 4}}},
		{name: "(i) two label sets, two series",
			raw: []metricstore.Series{rawSeries(seriesCPU, map[string]string{"container_name": "a"}, at(10, 1), at(20, 2)),
				rawSeries(seriesCPU, map[string]string{"container_name": "b"}, at(30, 5), at(40, 6))},
			from: 0, to: m, rMs: m, series: map[string]int{rollupCPU: 2, rollupPeak: 2}},
	}
	for _, r := range rows {
		got := aggregate(r.raw, t0ms+r.from, t0ms+r.to, r.rMs)
		checkRollup(t, r.name, [][]metricstore.Series{got}, referenceRollup(r.raw, t0ms+r.from, t0ms+r.to, r.rMs), lvlImported)
		count := map[string]int{}
		vals := map[string]map[int64]float64{}
		for _, s := range got {
			count[s.Name]++
			if err := s.Validate(); err != nil {
				t.Errorf("%s: %s does not validate: %v", r.name, s.Name, err)
			}
			for _, p := range s.Samples {
				if p.UnixMilli <= t0ms+r.from || p.UnixMilli > t0ms+r.to || p.UnixMilli%r.rMs != 0 {
					t.Errorf("%s: %s stamped %d, outside (from, to] or off the grid", r.name, s.Name, p.UnixMilli-t0ms)
				}
				if vals[s.Name] == nil {
					vals[s.Name] = map[int64]float64{}
				}
				vals[s.Name][p.UnixMilli-t0ms] = p.Value
			}
		}
		for name, pts := range r.want {
			for off, w := range pts {
				if g, ok := vals[name][off]; !ok || math.Abs(g-w) > 1e-9*math.Max(1, math.Abs(w)) {
					t.Errorf("%s: %s@%d = %v (present %v); want %v", r.name, name, off, g, ok, w)
				}
			}
		}
		for _, name := range r.absent {
			if count[name] != 0 {
				t.Errorf("%s: %d %s series; want none", r.name, count[name], name)
			}
		}
		for name, n := range r.series {
			if count[name] != n {
				t.Errorf("%s: %d %s series; want %d", r.name, count[name], name, n)
			}
		}
	}

	// (j) generated: 3 containers × 10 minutes at jittered 0.95–1.2 s, a reset, a limit, coarse
	// peaks and a rename at minute 5, rolled in 2-window chunks, equal the reference over one range.
	rng := rand.New(rand.NewPCG(7, 23)) //nolint:gosec // G404: deterministic test data
	var all, chunked []metricstore.Series
	for c := range 3 {
		scope := metricstore.Scope{HostID: "host_a", ContainerID: cid(10 + c)}
		var raw []metricstore.Series
		index := map[string]int{}
		add := func(name string, labels map[string]string, p metricstore.Sample) {
			k := metricstore.SeriesKey(metricstore.Series{Name: name, Scope: scope, Labels: labels})
			i, ok := index[k]
			if !ok {
				i = len(raw)
				index[k] = i
				raw = append(raw, metricstore.Series{Name: name, Scope: scope, Labels: labels})
			}
			raw[i].Samples = append(raw[i].Samples, p)
		}
		ms, cpu := t0ms+500, 3.0
		for i := 0; ms <= t0ms+10*m; i++ {
			labels := map[string]string{"container_name": "c"}
			if c == 2 && ms > t0ms+5*m {
				labels = map[string]string{"container_name": "c-renamed"}
			}
			cpu += rng.Float64() * 0.8
			if c == 0 && i == 240 {
				cpu = 0.05 // a restart: the counter starts over
			}
			add(seriesCPU, labels, metricstore.Sample{UnixMilli: ms, Value: cpu})
			add(seriesMemory, labels, metricstore.Sample{UnixMilli: ms, Value: float64(64<<20 + rng.IntN(1<<20))})
			add(seriesRx, labels, metricstore.Sample{UnixMilli: ms, Value: float64(1000 * i)})
			add(seriesTx, labels, metricstore.Sample{UnixMilli: ms, Value: float64(400 * i)})
			add(seriesCPUs, labels, metricstore.Sample{UnixMilli: ms, Value: 4})
			if c == 1 {
				add(seriesLimit, labels, metricstore.Sample{UnixMilli: ms, Value: 1 << 30})
			}
			if c == 2 && i%10 == 0 {
				add(seriesCPUPeak, labels, metricstore.Sample{UnixMilli: ms, Value: rng.Float64() * 150})
				add(seriesMemPeak, labels, metricstore.Sample{UnixMilli: ms, Value: float64(80 << 20)})
			}
			ms += 950 + rng.Int64N(251)
		}
		all = append(all, raw...)
		for from := t0ms; from < t0ms+10*m; from += 2 * m {
			var export []metricstore.Series
			for _, s := range raw {
				part := s
				part.Samples = nil
				for _, p := range s.Samples {
					if p.UnixMilli >= from-2*m+1 && p.UnixMilli <= from+2*m {
						part.Samples = append(part.Samples, p)
					}
				}
				if len(part.Samples) > 0 {
					export = append(export, part)
				}
			}
			chunked = append(chunked, aggregate(export, from, from+2*m, m)...)
		}
	}
	want := referenceRollup(all, t0ms, t0ms+10*m, m)
	if len(want) < 3*10*7 {
		t.Fatalf("(j): the reference has %d points; the generator is broken", len(want))
	}
	checkRollup(t, "(j) chunked", [][]metricstore.Series{chunked}, want, lvlImported)
}
