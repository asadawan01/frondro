package main

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/logging"
)

// The rollup tier's eight series (spec L2-M1-B03 §6.4, D5): one point per window (t − R, t],
// stamped at t, per raw label set. The peak keeps its raw name, in percent of one CPU; the tier
// tells the derivations apart. B05 reads these names.
const (
	rollupCPU    = seriesCPU                                // A1 last
	rollupPeak   = seriesCPUPeak                            // A3 the "prev" peak, × 100
	rollupMemAvg = "container_memory_working_set_bytes:avg" // A2
	rollupMemMax = "container_memory_working_set_bytes:max" // A2, with the agent's memory peaks (D4)
	rollupLimit  = seriesLimit                              // A1
	rollupRx     = seriesRx                                 // A1
	rollupTx     = seriesTx                                 // A1
	rollupCPUs   = seriesCPUs                               // A1
)

// ceilR is the smallest multiple of r at or above x (x may be negative: an early horizon).
func ceilR(x, r int64) int64 {
	q := x / r
	if x%r != 0 && x > 0 {
		q++
	}
	return q * r
}

// windowEnd is the end of the window (t − r, t] holding a sample at ms: a stamp on the grid is the
// end of its own window.
func windowEnd(ms, rMs int64) int64 { return ceilR(ms, rMs) }

// cpuDelta is one pair's increase with MetricsQL's counter-reset correction, pairwise (V2): a rise
// as is, a drop under an eighth of the previous value is jitter (0), anything else is a reset that
// restarted from 0 (b).
func cpuDelta(a, b float64) float64 {
	switch {
	case b >= a:
		return b - a
	case (a-b)*8 < a:
		return 0
	}
	return b
}

// point is one window's aggregate as it accumulates.
type point struct {
	set        bool
	v          float64
	sum        float64
	n          int
	maxV       float64
	hasMax     bool
	peak       float64
	hasPeak    bool
	rawPeakMax float64
	hasRawPeak bool
}

// aggregate is §6.5 over one container's raw export of [fromMs − 2R + 1, toMs]: per label set,
// one point per window ending in (fromMs, toMs] and per rollup series with an input there. A sample
// at or before fromMs only opens a peak pair. It is pure: no I/O, no clock.
func aggregate(raw []metricstore.Series, fromMs, toMs, rMs int64) []metricstore.Series {
	type group struct {
		scope  metricstore.Scope
		labels map[string]string
		byName map[string][]metricstore.Sample
	}
	groups := map[string]*group{}
	for _, s := range raw {
		k := metricstore.SeriesKey(metricstore.Series{Scope: s.Scope, Labels: s.Labels})
		g := groups[k]
		if g == nil {
			g = &group{scope: s.Scope, labels: s.Labels, byName: map[string][]metricstore.Sample{}}
			groups[k] = g
		}
		g.byName[s.Name] = append(g.byName[s.Name], s.Samples...)
	}
	in := func(ms int64) bool { return ms > fromMs && ms <= toMs }
	var out []metricstore.Series
	for _, k := range slices.Sorted(maps.Keys(groups)) {
		g := groups[k]
		pts := map[string]map[int64]*point{} // by raw input name, then window end
		at := func(name string, t int64) *point {
			m := pts[name]
			if m == nil {
				m = map[int64]*point{}
				pts[name] = m
			}
			p := m[t]
			if p == nil {
				p = &point{}
				m[t] = p
			}
			return p
		}
		for _, name := range []string{seriesCPU, seriesLimit, seriesRx, seriesTx, seriesCPUs} {
			for _, s := range g.byName[name] {
				if in(s.UnixMilli) {
					p := at(name, windowEnd(s.UnixMilli, rMs))
					p.set, p.v = true, s.Value
				}
			}
		}
		for _, s := range g.byName[seriesMemory] {
			if in(s.UnixMilli) {
				p := at(seriesMemory, windowEnd(s.UnixMilli, rMs))
				p.sum += s.Value
				p.n++
				if !p.hasMax || s.Value > p.maxV {
					p.maxV, p.hasMax = s.Value, true
				}
			}
		}
		for _, s := range g.byName[seriesMemPeak] {
			if in(s.UnixMilli) {
				p := at(seriesMemory, windowEnd(s.UnixMilli, rMs))
				if !p.hasMax || s.Value > p.maxV {
					p.maxV, p.hasMax = s.Value, true
				}
			}
		}
		cpu := g.byName[seriesCPU]
		for i := 1; i < len(cpu); i++ {
			a, b := cpu[i-1], cpu[i]
			if !in(b.UnixMilli) || b.UnixMilli-a.UnixMilli > 2*rMs {
				continue
			}
			r := cpuDelta(a.Value, b.Value) / (float64(b.UnixMilli-a.UnixMilli) / 1e3)
			if p := at(seriesCPUPeak, windowEnd(b.UnixMilli, rMs)); !p.hasPeak || r > p.peak {
				p.peak, p.hasPeak = r, true
			}
		}
		for _, s := range g.byName[seriesCPUPeak] {
			if in(s.UnixMilli) {
				if p := at(seriesCPUPeak, windowEnd(s.UnixMilli, rMs)); !p.hasRawPeak || s.Value > p.rawPeakMax {
					p.rawPeakMax, p.hasRawPeak = s.Value, true
				}
			}
		}
		emit := func(name, from string, value func(p *point) (float64, bool)) {
			m := pts[from]
			var samples []metricstore.Sample
			for _, t := range slices.Sorted(maps.Keys(m)) {
				if v, ok := value(m[t]); ok {
					samples = append(samples, metricstore.Sample{UnixMilli: t, Value: v})
				}
			}
			if len(samples) > 0 {
				out = append(out, metricstore.Series{Name: name, Scope: g.scope, Labels: g.labels, Samples: samples})
			}
		}
		last := func(p *point) (float64, bool) { return p.v, p.set }
		emit(rollupCPU, seriesCPU, last)
		emit(rollupPeak, seriesCPUPeak, func(p *point) (float64, bool) {
			switch {
			case p.hasPeak && p.hasRawPeak:
				return max(100*p.peak, p.rawPeakMax), true
			case p.hasPeak:
				return 100 * p.peak, true
			}
			return p.rawPeakMax, p.hasRawPeak
		})
		emit(rollupMemAvg, seriesMemory, func(p *point) (float64, bool) { return p.sum / float64(max(p.n, 1)), p.n > 0 })
		emit(rollupMemMax, seriesMemory, func(p *point) (float64, bool) { return p.maxV, p.hasMax })
		emit(rollupLimit, seriesLimit, last)
		emit(rollupRx, seriesRx, last)
		emit(rollupTx, seriesTx, last)
		emit(rollupCPUs, seriesCPUs, last)
	}
	return out
}

// estimate is an upper bound of s's JSON line in an import (§6.7): the frame, every label with
// __name__, host_id and container_id, and 48 bytes per sample.
func estimate(s metricstore.Series) int {
	n := 96 + len("__name__") + len(s.Name) + 6 + len("host_id") + len(s.Scope.HostID) + 6 + len("container_id") + len(s.Scope.ContainerID) + 6
	for k, v := range s.Labels {
		n += len(k) + len(v) + 6
	}
	return n + 48*len(s.Samples)
}

// groupImports splits series, in order, into imports of at most limit estimated bytes; a series
// alone over it is its own import (unreachable at §6.2's bounds).
func groupImports(series []metricstore.Series, limit int) [][]metricstore.Series {
	var out [][]metricstore.Series
	var cur []metricstore.Series
	size := 0
	for _, s := range series {
		e := estimate(s)
		if len(cur) > 0 && size+e > limit {
			out = append(out, cur)
			cur, size = nil, 0
		}
		cur, size = append(cur, s), size+e
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out
}

// rollupJob is one job of a step (§6.7), run on the lane's I/O worker: it exports the raw tier for
// ids in order, one container at a time and holding one export's samples at most, until the job
// budget is spent (at least one container is processed), aggregates each, and imports the result
// into the rollup tier in groups under RollupImportBytes. A refused export or import (over a cap,
// deterministic) skips its containers, counted; any other error fails the whole job, which is redone.
// It releases the rollup slot its issuer took.
func (l *lane) rollupJob(step *rollStep, ids []string, epoch int64) func(context.Context) ioResult {
	fromMs, toMs := step.from/nanosPerMilli, step.to/nanosPerMilli
	rMs := int64(l.w.rc.Resolution / time.Millisecond)
	st, host, budget, maxBytes := l.w.d.Store, l.host, l.w.t.RollupJobBudget, l.w.t.RollupImportBytes
	return func(ctx context.Context) ioResult {
		defer func() { <-l.w.slots }()
		r := ioResult{kind: ioRollup, epoch: epoch}
		start := l.w.now()
		var out []metricstore.Series
		for _, id := range ids {
			if r.n > 0 && l.w.now().Sub(start) >= budget {
				break
			}
			raw, err := st.Export(ctx, metricstore.Raw, metricstore.Scope{HostID: host, ContainerID: id},
				time.UnixMilli(fromMs-2*rMs+1), time.UnixMilli(toMs))
			switch {
			case errors.Is(err, metricstore.ErrInvalidRequest):
				r.refused++
				l.log.Error("rollup refused a container's chunk", logging.ContainerID(id), slog.Int64("from_unix", fromMs/1000),
					slog.Int64("to_unix", toMs/1000), slog.Any("error", err))
			case err != nil:
				return ioResult{kind: ioRollup, err: err}
			default:
				out = append(out, aggregate(raw, fromMs, toMs, rMs)...)
			}
			r.n++
		}
		for _, g := range groupImports(out, maxBytes) {
			err := st.Import(ctx, metricstore.Rollup, g)
			switch {
			case errors.Is(err, metricstore.ErrInvalidRequest):
				seen := map[string]bool{}
				for _, s := range g {
					seen[s.Scope.ContainerID] = true
				}
				r.refused += len(seen)
				l.log.Error("rollup tier refused an import; its containers are skipped for the step", slog.Int("containers", len(seen)),
					slog.Int64("from_unix", fromMs/1000), slog.Int64("to_unix", toMs/1000), slog.Any("error", err))
			case err != nil:
				return ioResult{kind: ioRollup, err: err}
			default:
				r.imported, r.end = true, l.w.now()
			}
		}
		return r
	}
}
