package main

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
)

// The Go reference the rollup is compared against (L2-M1-B03 D23, §6.12): the spike's reference
// (scripts/spikes/victoriametrics-fit/rollup_test.go) restated over one export, generalised to R
// and to D4/D22's rules. It calls nothing of rollup.go. Equality has D29's two levels: D-180 at
// the writer's imports, and D-180 with CPU seconds at the store's precision on read-back.

type refKey struct {
	name, labels string
	t            int64 // ms
}

func refLabels(s metricstore.Series) string {
	parts := []string{"host_id=" + s.Scope.HostID, "container_id=" + s.Scope.ContainerID}
	for _, k := range slices.Sorted(maps.Keys(s.Labels)) {
		parts = append(parts, k+"="+s.Labels[k])
	}
	return strings.Join(parts, ",")
}

func refWindowEnd(ms, rMs int64) int64 {
	if ms%rMs == 0 {
		return ms
	}
	return (ms/rMs + 1) * rMs
}

// refRemoveCounterResets is the spike's cumulative correction, monotone clamp included.
func refRemoveCounterResets(vs []float64) []float64 {
	out := make([]float64, len(vs))
	var corr float64
	for i, v := range vs {
		if i > 0 {
			if prev := vs[i-1]; v < prev {
				if (prev-v)*8 < prev {
					corr += prev - v
				} else {
					corr += prev
				}
			}
		}
		out[i] = v + corr
		if i > 0 && out[i] < out[i-1] {
			out[i] = out[i-1]
		}
	}
	return out
}

// referenceRollup is every rollup point over windows ending in (fromMs, toMs], from raw: one export
// of [fromMs − 2R + 1, toMs] or wider. A window or series with no input has no key.
func referenceRollup(raw []metricstore.Series, fromMs, toMs, rMs int64) map[refKey]float64 {
	type win struct {
		memSum, memMax, peak, rawPeak float64
		memN                          int
		hasMax, hasPeak, hasRawPeak   bool
	}
	wins := map[string]map[int64]*win{} // label set → window end
	get := func(lk string, t int64) *win {
		m := wins[lk]
		if m == nil {
			m = map[int64]*win{}
			wins[lk] = m
		}
		if m[t] == nil {
			m[t] = &win{}
		}
		return m[t]
	}
	out := map[refKey]float64{}
	in := func(ms int64) bool { return ms > fromMs && ms <= toMs }
	for _, s := range raw {
		lk := refLabels(s)
		for _, p := range s.Samples {
			if !in(p.UnixMilli) {
				continue
			}
			t := refWindowEnd(p.UnixMilli, rMs)
			switch s.Name {
			case seriesCPU, seriesLimit, seriesRx, seriesTx, seriesCPUs:
				out[refKey{s.Name, lk, t}] = p.Value // sorted: the last one stays
			case seriesMemory:
				w := get(lk, t)
				w.memSum += p.Value
				w.memN++
				if !w.hasMax || p.Value > w.memMax {
					w.memMax, w.hasMax = p.Value, true
				}
			case seriesMemPeak:
				if w := get(lk, t); !w.hasMax || p.Value > w.memMax {
					w.memMax, w.hasMax = p.Value, true
				}
			case seriesCPUPeak:
				if w := get(lk, t); !w.hasRawPeak || p.Value > w.rawPeak {
					w.rawPeak, w.hasRawPeak = p.Value, true
				}
			}
		}
		if s.Name != seriesCPU {
			continue
		}
		vs := make([]float64, len(s.Samples))
		for i, p := range s.Samples {
			vs[i] = p.Value
		}
		cv := refRemoveCounterResets(vs)
		for i := 1; i < len(cv); i++ {
			a, b := s.Samples[i-1].UnixMilli, s.Samples[i].UnixMilli
			if !in(b) || b-a > 2*rMs {
				continue
			}
			r := (cv[i] - cv[i-1]) / (float64(b-a) / 1e3)
			if w := get(lk, refWindowEnd(b, rMs)); !w.hasPeak || r > w.peak {
				w.peak, w.hasPeak = r, true
			}
		}
	}
	for lk, m := range wins {
		for t, w := range m {
			if w.memN > 0 {
				out[refKey{rollupMemAvg, lk, t}] = w.memSum / float64(w.memN)
			}
			if w.hasMax {
				out[refKey{rollupMemMax, lk, t}] = w.memMax
			}
			switch {
			case w.hasPeak && w.hasRawPeak:
				out[refKey{rollupPeak, lk, t}] = math.Max(100*w.peak, w.rawPeak)
			case w.hasPeak:
				out[refKey{rollupPeak, lk, t}] = 100 * w.peak
			case w.hasRawPeak:
				out[refKey{rollupPeak, lk, t}] = w.rawPeak
			}
		}
	}
	return out
}

// level is where a rollup is compared (D29, §6.12): the writer's imports, or the rollup tier's
// read-back.
type level string

const (
	lvlImported level = "writer level"
	lvlStored   level = "store level"
)

// storeRelTol bounds container_cpu_usage_seconds_total at lvlStored (D29, V3): one pass through
// the pinned store truncates a non-integer value to a mantissa of at least 10¹², losing less than
// 1e-12 of it; the factor 2 covers float64 rounding in the conversion.
const storeRelTol = 2e-12

// rollupPoints keys every point of one read-back of the rollup tier; a second point at one key is
// an error.
func rollupPoints(series []metricstore.Series) (map[refKey]float64, []string) {
	got := map[refKey]float64{}
	var errs []string
	for _, s := range series {
		for _, p := range s.Samples {
			k := refKey{s.Name, refLabels(s), p.UnixMilli}
			if _, ok := got[k]; ok {
				errs = append(errs, fmt.Sprintf("a second point at %v", k))
			}
			got[k] = p.Value
		}
	}
	return got, errs
}

// importedPoints keys every point of the writer's rollup imports. A key imported again by a later
// import (D7's rewrite) must carry bit-identical values; a repeat with other bits, or a key twice
// in one import, is returned as a difference.
func importedPoints(imports [][]metricstore.Series) (map[refKey]float64, []string) {
	got := map[refKey]float64{}
	var errs []string
	for i, im := range imports {
		this := map[refKey]bool{}
		for _, s := range im {
			for _, p := range s.Samples {
				k := refKey{s.Name, refLabels(s), p.UnixMilli}
				g, again := got[k]
				switch {
				case this[k]:
					errs = append(errs, fmt.Sprintf("%s@%d twice in import %d", k.name, k.t, i))
				case again && math.Float64bits(g) != math.Float64bits(p.Value):
					errs = append(errs, fmt.Sprintf("%s@%d imported as %v, then rewritten as %v; want the rewrite bit-identical", k.name, k.t, g, p.Value))
				}
				this[k], got[k] = true, p.Value
			}
		}
	}
	return got, errs
}

// diffRollup is D29's equality at lvl (§6.12): the same key set; :avg and the peak within 1e-9
// relative; container_cpu_usage_seconds_total within storeRelTol at lvlStored; every other value,
// and CPU seconds at lvlImported, bitwise (D-180). It returns at most a few differences.
func diffRollup(got, want map[refKey]float64, lvl level) []string {
	var out []string
	add := func(format string, args ...any) {
		if len(out) < 8 {
			out = append(out, fmt.Sprintf(format, args...))
		}
	}
	for k, w := range want {
		g, ok := got[k]
		switch {
		case !ok:
			add("missing %s@%d (%s) = %v", k.name, k.t, k.labels, w)
		case k.name == rollupMemAvg || k.name == rollupPeak:
			if math.Abs(g-w) > 1e-9*math.Max(math.Abs(g), math.Abs(w)) {
				add("%s@%d = %v; want %v within 1e-9", k.name, k.t, g, w)
			}
		case lvl == lvlStored && k.name == rollupCPU:
			if math.Abs(g-w) > storeRelTol*math.Abs(w) {
				add("%s@%d = %v; want %v within %v relative", k.name, k.t, g, w, storeRelTol)
			}
		case math.Float64bits(g) != math.Float64bits(w):
			add("%s@%d = %v; want %v bitwise", k.name, k.t, g, w)
		}
	}
	for k, g := range got {
		if _, ok := want[k]; !ok {
			add("extra %s@%d (%s) = %v", k.name, k.t, k.labels, g)
		}
	}
	return out
}

// checkRollup fails t unless got equals the reference at lvl: at lvlImported, got is the writer's
// imports (importedPoints); at lvlStored, one read-back of the rollup tier (rollupPoints).
func checkRollup(t *testing.T, what string, got [][]metricstore.Series, want map[refKey]float64, lvl level) {
	t.Helper()
	var pts map[refKey]float64
	var errs []string
	if lvl == lvlStored {
		pts, errs = rollupPoints(slices.Concat(got...))
	} else {
		pts, errs = importedPoints(got)
	}
	for _, e := range errs {
		t.Errorf("%s, %s: %s", what, lvl, e)
	}
	for _, d := range diffRollup(pts, want, lvl) {
		t.Errorf("%s, %s: %s", what, lvl, d)
	}
}
