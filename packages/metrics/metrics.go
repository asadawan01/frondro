// Package metrics is a stdlib Prometheus text-exposition registry (format 0.0.4) shared
// by the agent and the backend (L1_SCOPE.md §3.7). A name ending in _total is a counter,
// any other name is a gauge. A family is either unlabelled (one sample) or a labelled vector
// whose label names are limited to host_id, reason, status and state (L1_DESIGN.md §6.6; state
// is the archive collector's, L1 🔶22); each distinct value tuple is one series.
//
// The metric names live only in catalogue.go, and each process registers only the metrics
// it owns (NewAgent, NewBackend). Label values are the caller's: the host registry and closed
// enums, so cardinality stays N × a few (spec L1-M2-X06 D7). This package opens no socket; a
// binary that serves metrics mounts Registry.Handler on its own HTTP server.
package metrics

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// ContentType is the Prometheus text exposition format 0.0.4 media type.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

var validName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)

// Counter is a monotonically increasing uint64.
type Counter struct{ v atomic.Uint64 }

// Inc adds 1.
func (c *Counter) Inc() { c.v.Add(1) }

// Add adds n.
func (c *Counter) Add(n uint64) { c.v.Add(n) }

// Value returns the current count.
func (c *Counter) Value() uint64 { return c.v.Load() }

// Gauge is an int64 that can move in both directions.
type Gauge struct{ v atomic.Int64 }

// Set replaces the value.
func (g *Gauge) Set(n int64) { g.v.Store(n) }

// Inc adds 1.
func (g *Gauge) Inc() { g.v.Add(1) }

// Dec subtracts 1.
func (g *Gauge) Dec() { g.v.Add(-1) }

// Add adds n, which may be negative.
func (g *Gauge) Add(n int64) { g.v.Add(n) }

// Value returns the current value.
func (g *Gauge) Value() int64 { return g.v.Load() }

// Label is a label name. The API accepts only these four (L1_SCOPE.md §3.7; design §6.6).
// Values come from the host registry and closed enums, chosen by the caller (spec L1-M2-X06 D7).
type Label string

// The only label names a vector may register.
const (
	LabelHostID Label = "host_id"
	LabelReason Label = "reason"
	LabelStatus Label = "status"
	// LabelState is the archive collector's closed set: following, backfilling, drained,
	// over_cap (L1 🔶22; spec L1-M8-A07 §6.2).
	LabelState Label = "state"
)

// maxLabels is the size of the closed label set, so a value tuple fits a [maxLabels]string key.
const maxLabels = 4

func allowedLabel(l Label) bool {
	return l == LabelHostID || l == LabelReason || l == LabelStatus || l == LabelState
}

// vec is a family partitioned by label values. Its mutex covers only the map lookup or insert
// and the copy taken for rendering; the children are atomic.
type vec[T any] struct {
	name   string
	labels []Label

	mu     sync.Mutex
	series map[[maxLabels]string]*T
}

// init validates labels and readies v; the vector is never copied after it.
func (v *vec[T]) init(name string, labels []Label) {
	if len(labels) == 0 {
		panic(fmt.Sprintf("metrics: labelled metric %q needs at least one label", name))
	}
	for i, l := range labels {
		if !allowedLabel(l) {
			panic(fmt.Sprintf("metrics: %q: label %q is not one of host_id, reason, status, state", name, l))
		}
		if slices.Contains(labels[:i], l) {
			panic(fmt.Sprintf("metrics: %q: label %q is repeated", name, l))
		}
	}
	v.name, v.labels, v.series = name, slices.Clone(labels), map[[maxLabels]string]*T{}
}

func (v *vec[T]) with(values []string) *T {
	if len(values) != len(v.labels) {
		panic(fmt.Sprintf("metrics: %q: got %d label values, want %d (%v)", v.name, len(values), len(v.labels), v.labels))
	}
	var key [maxLabels]string
	copy(key[:], values)
	v.mu.Lock()
	defer v.mu.Unlock()
	child, ok := v.series[key]
	if !ok {
		child = new(T)
		v.series[key] = child
	}
	return child
}

// del removes the series for values and reports whether it existed. It panics on a wrong arity,
// as with does.
func (v *vec[T]) del(values []string) bool {
	if len(values) != len(v.labels) {
		panic(fmt.Sprintf("metrics: %q: got %d label values, want %d (%v)", v.name, len(values), len(v.labels), v.labels))
	}
	var key [maxLabels]string
	copy(key[:], values)
	v.mu.Lock()
	defer v.mu.Unlock()
	_, ok := v.series[key]
	delete(v.series, key)
	return ok
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// write renders one line per series, sorted by value tuple, labels in registration order.
func (v *vec[T]) write(b *strings.Builder, value func(*T) string) {
	type row struct {
		key   [maxLabels]string
		child *T
	}
	v.mu.Lock()
	rows := make([]row, 0, len(v.series))
	for k, c := range v.series {
		rows = append(rows, row{k, c})
	}
	v.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool { return slices.Compare(rows[i].key[:], rows[j].key[:]) < 0 })
	for _, r := range rows {
		b.WriteString(v.name)
		b.WriteByte('{')
		for i, l := range v.labels {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(string(l))
			b.WriteString(`="`)
			b.WriteString(labelEscaper.Replace(r.key[i]))
			b.WriteByte('"')
		}
		b.WriteString("} ")
		b.WriteString(value(r.child))
		b.WriteByte('\n')
	}
}

// CounterVec is a counter family partitioned by label values; each distinct value tuple is
// one series.
type CounterVec struct{ vec[Counter] }

// With returns the series for values (one per label, in registration order), creating it at
// 0 on first use. The pointer is stable until Delete is called with the same values; callers do
// not cache it across a Delete (a later With creates a fresh series at 0). It panics when
// len(values) != len(labels). Safe for concurrent use.
func (v *CounterVec) With(values ...string) *Counter { return v.with(values) }

// Delete removes the series for values and reports whether it existed, so a host the registry
// no longer holds stops being exported (spec L1-M3-B14 D10). A later With creates a fresh series
// at 0. It panics when len(values) != len(labels), as With does. Safe for concurrent use; it
// takes only the vector's own lock.
func (v *CounterVec) Delete(values ...string) bool { return v.del(values) }

// GaugeVec is a gauge family partitioned by label values; each distinct value tuple is one
// series.
type GaugeVec struct{ vec[Gauge] }

// With returns the series for values, as CounterVec.With does.
func (v *GaugeVec) With(values ...string) *Gauge { return v.with(values) }

// Delete removes the series for values, as CounterVec.Delete does.
func (v *GaugeVec) Delete(values ...string) bool { return v.del(values) }

type family struct {
	name, help, kind string
	labels           []Label                  // nil when unlabelled
	write            func(b *strings.Builder) // the family's sample lines; none for an empty vector
}

// Registry holds a fixed set of metric families.
type Registry struct {
	mu       sync.Mutex
	families map[string]family
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{families: map[string]family{}}
}

func mustCounterName(name string) {
	if !strings.HasSuffix(name, "_total") {
		panic(fmt.Sprintf("metrics: counter %q must end in _total", name))
	}
}

func mustGaugeName(name string) {
	if strings.HasSuffix(name, "_total") {
		panic(fmt.Sprintf("metrics: gauge %q must not end in _total", name))
	}
}

func formatCounter(c *Counter) string { return strconv.FormatUint(c.Value(), 10) }

func formatGauge(g *Gauge) string { return strconv.FormatInt(g.Value(), 10) }

func unlabelled(name, value string, b *strings.Builder) {
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(value)
	b.WriteByte('\n')
}

// Counter registers a counter. It panics on an invalid name, a name without the _total
// suffix, or a duplicate: registration is a start-up programmer error.
func (r *Registry) Counter(name, help string) *Counter {
	mustCounterName(name)
	c := &Counter{}
	r.register(family{name: name, help: help, kind: "counter", write: func(b *strings.Builder) {
		unlabelled(name, formatCounter(c), b)
	}})
	return c
}

// Gauge registers a gauge. It panics on an invalid name, a _total suffix, or a duplicate.
func (r *Registry) Gauge(name, help string) *Gauge {
	mustGaugeName(name)
	g := &Gauge{}
	r.register(family{name: name, help: help, kind: "gauge", write: func(b *strings.Builder) {
		unlabelled(name, formatGauge(g), b)
	}})
	return g
}

// CounterVec registers a labelled counter. It panics on an invalid name, a name without the
// _total suffix, a duplicate family, no labels, a label outside the four, or a repeated label.
func (r *Registry) CounterVec(name, help string, labels ...Label) *CounterVec {
	mustCounterName(name)
	v := &CounterVec{}
	v.init(name, labels)
	r.register(family{name: name, help: help, kind: "counter", labels: v.labels, write: func(b *strings.Builder) {
		v.write(b, formatCounter)
	}})
	return v
}

// GaugeVec registers a labelled gauge: as CounterVec, but the name must not end in _total.
func (r *Registry) GaugeVec(name, help string, labels ...Label) *GaugeVec {
	mustGaugeName(name)
	v := &GaugeVec{}
	v.init(name, labels)
	r.register(family{name: name, help: help, kind: "gauge", labels: v.labels, write: func(b *strings.Builder) {
		v.write(b, formatGauge)
	}})
	return v
}

func (r *Registry) register(f family) {
	if !validName.MatchString(f.name) {
		panic(fmt.Sprintf("metrics: invalid metric name %q", f.name))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.families[f.name]; dup {
		panic(fmt.Sprintf("metrics: duplicate metric %q", f.name))
	}
	r.families[f.name] = f
}

var helpEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`)

// WriteText renders every family, sorted by name, as # HELP, # TYPE and its sample lines: one
// for an unlabelled family, one per series for a vector, none for a vector with no series yet.
func (r *Registry) WriteText(w io.Writer) error {
	r.mu.Lock()
	fams := make([]family, 0, len(r.families))
	for _, f := range r.families {
		fams = append(fams, f)
	}
	r.mu.Unlock()
	sort.Slice(fams, func(i, j int) bool { return fams[i].name < fams[j].name })

	var b strings.Builder
	for _, f := range fams {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", f.name, helpEscaper.Replace(f.help), f.name, f.kind)
		f.write(&b)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// Handler serves the exposition to any method with 200 and ContentType.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var buf bytes.Buffer
		_ = r.WriteText(&buf) // a bytes.Buffer write cannot fail
		w.Header().Set("Content-Type", ContentType)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
	})
}
