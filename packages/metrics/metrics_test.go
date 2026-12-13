package metrics

import (
	"errors"
	"fmt"
	"maps"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
)

// T1 (spec L1-M2-X06) — the served metric set is exactly L1_SCOPE.md §3.7, names and label
// sets, parsed from the scope document: the agent, backend and archiver registries are disjoint,
// together register every family once with each sample at 0, a counter is exactly a _total
// name, and each family's labels are its scope annotation (AC1; D1, D4, D14). The block is read from
// testdata/l1-scope-3.7.md, the excerpt of L1_SCOPE.md §3.7 that release/corpus keeps equal to the
// scope (X07-T6, L2-M4-X07 D10).
func TestMetricSetMatchesScope(t *testing.T) {
	want := readScopeBlock(t, "testdata/l1-scope-3.7.md")
	served, problems := serveAll(l1Registries())
	for _, p := range append(problems, scopeMismatches(want, served)...) {
		t.Error(p)
	}
}

// M1 (spec L2-M1-B02 D5, S8) — NewMetricsWriter() serves exactly the fenced block inside
// L2_SCOPE.md §3.7, under the same conventions, and no family an L1 registry serves. The block is
// read from testdata/l2-scope-3.7.md, the excerpt release/corpus keeps equal to the scope (X07-T7,
// L2-M4-X07 D10).
func TestMetricsWriterSetMatchesScope(t *testing.T) {
	want := readScopeBlock(t, "testdata/l2-scope-3.7.md")
	regs := l1Registries()
	regs["metrics-writer"] = NewMetricsWriter().Registry
	all, problems := serveAll(regs)
	writer := map[string]*Registry{}
	for fam, reg := range all {
		if reg == regs["metrics-writer"] {
			writer[fam] = reg
		}
	}
	for _, p := range append(problems, scopeMismatches(want, writer)...) {
		t.Error(p)
	}
}

// M2 (spec L2-M1-B02 D5) — the negative control: the §3.7 bound refuses a later section's
// fence, and the comparison reports an extra name, a differing label set, a missing name and a
// family two registries serve.
func TestMetricsWriterScopeCheckFires(t *testing.T) {
	later := "### 3.7 Observability\n\nProse only.\n\n## 4. Out of scope\n\n```text\nx_total {host_id}\n```\n"
	if _, err := scopeBlock([]byte(later)); err == nil || !strings.Contains(err.Error(), "no fenced block in §3.7") {
		t.Errorf("a fence after §3.7: %v; want no fenced block in §3.7", err)
	}
	want, err := scopeBlock([]byte("#### 3.6\n```text\nnot_this\n```\n### 3.7 X\n```text\nw_total {host_id}\nv {host_id, reason}\n```\n"))
	if err != nil || len(want) != 2 {
		t.Fatalf("a well-formed §3.7 block: %v, %v", want, err)
	}
	registry := func(build func(r *Registry)) *Registry { r := NewRegistry(); build(r); return r }
	extra := registry(func(r *Registry) {
		r.CounterVec("w_total", "h", LabelHostID)
		r.GaugeVec("v", "h", LabelHostID, LabelReason)
		r.Counter("surplus_total", "h")
	})
	labels := registry(func(r *Registry) {
		r.CounterVec("w_total", "h", LabelHostID, LabelReason)
		r.GaugeVec("v", "h", LabelHostID, LabelReason)
	})
	twice := func() *Registry { return registry(func(r *Registry) { r.Counter("shared_total", "h") }) }
	for name, c := range map[string]struct {
		regs map[string]*Registry
		says string
	}{
		"extra name":   {map[string]*Registry{"w": extra}, "not in scope §3.7: [surplus_total]"},
		"label set":    {map[string]*Registry{"w": labels}, "w_total registers labels"},
		"served twice": {map[string]*Registry{"w": twice(), "agent": twice()}, "shared_total served by both"},
		"missing":      {map[string]*Registry{"w": NewRegistry()}, "scope §3.7 metric v is not served"},
	} {
		served, problems := serveAll(c.regs)
		if got := strings.Join(append(problems, scopeMismatches(want, served)...), "\n"); !strings.Contains(got, c.says) {
			t.Errorf("%s: %q; want a problem saying %q", name, got, c.says)
		}
	}
}

func l1Registries() map[string]*Registry {
	return map[string]*Registry{"agent": NewAgent().Registry, "backend": NewBackend().Registry, "archiver": NewArchiver().Registry}
}

func readScopeBlock(t *testing.T, path string) map[string]map[string]bool {
	t.Helper()
	doc, err := os.ReadFile(path) //nolint:gosec // G304: a committed scope document
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	want, err := scopeBlock(doc)
	if err != nil {
		t.Fatalf("%s: %v — fix this parser, do not delete the check", path, err)
	}
	return want
}

var scopeEntry = regexp.MustCompile(`^\s*([a-zA-Z_:][a-zA-Z0-9_:]*)\s*(?:\{([^}]*)\})?`)

// scopeBlock parses the first fenced block inside §3.7 — from the "### 3.7" heading to the next
// heading of any level, so a later section's fence is never read — into name → label set.
func scopeBlock(doc []byte) (map[string]map[string]bool, error) {
	lines := strings.Split(strings.ReplaceAll(string(doc), "\r\n", "\n"), "\n")
	start := slices.IndexFunc(lines, func(l string) bool { return strings.HasPrefix(l, "### 3.7") })
	if start < 0 {
		return nil, errors.New("no ### 3.7 heading")
	}
	var block []string
	inFence, closed := false, false
scan:
	for _, l := range lines[start+1:] {
		switch {
		case strings.HasPrefix(l, "```") && inFence:
			closed = true
			break scan
		case strings.HasPrefix(l, "```"):
			inFence = true
		case inFence:
			block = append(block, l)
		case strings.HasPrefix(l, "#"):
			break scan
		}
	}
	if !closed {
		return nil, errors.New("no fenced block in §3.7")
	}
	want := map[string]map[string]bool{}
	for _, line := range block {
		if strings.TrimSpace(line) == "" {
			continue
		}
		m := scopeEntry.FindStringSubmatch(line)
		if m == nil {
			return nil, fmt.Errorf("§3.7 line %q is not `name [{labels}] [note]`", line)
		}
		labels := map[string]bool{}
		for _, l := range strings.Split(m[2], ",") {
			if l = strings.TrimSpace(l); l != "" {
				labels[l] = true
			}
		}
		want[m[1]] = labels
	}
	if len(want) == 0 {
		return nil, errors.New("the §3.7 block holds no metric names")
	}
	return want, nil
}

var exposedSample = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})? (\S+)$`)

// serveAll renders every registry and returns family → its registry, with every breach of the
// conventions: the 0.0.4 content type, a family two registries serve, a counter that is not
// exactly a _total name, a sample not 0 at registration, a malformed line.
func serveAll(regs map[string]*Registry) (map[string]*Registry, []string) {
	var problems []string
	served := map[string]*Registry{}
	owner := map[*Registry]string{}
	for _, name := range slices.Sorted(maps.Keys(regs)) {
		reg := regs[name]
		owner[reg] = name
		rec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
		if ct := rec.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
			problems = append(problems, fmt.Sprintf("%s Content-Type = %q, want the 0.0.4 text format", name, ct))
		}
		types := map[string]string{}
		for _, line := range strings.Split(strings.TrimSuffix(rec.Body.String(), "\n"), "\n") {
			fields := strings.Fields(line)
			switch m := exposedSample.FindStringSubmatch(line); {
			case line == "":
			case strings.HasPrefix(line, "# TYPE ") && len(fields) == 4:
				fam, kind := fields[2], fields[3]
				if prev, dup := served[fam]; dup {
					problems = append(problems, fmt.Sprintf("%s served by both %s and %s", fam, owner[prev], name))
				}
				served[fam], types[fam] = reg, kind
				if (kind == "counter") != strings.HasSuffix(fam, "_total") {
					problems = append(problems, fmt.Sprintf("%s has TYPE %q; want counter iff the name ends in _total", fam, kind))
				}
			case strings.HasPrefix(line, "# HELP "):
			case m != nil && types[m[1]] != "":
				if m[3] != "0" {
					problems = append(problems, fmt.Sprintf("%s: want 0 at registration", line))
				}
			default:
				problems = append(problems, fmt.Sprintf("%s: malformed exposition line, or a sample before its TYPE: %q", name, line))
			}
		}
	}
	return served, problems
}

// scopeMismatches is every scope name not served, every served name not in scope, and every
// family whose labels differ from its scope annotation.
func scopeMismatches(want map[string]map[string]bool, served map[string]*Registry) []string {
	var problems, extra []string
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if _, ok := served[name]; !ok {
			problems = append(problems, fmt.Sprintf("scope §3.7 metric %s is not served", name))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(served)) {
		labels, ok := want[name]
		if !ok {
			extra = append(extra, name)
			continue
		}
		reg := served[name]
		got := map[string]bool{}
		for _, l := range reg.families[name].labels {
			got[string(l)] = true
		}
		if !sameSet(got, labels) {
			problems = append(problems, fmt.Sprintf("%s registers labels %v; scope §3.7 annotates %v", name, reg.families[name].labels, labels))
		}
	}
	if len(extra) > 0 {
		problems = append(problems, fmt.Sprintf("served metrics not in scope §3.7: %v", extra))
	}
	return problems
}

func sameSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

func render(t *testing.T, r *Registry) string {
	t.Helper()
	var b strings.Builder
	if err := r.WriteText(&b); err != nil {
		t.Fatalf("WriteText: %v", err)
	}
	return b.String()
}

// T2, T3 — values move as rendered text, HELP stays one line, and off-convention
// registration fails loudly at start-up. L1-M2-X06 T2-T4: labelled families render one
// escaped line per series in a fixed order, and the label API refuses anything outside the
// three names (AC1, AC2; D5, D15).
func TestRegistry(t *testing.T) {
	t.Run("values_move", func(t *testing.T) {
		r := NewRegistry()
		c := r.Counter("c_total", "a\\b\nc")
		g := r.Gauge("g", "gauge")
		c.Add(3)
		c.Inc()
		g.Set(2)
		g.Dec()
		g.Dec()
		g.Dec()
		out := render(t, r)
		for _, want := range []string{"# HELP c_total a\\\\b\\nc\n", "\nc_total 4\n", "\ng -1\n"} {
			if !strings.Contains(out, want) {
				t.Errorf("exposition lacks %q:\n%s", want, out)
			}
		}
	})
	t.Run("labelled_exposition", func(t *testing.T) {
		r := NewRegistry()
		cv := r.CounterVec("req_total", "requests", LabelHostID, LabelReason)
		gv := r.GaugeVec("state", "state", LabelStatus, LabelHostID) // registration order, not alphabetical
		r.CounterVec("empty_total", "nothing yet", LabelHostID)
		cv.With("host_b", "x").Add(2)
		cv.With("", "y").Inc()
		cv.With("host_a", "x")
		cv.With("q\"b\\s\nl", "x").Inc()
		gv.With("online", "host_a").Set(1)
		gv.With("offline", "host_a").Set(0)
		want := `# HELP empty_total nothing yet
# TYPE empty_total counter
# HELP req_total requests
# TYPE req_total counter
req_total{host_id="",reason="y"} 1
req_total{host_id="host_a",reason="x"} 0
req_total{host_id="host_b",reason="x"} 2
req_total{host_id="q\"b\\s\nl",reason="x"} 1
# HELP state state
# TYPE state gauge
state{status="offline",host_id="host_a"} 0
state{status="online",host_id="host_a"} 1
`
		if got := render(t, r); got != want {
			t.Errorf("exposition:\n%s\nwant:\n%s", got, want)
		}
	})
	t.Run("labelled_concurrent", func(t *testing.T) {
		r := NewRegistry()
		v := r.CounterVec("c_total", "c", LabelHostID)
		var wg sync.WaitGroup
		for i := range 8 {
			host, n := "host_01", 1000
			if i%2 == 1 {
				host, n = "host_02", 500
			}
			wg.Go(func() {
				for j := range n {
					v.With(host).Inc()
					if j%100 == 0 {
						_ = r.WriteText(&strings.Builder{})
					}
				}
			})
		}
		wg.Wait()
		if got, want := render(t, r), "c_total{host_id=\"host_01\"} 4000\nc_total{host_id=\"host_02\"} 2000\n"; !strings.HasSuffix(got, "\n"+want) {
			t.Errorf("exposition after concurrent increments:\n%s\nwant it to end with:\n%s", got, want)
		}
	})
	t.Run("off_convention_panics", func(t *testing.T) {
		for label, register := range map[string]func(*Registry){
			"duplicate":                 func(r *Registry) { r.Counter("x_total", "h"); r.Counter("x_total", "h") },
			"counter_without_total":     func(r *Registry) { r.Counter("x", "h") },
			"gauge_with_total":          func(r *Registry) { r.Gauge("x_total", "h") },
			"invalid_name":              func(r *Registry) { r.Gauge("bad-name", "h") },
			"label_outside_set":         func(r *Registry) { r.CounterVec("x_total", "h", LabelHostID, Label("container_id")) },
			"no_labels":                 func(r *Registry) { r.GaugeVec("x", "h") },
			"repeated_label":            func(r *Registry) { r.CounterVec("x_total", "h", LabelHostID, LabelHostID) },
			"vec_counter_without_total": func(r *Registry) { r.CounterVec("x", "h", LabelHostID) },
			"vec_gauge_with_total":      func(r *Registry) { r.GaugeVec("x_total", "h", LabelStatus) },
			"wrong_arity":               func(r *Registry) { r.CounterVec("x_total", "h", LabelHostID).With("a", "b") },
		} {
			func() {
				defer func() {
					if recover() == nil {
						t.Errorf("%s: registration did not panic", label)
					}
				}()
				register(NewRegistry())
			}()
		}
	})
}

// T1 (spec L1-M3-B14) — Delete retires a series: it leaves the exposition, a second Delete
// reports false, and a later With recreates it at 0, on both vector kinds (AC4; D10).
func TestVecDelete(t *testing.T) {
	r := NewRegistry()
	cv := r.CounterVec("rej_total", "r", LabelHostID, LabelReason)
	gv := r.GaugeVec("st", "s", LabelHostID)
	cv.With("host_x", "a").Add(5)
	cv.With("host_a", "a").Inc()
	gv.With("host_x").Set(1)
	if !cv.Delete("host_x", "a") || !gv.Delete("host_x") {
		t.Fatal("Delete of a live series reported false")
	}
	if cv.Delete("host_x", "a") || gv.Delete("host_x") {
		t.Error("a second Delete reported true")
	}
	if got := render(t, r); strings.Contains(got, "host_x") || !strings.Contains(got, `rej_total{host_id="host_a",reason="a"} 1`) {
		t.Errorf("exposition after Delete:\n%s\nwant no host_x line and host_a untouched", got)
	}
	cv.With("host_x", "a")
	if got := render(t, r); !strings.Contains(got, `rej_total{host_id="host_x",reason="a"} 0`) {
		t.Errorf("exposition after a later With:\n%s\nwant host_x recreated at 0", got)
	}
}
