package metricstore

import (
	"errors"
	"math/rand/v2"
	"regexp"
	"strings"
	"testing"
	"time"
)

// U5 (AC5) — the builder's texts are pinned, and every query it would not send is refused, never
// clamped (D21, D23). Rate carries its empty-window guard (L2-M2-B08 T3, AC3; D10).
func TestRangeQuery(t *testing.T) {
	sel := `{host_id="h_a",container_id="` + cid + `"}`
	if got, err := selector(scopeA); err != nil || got != sel {
		t.Errorf("selector = %q, %v; want %q", got, err, sel)
	}
	for f, want := range map[Func]string{
		Rate: `rate(container_cpu_usage_seconds_total` + sel + `[60s]) if count_over_time(container_cpu_usage_seconds_total` +
			sel + `[60s])`,
		AvgOverTime:  `avg_over_time(container_cpu_usage_seconds_total` + sel + `[60s])`,
		MaxOverTime:  `max_over_time(container_cpu_usage_seconds_total` + sel + `[60s])`,
		LastOverTime: `last_over_time(container_cpu_usage_seconds_total` + sel + `[60s])`,
		RateMax:      `rollup_rate(container_cpu_usage_seconds_total` + sel + `[60s], "max")`, // L2-M2-B05 E1
	} {
		q := rateQuery()
		q.Func = f
		if got, err := expr(q); err != nil || got != want {
			t.Errorf("%v: %q, %v; want %q", f, got, err, want)
		}
	}
	last := rateQuery()
	last.Func, last.Name = LastOverTime, "container_online_cpus"
	if got, _ := expr(last); got != `last_over_time(container_online_cpus`+sel+`[60s])` {
		t.Errorf("pinned last_over_time text: %q", got)
	}
	top := rateQuery()
	top.Step, top.Start, top.End = time.Second, t0, t0.Add(29999*time.Second)
	if err := top.Validate(); err != nil {
		t.Errorf("30000 points: %v; want accepted", err)
	}
	for name, mutate := range map[string]func(*RangeQuery){
		"func 0":           func(q *RangeQuery) { q.Func = 0 },
		"func 6":           func(q *RangeQuery) { q.Func = 6 },
		"bad name":         func(q *RangeQuery) { q.Name = "a-b" },
		"bad scope":        func(q *RangeQuery) { q.Scope.ContainerID = "abc" },
		"window 0":         func(q *RangeQuery) { q.Window = 0 },
		"window 500ms":     func(q *RangeQuery) { q.Window = 500 * time.Millisecond },
		"window 1.5s":      func(q *RangeQuery) { q.Window = 1500 * time.Millisecond },
		"window 367d":      func(q *RangeQuery) { q.Window = 367 * 24 * time.Hour },
		"step 0":           func(q *RangeQuery) { q.Step = 0 },
		"step 500ms":       func(q *RangeQuery) { q.Step = 500 * time.Millisecond },
		"step 1.5s":        func(q *RangeQuery) { q.Step = 1500 * time.Millisecond },
		"step 367d":        func(q *RangeQuery) { q.Step = 367 * 24 * time.Hour },
		"start after end":  func(q *RangeQuery) { q.Start, q.End = q.End, q.Start },
		"start misaligned": func(q *RangeQuery) { q.Start = q.Start.Add(time.Second) },
		"end misaligned":   func(q *RangeQuery) { q.End = q.End.Add(time.Millisecond) },
		"before the epoch": func(q *RangeQuery) { q.Start = time.Unix(-60, 0) },
		"30001 points":     func(q *RangeQuery) { q.Step, q.Start, q.End = time.Second, t0, t0.Add(30000*time.Second) },
	} {
		q := rateQuery()
		mutate(&q)
		if got, err := expr(q); !errors.Is(err, ErrInvalidRequest) || got != "" {
			t.Errorf("%s: %q, %v; want ErrInvalidRequest and no text", name, got, err)
		}
	}
}

var pinnedSelector = regexp.MustCompile(`^\{host_id="([A-Za-z0-9_-]{1,64})",container_id="([0-9a-f]{64})"\}$`)

// U6 (AC1; L2-M2-B08 T4, AC3) — the Done-when's fuzz: for any pair of ids, every selector the
// builder emits is the one pinned {host_id, container_id} selector holding those ids (Rate's guard
// repeats it), or it refuses with no text. The seeds (a hostile set and 10,000 fixed-seed pairs) run
// under go test; -fuzz explores further.
func FuzzScopePin(f *testing.F) {
	hostile := []string{`"`, `\`, `{`, `}`, `,`, `=~`, `|`, `.*`, "\n", "", strings.Repeat("a", 65), strings.ToUpper(cid),
		"é", `h",container_id=~".*`, `x"}or{y="z`, "h_a", cid}
	for _, h := range hostile {
		for _, c := range hostile {
			f.Add(h, c)
		}
	}
	const valid, hex, hostileChars = "abcXYZ019_-", "0123456789abcdef", `"\{},=~|.*` + "\n é}"
	rng := rand.New(rand.NewPCG(1, 2))        //nolint:gosec // G404: a fixed seed makes the seed corpus reproducible; nothing secret
	gen := func(clean string, n int) string { // half the strings also draw from the hostile set
		r := []rune(clean)
		if rng.IntN(2) == 0 {
			r = append(r, []rune(hostileChars)...)
		}
		b := make([]rune, n)
		for i := range b {
			b[i] = r[rng.IntN(len(r))]
		}
		return string(b)
	}
	for range 10_000 {
		host := gen(valid, rng.IntN(71))
		container := gen(hex, 62+rng.IntN(4))
		if rng.IntN(4) == 0 {
			container = gen(valid+hostileChars, rng.IntN(71))
		}
		f.Add(host, container)
	}
	f.Fuzz(func(t *testing.T, host, container string) {
		s := Scope{HostID: host, ContainerID: container}
		q := rateQuery()
		q.Scope = s
		sel, serr := selector(s)
		text, eerr := expr(q)
		if s.Validate() != nil {
			if !errors.Is(serr, ErrInvalidRequest) || !errors.Is(eerr, ErrInvalidRequest) || sel != "" || text != "" {
				t.Fatalf("invalid scope %q: selector %q, %v; expr %q, %v; want refusals", s, sel, serr, text, eerr)
			}
			return
		}
		m := pinnedSelector.FindStringSubmatch(sel)
		if serr != nil || eerr != nil || m == nil || m[1] != host || m[2] != container {
			t.Fatalf("valid scope %q: selector %q, %v; expr %q, %v; want the pinned selector", s, sel, serr, text, eerr)
		}
		b := "container_cpu_usage_seconds_total" + sel + "[60s]"
		if text != "rate("+b+") if count_over_time("+b+")" || strings.Count(text, sel) != 2 ||
			strings.Count(text, "{") != 2 || strings.Count(text, "}") != 2 {
			t.Fatalf("scope %q: %q; want the guarded rate whose every brace group is %q", s, text, sel)
		}
	})
}
