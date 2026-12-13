//go:build integration

package metricstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstoretest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// Both tiers, one pair per test binary, from the locally pinned image (D20). A missing Docker or
// image skips as "blocked", which is not a pass. Each case writes its own random container id.
const itLabel = "b01-metricstore-it"

var shared struct {
	once    sync.Once
	tiers   *metricstoretest.Tiers
	blocked string
	err     error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if t := shared.tiers; t != nil {
		t.Remove()
	}
	os.Exit(code)
}

// docker drives the CLI for metricstoretest; tests are the only place the CLI may run (Rule C).
func docker(timeout time.Duration, args ...string) (string, error) {
	if _, err := exec.LookPath("docker"); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: a fixed docker argv in a test (Rule C exempts tests)
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out.String(), nil
}

func stores(t *testing.T) *metricstoretest.Tiers {
	t.Helper()
	shared.once.Do(func() { shared.tiers, shared.blocked, shared.err = metricstoretest.Start(docker, itLabel) })
	switch {
	case shared.blocked != "":
		t.Skip("blocked: " + shared.blocked)
	case shared.err != nil:
		t.Fatalf("starting the stores: %v", shared.err)
	}
	return shared.tiers
}

func itClient(t *testing.T, tiers *metricstoretest.Tiers, passFile string) *Client {
	t.Helper()
	cfg, err := FromEnv(tiers.Env(passFile))
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func flush(t *testing.T, tiers *metricstoretest.Tiers) {
	t.Helper()
	for _, s := range []*metricstoretest.Store{tiers.Raw, tiers.Rollup} {
		if err := s.ForceFlush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

// eventually polls check for up to 15 s (visibility, measurements.md:269).
func eventually(t *testing.T, what string, check func() error) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if err = check(); err == nil {
			return
		}
	}
	t.Fatalf("%s within 15s: %v", what, err)
}

// gauge is a series on scope: n samples from start, step apart, value(i) each.
func gauge(name string, scope Scope, start time.Time, n int, step time.Duration, value func(i int) float64) Series {
	s := Series{Name: name, Scope: scope, Labels: map[string]string{"container_name": "b01-it"}}
	for i := range n {
		s.Samples = append(s.Samples, Sample{UnixMilli: start.Add(time.Duration(i) * step).UnixMilli(), Value: value(i)})
	}
	return s
}

// I1 (AC1, AC5) — import, query and export on both tiers of the pin, two hosts sharing one
// container id: every read names A's scope only, rate() of a 1/s counter is 1, and export is
// inclusive at both ends.
func TestImportQueryExport(t *testing.T) {
	tiers := stores(t)
	c := itClient(t, tiers, "")
	container := metricstoretest.RandomHex(32)
	a, b := Scope{HostID: "h_b01_a", ContainerID: container}, Scope{HostID: "h_b01_b", ContainerID: container}
	end := time.Now().Truncate(time.Minute).Add(-5 * time.Minute)
	start := end.Add(-5 * time.Minute)
	cpu, mem, avg := "container_cpu_usage_seconds_total", "container_memory_working_set_bytes", "container_memory_working_set_bytes:avg"
	raw := []Series{
		gauge(cpu, a, start, 301, time.Second, func(i int) float64 { return float64(i) }),
		gauge(mem, a, start, 301, time.Second, func(i int) float64 { return 100e6 + float64(i)*4096 }),
		gauge(cpu, b, start, 301, time.Second, func(i int) float64 { return 3 * float64(i) }),
		gauge(mem, b, start, 301, time.Second, func(i int) float64 { return 900e6 }),
	}
	rollup := []Series{
		gauge(avg, a, start.Add(time.Minute), 5, time.Minute, func(i int) float64 { return 200e6 + float64(i)*1e6 }),
		gauge(avg, b, start.Add(time.Minute), 5, time.Minute, func(i int) float64 { return 700e6 }),
	}
	if err := c.Import(t.Context(), Raw, raw); err != nil {
		t.Fatal(err)
	}
	if err := c.Import(t.Context(), Rollup, rollup); err != nil {
		t.Fatal(err)
	}
	flush(t, tiers)

	rate := RangeQuery{Func: Rate, Name: cpu, Scope: a, Window: time.Minute, Start: start.Add(time.Minute), End: end, Step: time.Minute}
	eventually(t, "rate() of A's counter", func() error {
		got, err := c.QueryRange(t.Context(), "i1", Raw, rate)
		if err != nil {
			return err
		}
		if len(got) != 1 || got[0].Scope != a || len(got[0].Samples) != 5 {
			return fmt.Errorf("%+v; want one series of A with 5 points", got)
		}
		for _, p := range got[0].Samples {
			if math.Abs(p.Value-1) > 1e-9 {
				return fmt.Errorf("rate %v at %d; want 1", p.Value, p.UnixMilli)
			}
		}
		return nil
	})

	t1, t3 := start.Add(10*time.Second), start.Add(12*time.Second)
	got, err := c.Export(t.Context(), Raw, a, t1, t3)
	if err != nil || len(got) != 2 {
		t.Fatalf("export A [t1, t3] = %+v, %v; want A's cpu and memory", got, err)
	}
	for _, s := range got {
		want := raw[0]
		if s.Name == mem {
			want = raw[1]
		}
		if s.Scope != a || s.Name != want.Name || !equalSamples(s.Samples, want.Samples[10:13]) {
			t.Errorf("export %s: %+v; want A's samples t1..t3 inclusive %+v", s.Name, s, want.Samples[10:13])
		}
	}

	last := RangeQuery{Func: LastOverTime, Name: avg, Scope: a, Window: time.Minute, Start: start.Add(time.Minute), End: end, Step: time.Minute}
	eventually(t, "A's rollup values", func() error {
		got, err := c.QueryRange(t.Context(), "i1", Rollup, last)
		if err != nil {
			return err
		}
		if len(got) != 1 || got[0].Scope != a || got[0].Name != avg || !equalSamples(got[0].Samples, rollup[0].Samples) {
			return fmt.Errorf("%+v; want A's rollup %+v", got, rollup[0].Samples)
		}
		return nil
	})
}

func equalSamples(got, want []Sample) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i].UnixMilli != want[i].UnixMilli || math.Abs(got[i].Value-want[i].Value) > 1e-9*math.Max(1, math.Abs(want[i].Value)) {
			return false
		}
	}
	return true
}

// I2 (AC1, AC3) — Usage on both fresh tiers; an ignored future sample is counted on its tier only;
// the pin's flags equal the limits the client mirrors (D23); a wrong password is ErrAuth after one
// counted retry.
func TestUsageAndAuth(t *testing.T) {
	tiers := stores(t)
	c := itClient(t, tiers, "")
	before := map[Tier]Usage{}
	for tier, retention := range map[Tier]string{Raw: "30d", Rollup: "100y"} { // E7 (L2-M2-B05 §6.2): each tier's -retentionPeriod
		u, err := c.Usage(t.Context(), tier)
		if err != nil || u.FloorBytes != 100000000 || u.ReadOnly || u.FreeBytes == 0 || u.Retention != retention {
			t.Fatalf("Usage(%s) = %+v, %v; want the pin's floor, writable, retention %s", tier, u, err, retention)
		}
		before[tier] = u
	}
	future := gauge("container_cpu_usage_seconds_total", Scope{HostID: "h_b01_a", ContainerID: metricstoretest.RandomHex(32)},
		time.Now().Add(400*24*time.Hour), 1, time.Second, func(int) float64 { return 1 })
	if err := c.Import(t.Context(), Raw, []Series{future}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the raw tier's big_timestamp count", func() error {
		u, err := c.Usage(t.Context(), Raw)
		if err != nil || u.IgnoredBigTimestamp < before[Raw].IgnoredBigTimestamp+1 {
			return fmt.Errorf("%+v, %v", u, err)
		}
		return nil
	})
	if u, err := c.Usage(t.Context(), Rollup); err != nil || u.IgnoredBigTimestamp != before[Rollup].IgnoredBigTimestamp {
		t.Errorf("rollup after a raw ignore: %+v, %v; want unchanged", u, err)
	}

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, tiers.Raw.URL+metricsPath, nil)
	req.SetBasicAuth(metricstoretest.User, tiers.Pass)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	flag := func(name string) string {
		m := regexp.MustCompile(`flag\{name="` + regexp.QuoteMeta(name) + `", value="([^"]*)"`).FindSubmatch(body)
		if m == nil {
			t.Fatalf("the pin prints no flag %s", name)
		}
		return string(m[1])
	}
	for name, want := range map[string]int{"search.maxPointsPerTimeseries": maxPointsPerTimeseries, "maxLabelsPerTimeseries": maxLabels,
		"maxLabelNameLen": maxLabelNameLen, "maxLabelValueLen": maxLabelValueLen} {
		if got := flag(name); got != strconv.Itoa(want) {
			t.Errorf("flag %s = %s; the client mirrors %d", name, got, want)
		}
	}
	if n, err := strconv.Atoi(flag("import.maxLineLen")); err != nil || n < maxImportBody {
		t.Errorf("import.maxLineLen = %d, %v; want ≥ the 8 MiB import cap", n, err)
	}
	if d, err := time.ParseDuration(flag("http.idleConnTimeout")); err != nil || d <= idleConnTimeout {
		t.Errorf("http.idleConnTimeout = %v, %v; want above the client's %v", d, err, idleConnTimeout)
	}

	wrong := filepath.Join(t.TempDir(), "wrong")
	if err := os.WriteFile(wrong, []byte(metricstoretest.RandomHex(16)), 0o600); err != nil {
		t.Fatal(err)
	}
	bad := itClient(t, tiers, wrong)
	if err := bad.Import(t.Context(), Raw, []Series{gauge("x", Scope{HostID: "h_b01_a", ContainerID: metricstoretest.RandomHex(32)},
		time.Now().Add(-time.Hour), 1, time.Second, func(int) float64 { return 1 })}); !errors.Is(err, ErrAuth) || bad.AuthRetries() != 1 {
		t.Errorf("a wrong password: %v, AuthRetries %d; want ErrAuth after one retry", err, bad.AuthRetries())
	}
}

// I3 (AC1) — Delete removes one host's series of a shared container id on each tier and only
// there; ForceMerge and a repeated delete answer nil; a wrong key is ErrAuth after one retry.
func TestDelete(t *testing.T) {
	tiers := stores(t)
	c := itClient(t, tiers, "")
	container := metricstoretest.RandomHex(32)
	a, b := Scope{HostID: "h_b01_a", ContainerID: container}, Scope{HostID: "h_b01_b", ContainerID: container}
	start := time.Now().Truncate(time.Minute).Add(-10 * time.Minute)
	from, to := start, start.Add(time.Minute)
	for _, tier := range []Tier{Raw, Rollup} {
		if err := c.Import(t.Context(), tier, []Series{
			gauge("container_memory_working_set_bytes", a, start, 3, time.Minute, func(int) float64 { return 1e8 }),
			gauge("container_memory_working_set_bytes", b, start, 3, time.Minute, func(int) float64 { return 2e8 }),
		}); err != nil {
			t.Fatal(err)
		}
	}
	flush(t, tiers)
	exported := func(tier Tier, s Scope) int {
		got, err := c.Export(t.Context(), tier, s, from, to)
		if err != nil {
			t.Fatalf("export %s %s: %v", tier, s.HostID, err)
		}
		n := 0
		for _, sr := range got {
			n += len(sr.Samples)
		}
		return n
	}
	for _, tier := range []Tier{Raw, Rollup} {
		eventually(t, "A and B on "+tier.String(), func() error {
			if na, nb := exported(tier, a), exported(tier, b); na != 2 || nb != 2 {
				return fmt.Errorf("A %d, B %d samples; want 2 each", na, nb)
			}
			return nil
		})
	}

	cfg, err := FromEnv(tiers.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDeleter(cfg, tiers.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, tier := range []Tier{Raw, Rollup} {
		if err := d.Delete(t.Context(), tier, a); err != nil {
			t.Fatalf("Delete(%s, A): %v", tier, err)
		}
	}
	for _, tier := range []Tier{Raw, Rollup} {
		if na, nb := exported(tier, a), exported(tier, b); na != 0 || nb != 2 {
			t.Errorf("after deleting A on %s: A %d, B %d samples; want 0 and 2", tier, na, nb)
		}
		if err := d.ForceMerge(t.Context(), tier, start); err != nil {
			t.Errorf("ForceMerge(%s): %v", tier, err)
		}
		if err := d.Delete(t.Context(), tier, a); err != nil {
			t.Errorf("a repeated Delete(%s, A): %v", tier, err)
		}
	}
	wrongKey := filepath.Join(t.TempDir(), "wrong_key")
	if err := os.WriteFile(wrongKey, []byte(metricstoretest.RandomHex(16)), 0o600); err != nil {
		t.Fatal(err)
	}
	wd, err := NewDeleter(cfg, wrongKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := wd.Delete(t.Context(), Raw, b); !errors.Is(err, ErrAuth) || wd.AuthRetries() != 1 {
		t.Errorf("a wrong key: %v, AuthRetries %d; want ErrAuth after one retry", err, wd.AuthRetries())
	}
	if nb := exported(Raw, b); nb != 2 {
		t.Errorf("B after a refused delete: %d samples; want 2", nb)
	}
}

// docState is a one-document StateSource: the package cannot import metricstorefake (a cycle).
type docState struct{ doc *messagingv1.MetricsState }

func (s docState) MetricsState(context.Context, string) (*messagingv1.MetricsState, error) {
	return s.doc, nil
}

// storeClock is the reader's clock for a near-now read. It is the host's clock moved back to at or
// before the raw store's own, read from its Date reply header (1 s resolution), so a lagging Docker
// VM clock cannot fake a copy (L2-M2-B08 D24): now + min(0, Date − now) − 1 s.
func storeClock(t *testing.T, tiers *metricstoretest.Tiers) func() time.Time {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, tiers.Raw.URL+"/health", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth(metricstoretest.User, tiers.Pass)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	date, err := http.ParseTime(resp.Header.Get("Date"))
	if err != nil {
		t.Fatalf("the raw store's Date header: %v", err)
	}
	off := min(0, date.Sub(time.Now())) - time.Second
	return func() time.Time { return time.Now().Add(off) }
}

// L2-M2-B08 T6 (AC1, AC2 a, c, d, AC3; D2, D6, D10, D23–D25) — on the pin, 1 s samples up to now
// with an empty 2 s window 6 min ago. Read 1 ends at now: no point after the settled edge carries a
// value and every settled value is its own window's aggregate of the exported samples, never a
// copy. Read 2 is a past window over the gap ending at an unaligned until: no point after until,
// the empty window is null (rate() alone gives 0), and the last point holds no sample after it.
func TestRangeSettledIntegration(t *testing.T) {
	tiers := stores(t)
	c := itClient(t, tiers, "")
	clock := storeClock(t, tiers)
	now0 := clock()
	scope := Scope{HostID: "h_b08", ContainerID: metricstoretest.RandomHex(32)}
	s0 := time.Unix(now0.Unix()/2*2, 0).Add(-10 * time.Minute)
	gapAt := s0.Add(4 * time.Minute) // even: the window (gapAt − 2 s, gapAt] holds no sample
	cpu := Series{Name: seriesCPU, Scope: scope, Labels: map[string]string{"container_name": "b08-it"}}
	mem := Series{Name: seriesMem, Scope: scope, Labels: map[string]string{"container_name": "b08-it"}}
	for k := 0; ; k++ {
		at := s0.Add(time.Duration(k)*time.Second + 500*time.Millisecond)
		if at.After(now0.Add(-time.Second)) {
			break
		}
		if at.Equal(gapAt.Add(-1500*time.Millisecond)) || at.Equal(gapAt.Add(-500*time.Millisecond)) {
			continue
		}
		cpu.Samples = append(cpu.Samples, Sample{UnixMilli: at.UnixMilli(), Value: 0.5 * float64(k)})
		mem.Samples = append(mem.Samples, Sample{UnixMilli: at.UnixMilli(), Value: 1e8 + 4096*float64(k)})
	}
	if err := c.Import(t.Context(), Raw, []Series{cpu, mem}); err != nil {
		t.Fatal(err)
	}
	flush(t, tiers)
	newest := mem.Samples[len(mem.Samples)-1]
	var stored []Sample // the exported memory samples, the reference for every aggregate (D23)
	eventually(t, "the newest sample exported", func() error {
		got, err := c.Export(t.Context(), Raw, scope, s0, now0)
		if err != nil {
			return err
		}
		for _, s := range got {
			if s.Name == seriesMem && len(s.Samples) == len(mem.Samples) && s.Samples[len(s.Samples)-1].UnixMilli == newest.UnixMilli {
				stored = s.Samples
				return nil
			}
		}
		return fmt.Errorf("%d series; want the memory series through %d", len(got), newest.UnixMilli)
	})
	r, err := NewReader(c, docState{&messagingv1.MetricsState{HostId: scope.HostID, UpdatedUnixNano: 1, ResolutionMs: 1000,
		Containers: []*messagingv1.MetricsState_ContainerRecord{{ContainerId: scope.ContainerID, LastSeenUnixNano: now0.UnixNano()}}}},
		ReaderConfig{RawRetention: 30 * 24 * time.Hour, RollupResolution: time.Minute, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	near := func(got, want float64) bool { return math.Abs(got-want) <= 1e-9*math.Max(1, math.Abs(want)) }
	// check asserts every point against the samples in its own window and returns the non-null count.
	check := func(read string, h History) int {
		nonNull := 0
		for i, at := range h.Times {
			cols := [][]Value{h.CPUPercentAvg, h.CPUPercentMax, h.MemoryBytesAvg, h.MemoryBytesMax, h.MemoryLimitBytes,
				h.NetworkRxBytesPerSecond, h.NetworkTxBytesPerSecond, h.OnlineCPUs}
			if at.After(h.Settled) || at.Equal(gapAt) {
				for _, col := range cols[:4] {
					if col[i].OK {
						t.Errorf("%s: point %d at %v (settled %v) = %+v; want null after the settled edge or in the empty window", read, i, at, h.Settled, col[i])
					}
				}
				if at.After(h.Settled) {
					for _, col := range cols[4:] {
						if col[i].OK {
							t.Errorf("%s: point %d at %v after the settled edge %v carries %+v", read, i, at, h.Settled, col[i])
						}
					}
				}
				continue
			}
			var sum, peak float64
			n := 0
			for _, s := range stored {
				if s.UnixMilli > at.Add(-h.Step).UnixMilli() && s.UnixMilli <= at.UnixMilli() {
					sum, peak, n = sum+s.Value, max(peak, s.Value), n+1
				}
			}
			ca, ma, mm := h.CPUPercentAvg[i], h.MemoryBytesAvg[i], h.MemoryBytesMax[i]
			if n == 0 || !ca.OK || !near(ca.V, 50) || !ma.OK || !near(ma.V, sum/float64(n)) || !mm.OK || !near(mm.V, peak) {
				t.Errorf("%s: point %d at %v: cpu %+v, memory avg %+v max %+v; want 50 and the %d stored samples' mean %v and max %v",
					read, i, at, ca, ma, mm, n, sum/float64(max(n, 1)), peak)
				continue
			}
			nonNull++
		}
		return nonNull
	}

	to := clock() // also the lower bracket of the reader's own now
	h1, err := r.Range(t.Context(), "i4", scope, to.Add(-2*time.Minute), to, 60)
	after := clock()
	if err != nil {
		t.Fatal(err)
	}
	if h1.Step != 2*time.Second || len(h1.Times) == 0 || h1.Times[len(h1.Times)-1].After(to) ||
		h1.Settled.Before(to.Add(-SettleLag)) || h1.Settled.After(after.Add(-SettleLag)) {
		t.Fatalf("read 1: step %v, times %v, settled %v; want 2s, no point after %v, settled within [%v, %v]",
			h1.Step, h1.Times, h1.Settled, to, to.Add(-SettleLag), after.Add(-SettleLag))
	}
	if n := check("read 1", h1); n < 40 {
		t.Errorf("read 1: %d settled points with data; want at least 40", n)
	}

	until := gapAt.Add(61 * time.Second)
	h2, err := r.Range(t.Context(), "i4", scope, until.Add(-2*time.Minute), until, 60)
	if err != nil {
		t.Fatal(err)
	}
	last := gapAt.Add(60 * time.Second)
	if h2.Step != 2*time.Second || len(h2.Times) != 60 || !h2.Times[59].Equal(last) || !h2.Settled.Equal(until) {
		t.Fatalf("read 2: step %v, times %v, settled %v; want 2s, 60 ending %v, settled %v", h2.Step, h2.Times, h2.Settled, last, until)
	}
	if n := check("read 2", h2); n != 59 {
		t.Errorf("read 2: %d points with data; want 59 (all but the empty window)", n)
	}
	const k = 240 + 59 // the sample at gapAt + 59.5 s; those at + 60.5 s (≤ until) and + 61.5 s are after the last point
	if want := 1e8 + 4096*float64(k); !near(h2.MemoryBytesMax[59].V, want) {
		t.Errorf("read 2: the last point's memory max %v; want %v, the sample at until − 1.5 s", h2.MemoryBytesMax[59], want)
	}
}
