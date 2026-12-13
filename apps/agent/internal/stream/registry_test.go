package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// The registry is tested through its public surface with three injected seams — the opener,
// the sink factory and the generation minter. `go test -race` cannot run in this environment
// (CGO_ENABLED=0, no C toolchain; spec D1), so "no double open" is not left to a detector:
// the opener double counts it. A double open is recorded when an open starts for a key that
// already has an open in flight (the D11 failure — no placeholder, so concurrent starts each
// open) or that already has a published record in force (the failure where a second open
// silently replaces a live source). Both are structural, so they fail on every run rather
// than sometimes.
//
// The counter deliberately does *not* fire on the teardown window D13 defines: Stop takes a
// record out of the map and only then cancels, closes and joins it, so a Start arriving in
// that window opens a new source while the old one is still closing. Two sources briefly
// exist, one of them dying and owned by nobody — that is the ruled behaviour, and counting it
// as a violation would be a test asserting against its own spec.

var (
	registryKey    = LogicalKey{HostID: testHostID, ContainerID: testContainerID, StreamType: StreamTypeLogs}
	otherContainer = strings.Repeat("d", 64)
	registryKeyB   = LogicalKey{HostID: testHostID, ContainerID: otherContainer, StreamType: StreamTypeLogs}

	// testOpenOptions is what a normalised StartStreamRequest reaches the registry as. Every
	// case that does not care about options passes it, so the ones that do are visible.
	testOpenOptions = OpenOptions{TailLines: 500, IncludeStdout: true, IncludeStderr: true}

	errOpenBoom = errors.New("docker: container is gone")
	errSinkBorn = errors.New("natsclient: publisher refused")
)

// fakeSource is one open source. Close and end are the same act — a source closed by the
// registry and a source that ends on its own both close Entries exactly once.
type fakeSource struct {
	key     Key
	logical LogicalKey
	entries chan *messagingv1.LogEntry
	opener  *fakeOpener
	once    sync.Once
}

func (s *fakeSource) Key() Key                              { return s.key }
func (s *fakeSource) Entries() <-chan *messagingv1.LogEntry { return s.entries }
func (s *fakeSource) Close() error                          { s.end(); return nil }

func (s *fakeSource) end() {
	s.once.Do(func() {
		close(s.entries)
		s.opener.closed(s.logical, s.key.StreamGeneration)
	})
}

// fakeOpener is the D1 double. inFlight[key] is how many opens for that key have not returned
// yet and live[key] is how many opened sources have not been closed yet; inForce reports what
// the registry itself has published for the key.
type fakeOpener struct {
	mu         sync.Mutex
	calls      map[LogicalKey]int
	inFlight   map[LogicalKey]int
	live       map[LogicalKey]int
	gates      map[LogicalKey]chan struct{}
	violations []string
	events     []string
	sources    []*fakeSource
	ctxs       []context.Context // the ctx each open was handed; D11's evidence
	opts       []OpenOptions     // the options each open was handed; D14's evidence
	err        error
	delay      time.Duration

	inForce func(LogicalKey) (string, bool) // the registry's own view; set by the harness
}

func newFakeOpener() *fakeOpener {
	return &fakeOpener{
		calls:    map[LogicalKey]int{},
		inFlight: map[LogicalKey]int{},
		live:     map[LogicalKey]int{},
		gates:    map[LogicalKey]chan struct{}{},
	}
}

func (o *fakeOpener) open(ctx context.Context, key LogicalKey, opts OpenOptions) (Source, error) {
	// Read before the counter moves: a record already in force means this open is a second
	// source for a key that has one, whatever the timing.
	standing, inForce := "", false
	if o.inForce != nil {
		standing, inForce = o.inForce(key)
	}
	o.mu.Lock()
	o.calls[key]++
	o.inFlight[key]++
	if o.inFlight[key] > 1 {
		o.violations = append(o.violations,
			fmt.Sprintf("%s: a second open started while %d were already in flight", key.ContainerID[:8], o.inFlight[key]-1))
	}
	if inForce {
		o.violations = append(o.violations,
			fmt.Sprintf("%s: opened while generation %s was still in force", key.ContainerID[:8], standing))
	}
	o.ctxs = append(o.ctxs, ctx)
	o.opts = append(o.opts, opts)
	gate, failWith, delay := o.gates[key], o.err, o.delay
	o.mu.Unlock()

	if gate != nil {
		<-gate
	}
	if delay > 0 {
		time.Sleep(delay)
	}
	if failWith != nil {
		o.mu.Lock()
		o.inFlight[key]--
		o.mu.Unlock()
		return nil, failWith
	}
	generation := opts.NewGeneration()
	src := &fakeSource{
		key:     Key{HostID: key.HostID, ContainerID: key.ContainerID, StreamGeneration: generation},
		logical: key,
		entries: make(chan *messagingv1.LogEntry, 16),
		opener:  o,
	}
	o.mu.Lock()
	o.inFlight[key]--
	o.live[key]++
	o.events = append(o.events, "open:"+generation)
	o.sources = append(o.sources, src)
	o.mu.Unlock()
	return src, nil
}

func (o *fakeOpener) closed(key LogicalKey, generation string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.live[key]--
	o.events = append(o.events, "close:"+generation)
}

func (o *fakeOpener) failWith(err error)         { o.mu.Lock(); o.err = err; o.mu.Unlock() }
func (o *fakeOpener) slowBy(d time.Duration)     { o.mu.Lock(); o.delay = d; o.mu.Unlock() }
func (o *fakeOpener) opens(k LogicalKey) int     { o.mu.Lock(); defer o.mu.Unlock(); return o.calls[k] }
func (o *fakeOpener) stillOpen(k LogicalKey) int { o.mu.Lock(); defer o.mu.Unlock(); return o.live[k] }

func (o *fakeOpener) doubleOpens() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.violations...)
}

func (o *fakeOpener) gate(k LogicalKey) chan struct{} {
	g := make(chan struct{})
	o.mu.Lock()
	o.gates[k] = g
	o.mu.Unlock()
	return g
}

func (o *fakeOpener) ledger() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.events...)
}

func (o *fakeOpener) totalOpens() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, c := range o.calls {
		n += c
	}
	return n
}

// handed returns the context and options of the n-th open, in call order.
func (o *fakeOpener) handed(n int) (context.Context, OpenOptions) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ctxs[n], o.opts[n]
}

func (o *fakeOpener) latest() *fakeSource {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.sources) == 0 {
		return nil
	}
	return o.sources[len(o.sources)-1]
}

// sinkRecorder is the SinkFactory seam: it records what the registry asked a sink for and
// collects every batch the sinks it built received.
type sinkRecorder struct {
	mu      sync.Mutex
	calls   int
	keys    []LogicalKey
	gens    []string
	batches []*messagingv1.LogBatch
	err     error
}

func (s *sinkRecorder) factory(key LogicalKey, generation string) (SinkFunc, error) {
	s.mu.Lock()
	s.calls++
	s.keys = append(s.keys, key)
	s.gens = append(s.gens, generation)
	failWith := s.err
	s.mu.Unlock()
	if failWith != nil {
		return nil, failWith
	}
	return func(_ context.Context, b *messagingv1.LogBatch) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.batches = append(s.batches, b)
		return nil
	}, nil
}

func (s *sinkRecorder) failWith(err error) { s.mu.Lock(); s.err = err; s.mu.Unlock() }
func (s *sinkRecorder) built() int         { s.mu.Lock(); defer s.mu.Unlock(); return s.calls }

func (s *sinkRecorder) collected() []*messagingv1.LogBatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*messagingv1.LogBatch(nil), s.batches...)
}

// counts is the whole of AC3 in one value: what each gauge reads, what the registry's own
// maintained field says, and what a walk of its map says. All three must agree at every
// observation point.
type counts struct {
	openGauge, leaseGauge int64
	openField, leaseField int64
	openWalk, leaseWalk   int64
}

func (c counts) agree() bool {
	return c.openGauge == c.openField && c.openField == c.openWalk &&
		c.leaseGauge == c.leaseField && c.leaseField == c.leaseWalk
}

func (c counts) String() string {
	return fmt.Sprintf("open(gauge %d, field %d, walk %d) leases(gauge %d, field %d, walk %d)",
		c.openGauge, c.openField, c.openWalk, c.leaseGauge, c.leaseField, c.leaseWalk)
}

// clock is the injected Now seam every registry in this package's tests runs on. A 45 s lease
// and a 30 s grace cannot be waited out, so no case sleeps for expiry: it advances the clock
// and calls sweep() (spec MVP-M3-A09 D6).
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Now()} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type regHarness struct {
	reg    *Registry
	opener *fakeOpener
	sinks  *sinkRecorder
	m      *metrics.Agent
	clock  *clock

	mu    sync.Mutex
	mints int
}

func newRegHarness(t *testing.T, tunes ...func(*RegistryConfig)) *regHarness {
	t.Helper()
	h := &regHarness{opener: newFakeOpener(), sinks: &sinkRecorder{}, m: metrics.NewAgent(), clock: newClock()}
	cfg := RegistryConfig{
		HostID:        testHostID,
		Open:          h.opener.open,
		NewSink:       h.sinks.factory,
		Limits:        BatchLimits{MaxDelay: time.Second, MaxEntries: 2, MaxBytes: 1 << 20},
		Metrics:       h.m,
		NewGeneration: h.mint,
		Now:           h.clock.now,
	}
	for _, tune := range tunes {
		tune(&cfg)
	}
	reg, err := NewRegistry(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	h.reg = reg
	h.opener.inForce = reg.Generation
	t.Cleanup(func() { _ = reg.Close() })
	return h
}

// mint is the deterministic GenerationFunc seam MVP-M2-A04 reserved for this registry.
func (h *regHarness) mint() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.mints++
	return fmt.Sprintf("gen-%03d", h.mints)
}

func (h *regHarness) minted() int { h.mu.Lock(); defer h.mu.Unlock(); return h.mints }

func (h *regHarness) counts() counts {
	c := counts{openGauge: h.m.ActiveDockerLogStreams.Value(), leaseGauge: h.m.ActiveStreamLeases.Value()}
	h.reg.mu.Lock()
	defer h.reg.mu.Unlock()
	c.openField, c.leaseField = int64(h.reg.openLogs), int64(h.reg.leaseCount)
	for _, rec := range h.reg.sources {
		if rec.generation == "" {
			continue
		}
		// openGauge is active_docker_log_streams, so the walk counts log records only; leases
		// are counted across both stream types, as active_stream_leases is (MVP-M3-A12 D5).
		if rec.key.StreamType == StreamTypeLogs {
			c.openWalk++
		}
		c.leaseWalk += int64(len(rec.requesters))
	}
	return c
}

// start takes the configured lease default — Start's documented meaning for a zero duration
// (spec MVP-M3-A09 D1). leases_test.go's startFor is the variant that names one.
func (h *regHarness) start(t *testing.T, key LogicalKey, requester string) string {
	t.Helper()
	return h.startFor(t, key, requester, 0)
}

func (h *regHarness) startFor(t *testing.T, key LogicalKey, requester string, lease time.Duration) string {
	t.Helper()
	generation, err := h.reg.Start(context.Background(), key, requester, lease, testOpenOptions)
	if err != nil {
		t.Fatalf("Start(%s, %s): %v", key.ContainerID[:8], requester, err)
	}
	return generation
}

// elapse moves the injected clock past d and runs one sweep pass, which is how every case
// here reaches a post-expiry or post-grace state without waiting for one.
func (h *regHarness) elapse(d time.Duration) {
	h.clock.advance(d)
	h.reg.sweep()
}

// waitFor polls cond to a deadline. Nothing here sleeps for a fixed duration: every wait is
// for a condition the registry reaches on its own goroutine.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(2 * time.Millisecond) {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// syncBuffer is a mutex-guarded log sink: the drain, pump and sweeper goroutines log while a
// case reads.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// withLogger gives the registry a logger built the way cmd/agent/main.go:79 builds the root
// one, so a case reads host_id where production writes it (spec MVP-M6-A16 D5b).
func withLogger(w io.Writer) func(*RegistryConfig) {
	return func(c *RegistryConfig) {
		c.Logger = logging.New(w, slog.LevelDebug).With(logging.HostID(testHostID), logging.AgentID("agent_01"))
	}
}

// keyedLine waits for the line logging msg for key and fails unless it carries host_id
// exactly once, the configured one, beside the key's other fields (MVP-M6-A16 AC1).
func keyedLine(t *testing.T, logs *syncBuffer, msg string, key LogicalKey, generation string) {
	t.Helper()
	find := func() string {
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.Contains(line, `"msg":"`+msg+`"`) &&
				strings.Contains(line, `"stream_type":"`+string(key.StreamType)+`"`) {
				return line
			}
		}
		return ""
	}
	waitFor(t, fmt.Sprintf("a %q line for %s", msg, key.StreamType), func() bool { return find() != "" })
	line := find()
	if n := strings.Count(line, `"host_id":`); n != 1 || !strings.Contains(line, `"host_id":"`+testHostID+`"`) {
		t.Errorf("%q carries host_id %d times, want once as %s\n%s", msg, n, testHostID, line)
	}
	if strings.Count(line, `"container_id":"`+key.ContainerID+`"`) != 1 ||
		!strings.Contains(line, `"stream_generation":"`+generation+`"`) {
		t.Errorf("%q lost container_id or stream_generation %s\n%s", msg, generation, line)
	}
}

// waitGoroutines is the leak assertion. Stop and Close both join before returning, so the
// only thing being waited out here is the instant between a goroutine's join and its own
// return; a goroutine that is actually leaked never converges and the case fails.
func waitGoroutines(t *testing.T, baseline int) {
	t.Helper()
	waitFor(t, fmt.Sprintf("goroutines back to %d (now %d)", baseline, runtime.NumGoroutine()),
		func() bool { return runtime.NumGoroutine() <= baseline })
}

// T1 — the constructor refuses an unusable configuration, starts nothing and moves no gauge
// (AC6).
func TestNewRegistryValidation(t *testing.T) {
	baseline := runtime.NumGoroutine()
	base := func() RegistryConfig {
		return RegistryConfig{
			HostID:  testHostID,
			Open:    func(context.Context, LogicalKey, OpenOptions) (Source, error) { return nil, nil },
			NewSink: func(LogicalKey, string) (SinkFunc, error) { return nil, nil },
			Limits:  BatchLimits{MaxDelay: time.Second, MaxEntries: 2, MaxBytes: 1 << 10},
			Metrics: metrics.NewAgent(),
		}
	}
	rows := []struct {
		name   string
		mutate func(*RegistryConfig)
	}{
		{"nil_open", func(c *RegistryConfig) { c.Open = nil }},
		{"nil_sink_factory", func(c *RegistryConfig) { c.NewSink = nil }},
		{"empty_host_id", func(c *RegistryConfig) { c.HostID = "  " }},
		{"nil_metrics", func(c *RegistryConfig) { c.Metrics = nil }},
		// MVP-M3-A09 T14: a negative lease policy is refused, and with it the sweeper the
		// constructor would otherwise have started (spec MVP-M3-A09 D3, AC8).
		{"negative_lease_default", func(c *RegistryConfig) { c.LeaseDefault = -time.Second }},
		{"negative_idle_grace", func(c *RegistryConfig) { c.IdleGrace = -time.Second }},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			cfg := base()
			row.mutate(&cfg)
			m := cfg.Metrics
			reg, err := NewRegistry(context.Background(), cfg)
			if err == nil || reg != nil {
				t.Fatalf("NewRegistry = %v, %v; want a nil registry and an error", reg, err)
			}
			if m != nil && (m.ActiveDockerLogStreams.Value() != 0 || m.ActiveStreamLeases.Value() != 0) {
				t.Errorf("a rejected configuration moved a gauge")
			}
		})
	}
	waitGoroutines(t, baseline)
}

// T2 — the key validates its own three fields and logs only identity (AC6).
func TestLogicalKeyValidation(t *testing.T) {
	rows := []struct {
		name    string
		key     LogicalKey
		wantErr bool
	}{
		{"empty_host", LogicalKey{ContainerID: testContainerID, StreamType: StreamTypeLogs}, true},
		{"empty_container", LogicalKey{HostID: testHostID, StreamType: StreamTypeLogs}, true},
		{"empty_stream_type", LogicalKey{HostID: testHostID, ContainerID: testContainerID}, true},
		{"unknown_stream_type", LogicalKey{testHostID, testContainerID, StreamType("events")}, true},
		{"valid", registryKey, false},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			err := row.key.Validate()
			if row.wantErr != (err != nil) || (err != nil && !errors.Is(err, ErrInvalidLogicalKey)) {
				t.Fatalf("Validate() = %v, want wrapped ErrInvalidLogicalKey: %v", err, row.wantErr)
			}
		})
	}
	// A16 T1: no host_id — the root logger binds it, and slog does not dedupe (MVP-M6-A16 D2).
	attrs := registryKey.LogAttrs()
	if len(attrs) != 2 {
		t.Fatalf("LogAttrs() has %d fields, want exactly container_id and stream_type", len(attrs))
	}
	want := map[string]string{"container_id": testContainerID, "stream_type": "logs"}
	for _, a := range attrs {
		attr, ok := a.(slog.Attr)
		if !ok {
			t.Fatalf("LogAttrs() carries a %T, want slog.Attr", a)
		}
		if got, known := want[attr.Key]; !known || got != attr.Value.String() {
			t.Errorf("LogAttrs() carries %s=%s, want each of the two identity fields once", attr.Key, attr.Value)
		}
		delete(want, attr.Key)
	}
}

// T3 — the Done when's first clause: N concurrent starts for one key open exactly one Docker
// source, every caller gets the same generation, and both gauges are exact (AC1, AC2, AC3).
func TestConcurrentStartsOpenExactlyOneSource(t *testing.T) {
	for _, n := range []int{3, 64} {
		t.Run(fmt.Sprintf("n_%d", n), func(t *testing.T) {
			h := newRegHarness(t)
			h.opener.slowBy(5 * time.Millisecond)
			generations := make([]string, n)
			errs := make([]error, n)
			release := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < n; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-release
					generations[i], errs[i] = h.reg.Start(context.Background(), registryKey,
						fmt.Sprintf("requester-%03d", i), 0, testOpenOptions)
				}(i)
			}
			close(release)
			wg.Wait()

			for i, err := range errs {
				if err != nil {
					t.Fatalf("Start %d: %v", i, err)
				}
				if generations[i] == "" || generations[i] != generations[0] {
					t.Fatalf("Start %d returned generation %q, want the same non-empty %q as every other caller",
						i, generations[i], generations[0])
				}
			}
			if opens := h.opener.opens(registryKey); opens != 1 {
				t.Errorf("OpenFunc called %d times for one key, want exactly 1", opens)
			}
			if v := h.opener.doubleOpens(); len(v) != 0 {
				t.Errorf("double opens recorded: %v, want none", v)
			}
			c := h.counts()
			if !c.agree() || c.openGauge != 1 || c.leaseGauge != int64(n) {
				t.Errorf("counts %s, want one open source and %d leases, all agreeing", c, n)
			}
		})
	}
}

// T4 — the race test (spec D1). Twenty barrier-released rounds of eight goroutines racing
// Start against Stop on one key: no round may record a double open, every generation ever
// issued is distinct, and when the churn stops both gauges are zero with no goroutine left
// behind (AC1, AC2, AC4).
//
// Adjusted by MVP-M3-A09 D13: Stop no longer closes the source, it arms the idle grace, so
// each round now reaches its quiescent state by elapsing that grace and sweeping. Every
// original property is asserted unchanged — and one per round still opens, so the reopen the
// distinctness check exists for still happens twenty times. The baseline is taken after the
// harness because the registry now owns one always-on sweeper goroutine (A09 D6).
func TestConcurrentStartStopNeverDoubleOpens(t *testing.T) {
	const (
		rounds     = 20
		goroutines = 8
		iterations = 5
	)
	h := newRegHarness(t)
	baseline := runtime.NumGoroutine()
	for round := 0; round < rounds; round++ {
		release := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				requester := fmt.Sprintf("requester-%02d", g)
				<-release
				for i := 0; i < iterations; i++ {
					if _, err := h.reg.Start(context.Background(), registryKey, requester, 0, testOpenOptions); err != nil {
						t.Errorf("round %d: Start: %v", round, err)
						return
					}
					if err := h.reg.Stop(registryKey, requester); err != nil {
						t.Errorf("round %d: Stop: %v", round, err)
						return
					}
				}
			}(g)
		}
		close(release)
		wg.Wait()
		if v := h.opener.doubleOpens(); len(v) != 0 {
			t.Fatalf("round %d: double opens recorded: %v, want none", round, v)
		}
		// Every requester has stopped, so the record is in grace: elapse it and sweep, and the
		// next round reopens with a fresh generation (A09 D5).
		h.elapse(DefaultIdleGrace + time.Second)
		if live := h.opener.stillOpen(registryKey); live != 0 {
			t.Fatalf("round %d: %d sources still open after the grace elapsed, want 0", round, live)
		}
	}

	seen := map[string]bool{}
	opened := 0
	for _, event := range h.opener.ledger() {
		if !strings.HasPrefix(event, "open:") {
			continue
		}
		opened++
		if seen[event] {
			t.Fatalf("generation %s was issued twice", strings.TrimPrefix(event, "open:"))
		}
		seen[event] = true
	}
	if opened == 0 {
		t.Fatal("no source was ever opened; the churn proved nothing")
	}
	if c := h.counts(); !c.agree() || c.openGauge != 0 || c.leaseGauge != 0 {
		t.Errorf("counts %s after the churn drained, want both at 0 and agreeing", c)
	}
	waitGoroutines(t, baseline)
}

// T5 — the registry mutex is not held across the open: while one key's OpenFunc is blocked,
// a Start for a different key runs to completion (AC2, spec D11).
func TestOpenRunsWithoutTheRegistryLock(t *testing.T) {
	h := newRegHarness(t)
	gate := h.opener.gate(registryKey)
	blocked := make(chan error, 1)
	go func() {
		_, err := h.reg.Start(context.Background(), registryKey, "requester-a", 0, testOpenOptions)
		blocked <- err
	}()
	waitFor(t, "key A's open to be in flight", func() bool { return h.opener.opens(registryKey) == 1 })

	h.start(t, registryKeyB, "requester-b")
	select {
	case err := <-blocked:
		t.Fatalf("key A's Start returned (%v) while its open was still gated", err)
	default:
	}
	close(gate)
	if err := <-blocked; err != nil {
		t.Fatalf("key A's Start: %v", err)
	}
	if c := h.counts(); !c.agree() || c.openGauge != 2 || c.leaseGauge != 2 {
		t.Errorf("counts %s, want two open sources and two leases", c)
	}
}

// T6 — the Done when's last clause: a key reopened after its last requester left carries a
// new generation, and the previous source was closed before the new one was opened
// (AC1, AC5).
//
// Adjusted by MVP-M3-A09 D13: the reopen is now only possible once the idle grace has fired,
// because a Start inside the grace window revives the same source and keeps its generation —
// which is A09's own AC4 and is asserted in leases_test.go's T3. The property here is
// unchanged: after the close, the next Start gets a new generation.
func TestReopenAssignsNewGeneration(t *testing.T) {
	h := newRegHarness(t)
	first := h.start(t, registryKey, "requester-a")
	if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	h.elapse(DefaultIdleGrace + time.Second)
	second := h.start(t, registryKey, "requester-a")
	if first == "" || second == "" || first == second {
		t.Fatalf("reopen returned generation %q after %q, want a new non-empty one", second, first)
	}
	ledger := h.opener.ledger()
	closedFirst, openedSecond := -1, -1
	for i, event := range ledger {
		switch event {
		case "close:" + first:
			closedFirst = i
		case "open:" + second:
			openedSecond = i
		}
	}
	if closedFirst < 0 || openedSecond < 0 || closedFirst > openedSecond {
		t.Errorf("ledger %v: the first source must be closed before the second is opened", ledger)
	}
}

// T7 — a source that ends on its own reaps its own record, with no Stop and no auto-reopen
// (AC4, AC5, spec D14).
func TestSourceEndingReapsItsRecord(t *testing.T) {
	// The baseline is taken after the harness: the registry now owns one sweeper goroutine
	// for its whole life, and it is not what this case is looking for (MVP-M3-A09 D6).
	h := newRegHarness(t)
	baseline := runtime.NumGoroutine()
	first := h.start(t, registryKey, "requester-a")
	src := h.opener.latest()
	if src == nil {
		t.Fatal("no source was opened")
	}
	src.end() // Docker EOF, with the requester still attached

	waitFor(t, "the record to reap itself", func() bool {
		c := h.counts()
		return c.agree() && c.openGauge == 0 && c.leaseGauge == 0
	})
	if _, ok := h.reg.Generation(registryKey); ok {
		t.Error("Generation still reports a source for a key whose source ended")
	}
	if opens := h.opener.opens(registryKey); opens != 1 {
		t.Errorf("OpenFunc called %d times, want 1 — the registry must not auto-reopen", opens)
	}
	waitGoroutines(t, baseline)

	if second := h.start(t, registryKey, "requester-a"); second == first {
		t.Errorf("the reopen after a self-ended source reused generation %s", second)
	}
}

// transition is one step of the scripted lifecycle T8 walks and T9 re-walks with the map in
// view. wantOpens is cumulative across every key.
type transition struct {
	name       string
	run        func(t *testing.T, h *regHarness, seen map[string]string)
	wantOpens  int
	wantOpen   int64
	wantLeases int64
}

func transitionScript() []transition {
	return []transition{
		{"first_start", func(t *testing.T, h *regHarness, seen map[string]string) {
			seen["a"] = h.start(t, registryKey, "requester-a")
		}, 1, 1, 1},
		{"second_requester_joins", func(t *testing.T, h *regHarness, seen map[string]string) {
			if got := h.start(t, registryKey, "requester-b"); got != seen["a"] {
				t.Errorf("the joining requester got generation %s, want the open source's %s", got, seen["a"])
			}
		}, 1, 1, 2},
		{"repeat_start_same_requester", func(t *testing.T, h *regHarness, seen map[string]string) {
			if got := h.start(t, registryKey, "requester-b"); got != seen["a"] {
				t.Errorf("a repeat Start returned %s, want the same %s", got, seen["a"])
			}
		}, 1, 1, 2},
		{"stop_unknown_requester", func(t *testing.T, h *regHarness, _ map[string]string) {
			if err := h.reg.Stop(registryKey, "requester-nobody"); err != nil {
				t.Errorf("Stop of an unknown requester = %v, want nil", err)
			}
		}, 1, 1, 2},
		{"stop_unknown_key", func(t *testing.T, h *regHarness, _ map[string]string) {
			if err := h.reg.Stop(registryKeyB, "requester-a"); err != nil {
				t.Errorf("Stop of an unknown key = %v, want nil", err)
			}
		}, 1, 1, 2},
		{"second_key_opens_its_own_source", func(t *testing.T, h *regHarness, seen map[string]string) {
			seen["b"] = h.start(t, registryKeyB, "requester-a")
			if seen["b"] == seen["a"] {
				t.Errorf("the second key reused generation %s", seen["b"])
			}
		}, 2, 2, 3},
		// From here MVP-M3-A09 D13 changes what a Stop does, not what the script proves: a
		// stopped key keeps its Docker stream through the idle grace (open gauge unchanged,
		// lease gauge down), and the closing step moved to the sweep pass at the end.
		{"stop_second_key_only_arms_its_grace", func(t *testing.T, h *regHarness, _ map[string]string) {
			if err := h.reg.Stop(registryKeyB, "requester-a"); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}, 2, 2, 2},
		{"stop_one_of_two_requesters", func(t *testing.T, h *regHarness, _ map[string]string) {
			if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}, 2, 2, 1},
		{"last_stop_arms_the_grace", func(t *testing.T, h *regHarness, _ map[string]string) {
			if err := h.reg.Stop(registryKey, "requester-b"); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}, 2, 2, 0},
		{"the_grace_elapses_and_the_sweeper_closes_both", func(t *testing.T, h *regHarness, _ map[string]string) {
			h.elapse(DefaultIdleGrace + time.Second)
			for _, key := range []LogicalKey{registryKey, registryKeyB} {
				if live := h.opener.stillOpen(key); live != 0 {
					t.Errorf("%s still has %d open sources after the grace elapsed, want 0",
						key.ContainerID[:8], live)
				}
			}
		}, 2, 0, 0},
	}
}

// T8 — the scripted lifecycle: joining, repeating, stopping what is not there, two
// independent keys, and the last requester out closing the source (AC2, AC3, AC4).
func TestRegistryStateTransitions(t *testing.T) {
	h := newRegHarness(t)
	seen := map[string]string{}
	for _, step := range transitionScript() {
		t.Run(step.name, func(t *testing.T) {
			step.run(t, h, seen)
			if opens := h.opener.totalOpens(); opens != step.wantOpens {
				t.Errorf("OpenFunc called %d times in total, want %d", opens, step.wantOpens)
			}
			c := h.counts()
			if c.openGauge != step.wantOpen || c.leaseGauge != step.wantLeases {
				t.Errorf("counts %s, want %d open and %d leases", c, step.wantOpen, step.wantLeases)
			}
		})
	}
}

// T9 — the same script, with the registry's map in view: after every step both gauges equal
// the maintained counts and equal a fresh walk of the map (AC3).
func TestGaugesEqualRecomputedRegistryState(t *testing.T) {
	h := newRegHarness(t)
	seen := map[string]string{}
	for _, step := range transitionScript() {
		step.run(t, h, seen)
		if c := h.counts(); !c.agree() {
			t.Fatalf("after %s: %s — the gauges, the maintained counts and the map disagree", step.name, c)
		}
	}
}

// T10 (MVP-M3-A12 T15, replacing the A08 case that asserted every stats key was refused) —
// a registry built with no stats pipeline is *structurally* unable to open one: the refusal
// lands before any open and before any sink is built, so a stats source can never inherit the
// JetStream log path, while the log path on the same registry still opens normally
// (invariant 6; spec MVP-M3-A12 D11).
func TestStatsStreamTypeRejectedWithoutStatsPipeline(t *testing.T) {
	h := newRegHarness(t)
	generation, err := h.reg.Start(context.Background(), registryStatsKey, "requester-a", 0, testOpenOptions)
	if !errors.Is(err, ErrStreamTypeUnsupported) || generation != "" {
		t.Fatalf("Start(stats) = %q, %v; want ErrStreamTypeUnsupported and no generation", generation, err)
	}
	if opens, sinks := h.opener.totalOpens(), h.sinks.built(); opens != 0 || sinks != 0 {
		t.Errorf("a rejected stats start opened %d sources and built %d sinks, want 0 and 0", opens, sinks)
	}
	if h.start(t, registryKey, "requester-a") == "" {
		t.Error("the log path stopped working on a registry with no stats pipeline")
	}
	if c := h.counts(); !c.agree() || c.openGauge != 1 {
		t.Errorf("counts %s, want the one log source and nothing from the refusal", c)
	}
}

// T11 — a failed open is shared by every waiter, unwraps to the underlying sentinel, moves no
// gauge, and leaves the key free to retry with a fresh generation (AC3, AC6).
func TestOpenFailurePaths(t *testing.T) {
	t.Run("single_start", func(t *testing.T) {
		h := newRegHarness(t)
		h.opener.failWith(errOpenBoom)
		_, err := h.reg.Start(context.Background(), registryKey, "requester-a", 0, testOpenOptions)
		if !errors.Is(err, errOpenBoom) {
			t.Fatalf("Start = %v, want an error unwrapping to the injected sentinel", err)
		}
		if c := h.counts(); !c.agree() || c.openGauge != 0 || c.leaseGauge != 0 {
			t.Errorf("counts %s after a failed open, want both at 0", c)
		}
	})

	t.Run("concurrent_starts_share_one_failing_open", func(t *testing.T) {
		h := newRegHarness(t)
		h.opener.failWith(errOpenBoom)
		gate := h.opener.gate(registryKey)
		errs := make([]error, 3)
		var wg sync.WaitGroup
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, errs[i] = h.reg.Start(context.Background(), registryKey, fmt.Sprintf("requester-%d", i), 0, testOpenOptions)
			}(i)
		}
		waitFor(t, "the open to be in flight", func() bool { return h.opener.opens(registryKey) == 1 })
		close(gate)
		wg.Wait()
		for i, err := range errs {
			if !errors.Is(err, errOpenBoom) {
				t.Errorf("waiter %d got %v, want the shared wrapped failure", i, err)
			}
		}
		if opens := h.opener.opens(registryKey); opens != 1 {
			t.Errorf("OpenFunc called %d times for three concurrent starts, want 1", opens)
		}
		if c := h.counts(); !c.agree() || c.openGauge != 0 || c.leaseGauge != 0 {
			t.Errorf("counts %s, want both at 0", c)
		}
	})

	t.Run("retry_after_a_failure_mints_a_fresh_generation", func(t *testing.T) {
		h := newRegHarness(t)
		h.opener.failWith(errOpenBoom)
		if _, err := h.reg.Start(context.Background(), registryKey, "requester-a", 0, testOpenOptions); err == nil {
			t.Fatal("the first Start succeeded, want the injected failure")
		}
		h.opener.failWith(nil)
		generation := h.start(t, registryKey, "requester-a")
		if generation == "" {
			t.Fatal("the retry returned an empty generation")
		}
		if opens := h.opener.opens(registryKey); opens != 2 {
			t.Errorf("OpenFunc called %d times, want 2 — the failure must not poison the key", opens)
		}
		if c := h.counts(); !c.agree() || c.openGauge != 1 || c.leaseGauge != 1 {
			t.Errorf("counts %s after the retry, want one open source and one lease", c)
		}
	})
}

// T12 — a sink that cannot be built closes the source it was built for rather than leaking it
// (AC4).
func TestSinkFactoryFailureClosesTheSource(t *testing.T) {
	h := newRegHarness(t)
	baseline := runtime.NumGoroutine() // after the harness: the sweeper is not a leak (A09 D6)
	h.sinks.failWith(errSinkBorn)
	_, err := h.reg.Start(context.Background(), registryKey, "requester-a", 0, testOpenOptions)
	if !errors.Is(err, errSinkBorn) {
		t.Fatalf("Start = %v, want the wrapped sink-factory failure", err)
	}
	if live := h.opener.stillOpen(registryKey); live != 0 {
		t.Errorf("%d sources are still open after the sink failed, want 0", live)
	}
	if _, ok := h.reg.Generation(registryKey); ok {
		t.Error("the record survived a sink-factory failure")
	}
	if c := h.counts(); !c.agree() || c.openGauge != 0 || c.leaseGauge != 0 {
		t.Errorf("counts %s, want both at 0", c)
	}
	waitGoroutines(t, baseline)
}

// T13 — Start's ctx bounds the open call and nothing else: cancelling it the instant Start
// returns must not end the source (AC6, spec D15). This is the bug that passes every
// single-caller test and breaks the moment MVP-M3-A10 lands.
func TestStartContextBoundsOnlyTheOpen(t *testing.T) {
	h := newRegHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	generation, err := h.reg.Start(ctx, registryKey, "requester-a", 0, testOpenOptions)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	cancel()

	src := h.opener.latest()
	src.entries <- testEntry(0, []byte("after the cancel"))
	src.entries <- testEntry(1, []byte("still flowing"))
	waitFor(t, "the batch to reach the sink", func() bool { return len(h.sinks.collected()) == 1 })

	for _, event := range h.opener.ledger() {
		if strings.HasPrefix(event, "close:") {
			t.Fatalf("cancelling Start's ctx closed the source (%s)", event)
		}
	}
	if got, ok := h.reg.Generation(registryKey); !ok || got != generation {
		t.Errorf("Generation = %q, %v after the ctx cancel; want the source still in force at %s",
			got, ok, generation)
	}
	if c := h.counts(); !c.agree() || c.openGauge != 1 {
		t.Errorf("counts %s, want the source still counted", c)
	}
}

// T14 — Close shuts every source, joins every goroutine, zeroes both gauges, and is
// idempotent; Start afterwards is refused (AC4).
func TestCloseShutsEverySourceAndIsIdempotent(t *testing.T) {
	baseline := runtime.NumGoroutine()
	h := newRegHarness(t)
	keys := []LogicalKey{
		registryKey,
		registryKeyB,
		{HostID: testHostID, ContainerID: strings.Repeat("e", 64), StreamType: StreamTypeLogs},
	}
	for _, key := range keys {
		h.start(t, key, "requester-a")
	}
	if err := h.reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, key := range keys {
		if live := h.opener.stillOpen(key); live != 0 {
			t.Errorf("%s still has %d open sources after Close", key.ContainerID[:8], live)
		}
	}
	if c := h.counts(); !c.agree() || c.openGauge != 0 || c.leaseGauge != 0 {
		t.Errorf("counts %s after Close, want both at 0", c)
	}
	waitGoroutines(t, baseline)
	if err := h.reg.Close(); err != nil {
		t.Errorf("the second Close = %v, want nil", err)
	}
	if _, err := h.reg.Start(context.Background(), registryKey, "requester-a", 0, testOpenOptions); !errors.Is(err, ErrRegistryClosed) {
		t.Errorf("Start after Close = %v, want ErrRegistryClosed", err)
	}
}

// T15 — the entries of the source reach the configured sink as a LogBatch carrying the
// registry's host id, the record's generation, and the sequence bounds the source itself
// issued — never arithmetic over a count (AC7).
func TestEntriesReachTheSinkAsBatches(t *testing.T) {
	h := newRegHarness(t)
	generation := h.start(t, registryKey, "requester-a")
	src := h.opener.latest()
	src.entries <- testEntry(7, []byte("first"))
	src.entries <- testEntry(9, []byte("second"))
	waitFor(t, "the batch to reach the sink", func() bool { return len(h.sinks.collected()) == 1 })

	b := h.sinks.collected()[0]
	if b.GetHostId() != testHostID || b.GetContainerId() != testContainerID ||
		b.GetStreamGeneration() != generation {
		t.Errorf("batch %s/%s/%s, want %s/%s/%s", b.GetHostId(), b.GetContainerId(),
			b.GetStreamGeneration(), testHostID, testContainerID, generation)
	}
	if b.GetFirstSequence() != 7 || b.GetLastSequence() != 9 {
		t.Errorf("batch sequences %d..%d, want 7..9 — the source's own, not a count",
			b.GetFirstSequence(), b.GetLastSequence())
	}
	if h.sinks.gens[0] != generation || h.sinks.keys[0] != registryKey {
		t.Errorf("the sink was built for %v/%s, want %v/%s", h.sinks.keys[0], h.sinks.gens[0],
			registryKey, generation)
	}
}

// T16 — the generation in force is always the one Source.Key() reported, minted through the
// configured GenerationFunc seam and never by the registry itself (AC5).
func TestGenerationSeamIsHonoured(t *testing.T) {
	h := newRegHarness(t)
	if _, ok := h.reg.Generation(registryKey); ok {
		t.Error("Generation reported a source for a key nothing has opened")
	}
	generation := h.start(t, registryKey, "requester-a")
	if generation != "gen-001" || h.minted() != 1 {
		t.Errorf("generation %q after %d mints, want gen-001 from exactly one call of the configured minter",
			generation, h.minted())
	}
	if src := h.opener.latest(); src.key.StreamGeneration != generation {
		t.Errorf("Generation %s does not match Source.Key()'s %s", generation, src.key.StreamGeneration)
	}
	if got, ok := h.reg.Generation(registryKey); !ok || got != generation {
		t.Errorf("Generation = %q, %v; want %s, true", got, ok, generation)
	}
}

// MVP-M3-A10 T12 — the per-agent cap bounds Docker sources under the registry's own lock, not
// in the caller. N concurrent starts on N distinct keys, all released from one barrier, open
// exactly MaxSources sources and the rest get ErrStreamLimitExceeded: a caller that counted
// first and started second would let every one of them through (spec MVP-M3-A10 D16).
func TestRegistryMaxSourcesCapsDistinctKeys(t *testing.T) {
	const cap, starts = 4, 16
	h := newRegHarness(t, func(cfg *RegistryConfig) { cfg.MaxSources = cap })

	keys := make([]LogicalKey, starts)
	for i := range keys {
		keys[i] = LogicalKey{
			HostID:      testHostID,
			ContainerID: fmt.Sprintf("%02x%s", i, strings.Repeat("e", 62)),
			StreamType:  StreamTypeLogs,
		}
	}
	errs := make([]error, starts)
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < starts; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-release
			_, errs[i] = h.reg.Start(context.Background(), keys[i], "requester-a", 0, testOpenOptions)
		}(i)
	}
	close(release)
	wg.Wait()

	accepted, refused, held := 0, 0, -1
	for i, err := range errs {
		switch {
		case err == nil:
			accepted, held = accepted+1, i
		case errors.Is(err, ErrStreamLimitExceeded):
			refused++
		default:
			t.Errorf("Start %d: %v, want nil or ErrStreamLimitExceeded", i, err)
		}
	}
	if accepted != cap || refused != starts-cap {
		t.Errorf("%d accepted and %d refused out of %d, want %d and %d", accepted, refused, starts, cap, starts-cap)
	}
	if opens := h.opener.totalOpens(); opens != cap {
		t.Errorf("OpenFunc called %d times with a cap of %d, want %d", opens, cap, cap)
	}
	if c := h.counts(); !c.agree() || c.openWalk != int64(cap) {
		t.Errorf("counts %s, want %d open and all three in agreement", c, cap)
	}

	// A join of a key already held is never capped: the bound is on sources, not requesters.
	// Which keys won the race is not decided here, so the join is made against one that did.
	if held < 0 {
		t.Fatal("no start was accepted, so the join below would prove nothing")
	}
	if _, err := h.reg.Start(context.Background(), keys[held], "requester-b", 0, testOpenOptions); err != nil {
		t.Errorf("a join at the cap was refused: %v", err)
	}
	if opens := h.opener.totalOpens(); opens != cap {
		t.Errorf("OpenFunc called %d times after the join, want %d", opens, cap)
	}
}

// MVP-M3-A10 T13 — load-bearing. The opener is handed a context derived from the registry's
// base, never from the Start call that asked for the open: OpenFunc's ctx bounds the whole
// docker.LogStream, so an RPC handler's `defer cancel()` would otherwise kill the follow stream
// the instant its reply went out. Cancelling Start's context after it returns must leave the
// source's context live and the source still delivering (spec MVP-M3-A10 D11; D-48).
func TestOpenFuncNeverReceivesStartContext(t *testing.T) {
	h := newRegHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	generation, err := h.reg.Start(ctx, registryKey, "requester-a", 0, testOpenOptions)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	cancel()

	srcCtx, _ := h.opener.handed(0)
	if srcCtx.Err() != nil {
		t.Fatalf("the source context is %v after Start's was cancelled: the handler's context reached OpenFunc", srcCtx.Err())
	}
	// And the stream is not merely un-cancelled — it is still running: an entry pushed after
	// the cancel reaches the sink through the batcher the registry owns.
	src := h.opener.latest()
	src.entries <- &messagingv1.LogEntry{Sequence: 1, ContainerId: testContainerID, Data: []byte("x")}
	src.entries <- &messagingv1.LogEntry{Sequence: 2, ContainerId: testContainerID, Data: []byte("y")}
	waitFor(t, "a batch to reach the sink after Start's context was cancelled",
		func() bool { return len(h.sinks.collected()) > 0 })
	if got, ok := h.reg.Generation(registryKey); !ok || got != generation {
		t.Errorf("Generation = %q, %v after the cancel; want %s still in force", got, ok, generation)
	}
}

// MVP-M3-A10 T14 — per-request options reach OpenFunc only on the branch that opens. A second
// Start with different options joins and its options are dropped, which is the mechanical form
// of the card's "joins what exists": there is no second open for them to reach. The generation
// minter is the registry's on every call, never the caller's (spec MVP-M3-A10 D14).
func TestOpenOptionsReachOpenFuncOnlyOnFirstOpen(t *testing.T) {
	h := newRegHarness(t)
	first := OpenOptions{TailLines: 250, IncludeStdout: true, IncludeStderr: true}
	second := OpenOptions{TailLines: 17, IncludeStdout: true, IncludeStderr: false}

	generation, err := h.reg.Start(context.Background(), registryKey, "requester-a", 0, first)
	if err != nil {
		t.Fatalf("first Start: %v", err)
	}
	joined, err := h.reg.Start(context.Background(), registryKey, "requester-b", 0, second)
	if err != nil {
		t.Fatalf("second Start: %v", err)
	}
	if joined != generation {
		t.Errorf("the second Start returned generation %q, want the standing %q", joined, generation)
	}
	if opens := h.opener.opens(registryKey); opens != 1 {
		t.Fatalf("OpenFunc called %d times for two Starts on one key, want exactly 1", opens)
	}
	_, got := h.opener.handed(0)
	if got.TailLines != first.TailLines || got.IncludeStdout != first.IncludeStdout ||
		got.IncludeStderr != first.IncludeStderr {
		t.Errorf("the open carried %+v, want the first requester's %+v", got, first)
	}
	if got.NewGeneration == nil {
		t.Error("the open carried no minter: the registry must supply its own, not the caller's")
	}
}

// MVP-M3-A11 T8 — the queue is the registry's, one per open source, and it is what keeps the
// Docker reader running. With a sink that only returns when its context dies, every entry the
// source emits is still consumed, the bound holds, both drop counters move, and Close joins
// the drain *and* the pump for every source without leaking either (AC5, AC1).
func TestRegistryOwnsPublishQueuePerSource(t *testing.T) {
	const entries = 400

	baseline := runtime.NumGoroutine()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var sinkCalls int64
	blockedSink := func(LogicalKey, string) (SinkFunc, error) {
		return func(ctx context.Context, _ *messagingv1.LogBatch) error {
			atomic.AddInt64(&sinkCalls, 1)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, nil
	}
	h := newRegHarness(t, func(c *RegistryConfig) {
		c.NewSink = blockedSink
		c.PublishQueueMaxBytes = 4 << 10 // small enough that 400 entries must overflow it
	})

	h.start(t, registryKey, "requester-a")
	src := h.opener.latest()
	for i := 0; i < entries; i++ {
		e := &messagingv1.LogEntry{Sequence: uint64(i), ContainerId: testContainerID, //nolint:gosec // G115: test fixture
			TimestampUnixNano: testNow.UnixNano(), Data: []byte(strings.Repeat("y", 64))}
		select {
		case src.entries <- e:
		case <-time.After(5 * time.Second):
			t.Fatalf("the source stalled at entry %d: a blocked sink must not stop the reader", i)
		}
	}
	waitFor(t, "the queue to overflow behind the blocked sink",
		func() bool { return h.m.QueueOverflowTotal.Value() > 0 && h.m.LogEntriesDroppedTotal.Value() > 0 })
	t.Logf("%d entries through a blocked sink: %d dropped over %d overflows, %d sink calls",
		entries, h.m.LogEntriesDroppedTotal.Value(), h.m.QueueOverflowTotal.Value(), atomic.LoadInt64(&sinkCalls))

	if err := h.reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := h.counts(); got.openGauge != 0 || got.leaseGauge != 0 {
		t.Errorf("after Close: %s, want every gauge at zero", got)
	}
	waitGoroutines(t, baseline)
}

// MVP-M3-A11 T9 — a warner that cannot be built fails the open exactly as a sink that cannot
// be built does: the record is abandoned, the source is closed, no gauge moves and the caller
// gets the cause. A stream whose drop warnings could never be published is not a stream worth
// opening (AC5).
func TestRegistryPropagatesWarnerFactoryError(t *testing.T) {
	errWarnerBorn := errors.New("natsclient: status publisher refused")
	h := newRegHarness(t, func(c *RegistryConfig) {
		c.NewWarner = func(LogicalKey, string) (WarnFunc, error) { return nil, errWarnerBorn }
	})

	_, err := h.reg.Start(context.Background(), registryKey, "requester-a", 0, testOpenOptions)
	if !errors.Is(err, errWarnerBorn) {
		t.Fatalf("Start = %v, want the warner factory's cause", err)
	}
	if got := h.counts(); !got.agree() || got.openGauge != 0 || got.leaseGauge != 0 {
		t.Errorf("after an abandoned open: %s, want every count at zero", got)
	}
	if live := h.opener.stillOpen(registryKey); live != 0 {
		t.Errorf("%d sources left open after an abandoned open, want 0", live)
	}
	if _, ok := h.reg.Generation(registryKey); ok {
		t.Error("a generation is in force for a key whose open was abandoned")
	}
}

// ---------------------------------------------------------------------------------------
// MVP-M3-A12 — the stats pipeline through the same lease machinery.
//
// The doubles below are deliberately *separate objects* from the log opener and sink
// recorder. "A stats key never reaches RegistryConfig.NewSink" is only observable if the two
// factories are distinguishable, and that is invariant 6's whole enforcement point here.

var registryStatsKey = LogicalKey{HostID: testHostID, ContainerID: testContainerID, StreamType: StreamTypeStats}

// fakeStatsSource mirrors *docker.StatsStream as the registry uses it, cap-1 channel included.
type fakeStatsSource struct {
	key     Key
	logical LogicalKey
	samples chan *messagingv1.ContainerStats
	opener  *fakeStatsOpener
	once    sync.Once
}

func (s *fakeStatsSource) Key() Key                                    { return s.key }
func (s *fakeStatsSource) Samples() <-chan *messagingv1.ContainerStats { return s.samples }

func (s *fakeStatsSource) Close() error {
	s.once.Do(func() {
		close(s.samples)
		s.opener.closed(s.logical)
	})
	return nil
}

type fakeStatsOpener struct {
	mu      sync.Mutex
	calls   map[LogicalKey]int
	closes  map[LogicalKey]int
	live    map[LogicalKey]int
	sources []*fakeStatsSource
}

func newFakeStatsOpener() *fakeStatsOpener {
	return &fakeStatsOpener{calls: map[LogicalKey]int{}, closes: map[LogicalKey]int{}, live: map[LogicalKey]int{}}
}

func (o *fakeStatsOpener) open(_ context.Context, key LogicalKey, opts OpenOptions) (StatsSource, error) {
	src := &fakeStatsSource{
		key:     Key{HostID: key.HostID, ContainerID: key.ContainerID, StreamGeneration: opts.NewGeneration()},
		logical: key,
		samples: make(chan *messagingv1.ContainerStats, 1),
		opener:  o,
	}
	o.mu.Lock()
	o.calls[key]++
	o.live[key]++
	o.sources = append(o.sources, src)
	o.mu.Unlock()
	return src, nil
}

func (o *fakeStatsOpener) closed(key LogicalKey) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.live[key]--
	o.closes[key]++
}

func (o *fakeStatsOpener) opens(k LogicalKey) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.calls[k]
}
func (o *fakeStatsOpener) closures(k LogicalKey) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.closes[k]
}
func (o *fakeStatsOpener) stillOpen(k LogicalKey) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.live[k]
}

func (o *fakeStatsOpener) latest() *fakeStatsSource {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.sources) == 0 {
		return nil
	}
	return o.sources[len(o.sources)-1]
}

// statsSinkRecorder is the StatsSinkFactory seam. It takes no generation: an ephemeral root
// carries none (telemetry.proto:15-16).
type statsSinkRecorder struct {
	mu      sync.Mutex
	calls   int
	samples []*messagingv1.ContainerStats
}

func (s *statsSinkRecorder) factory(LogicalKey) (StatsSinkFunc, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return func(_ context.Context, m *messagingv1.ContainerStats) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.samples = append(s.samples, m)
		return nil
	}, nil
}

func (s *statsSinkRecorder) built() int { s.mu.Lock(); defer s.mu.Unlock(); return s.calls }

func (s *statsSinkRecorder) collected() []*messagingv1.ContainerStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*messagingv1.ContainerStats(nil), s.samples...)
}

// statsHarness is the log harness with the stats seam wired in beside it.
type statsHarness struct {
	*regHarness
	statsOpener *fakeStatsOpener
	statsSinks  *statsSinkRecorder
	warners     *atomic.Int64
}

func newStatsHarness(t *testing.T, tunes ...func(*RegistryConfig)) *statsHarness {
	t.Helper()
	o, sinks, warners := newFakeStatsOpener(), &statsSinkRecorder{}, &atomic.Int64{}
	h := newRegHarness(t, append([]func(*RegistryConfig){func(c *RegistryConfig) {
		c.OpenStats = o.open
		c.NewStatsSink = sinks.factory
		c.NewWarner = func(LogicalKey, string) (WarnFunc, error) {
			warners.Add(1)
			return func(context.Context, *messagingv1.StreamStatus) error { return nil }, nil
		}
	}}, tunes...)...)
	return &statsHarness{regHarness: h, statsOpener: o, statsSinks: sinks, warners: warners}
}

// T14 (A12) — a stats stream runs on the *same* lease machinery as a log stream: one source
// per logical key however many requesters join, samples reaching the injected sink, and Stop
// plus the idle grace plus one sweep closing the source exactly once. leases.go is unchanged;
// this case is what proves it did not need to change (AC2).
func TestStatsStreamLifecycle(t *testing.T) {
	logs := &syncBuffer{}
	h := newStatsHarness(t, withLogger(logs))
	generation := h.start(t, registryStatsKey, "requester-a")
	if generation == "" {
		t.Fatal("Start(stats) returned no stream_generation")
	}
	keyedLine(t, logs, "stream opened", registryStatsKey, generation) // A16 T3: the stats stream start

	sample := &messagingv1.ContainerStats{
		SchemaVersion: 1, HostId: testHostID, ContainerId: testContainerID, TimestampUnixNano: 7,
	}
	h.statsOpener.latest().samples <- sample
	waitFor(t, "the sample reaching the stats sink", func() bool { return len(h.statsSinks.collected()) == 1 })

	if joined := h.start(t, registryStatsKey, "requester-b"); joined != generation {
		t.Errorf("the second requester got generation %q, want the one in force %q", joined, generation)
	}
	if n := h.statsOpener.opens(registryStatsKey); n != 1 {
		t.Errorf("OpenStats called %d times for one logical key, want 1", n)
	}

	for _, id := range []string{"requester-a", "requester-b"} {
		if err := h.reg.Stop(registryStatsKey, id); err != nil {
			t.Fatalf("Stop(%s): %v", id, err)
		}
	}
	if n := h.statsOpener.stillOpen(registryStatsKey); n != 1 {
		t.Errorf("the source closed on Stop; the idle grace is what closes it (%d open)", n)
	}
	h.elapse(DefaultIdleGrace + time.Second)
	waitFor(t, "the stats source closing after the idle grace",
		func() bool { return h.statsOpener.stillOpen(registryStatsKey) == 0 })
	if n := h.statsOpener.closures(registryStatsKey); n != 1 {
		t.Errorf("the source was closed %d times, want exactly 1", n)
	}
	if h.reg.ActiveStatsStreams() != 0 {
		t.Errorf("ActiveStatsStreams() = %d after the close, want 0", h.reg.ActiveStatsStreams())
	}
}

// T16-T17 (A12) — the regression D5 fixes. active_docker_log_streams is a log-named gauge:
// admitting a stats source must not move it, and closing the log source must take it to 0
// while the stats source is still open. active_stream_leases stays the total across both
// types, and the heartbeat's count comes from the registry accessor (AC7, D4, D5).
func TestGaugesSeparateLogAndStatsSources(t *testing.T) {
	setUp := func(t *testing.T) *statsHarness {
		t.Helper()
		h := newStatsHarness(t)
		h.start(t, registryKey, "requester-a")
		h.start(t, registryStatsKey, "requester-a")
		return h
	}

	t.Run("one_of_each_open", func(t *testing.T) {
		h := setUp(t)
		if got := h.m.ActiveDockerLogStreams.Value(); got != 1 {
			t.Errorf("active_docker_log_streams = %d, want 1 — a stats source is not a log stream", got)
		}
		if got := h.m.ActiveStreamLeases.Value(); got != 2 {
			t.Errorf("active_stream_leases = %d, want 2 across both stream types", got)
		}
		if got := h.reg.ActiveStatsStreams(); got != 1 {
			t.Errorf("ActiveStatsStreams() = %d, want 1", got)
		}
	})

	t.Run("closing_the_log_source_leaves_the_stats_source", func(t *testing.T) {
		h := setUp(t)
		if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
			t.Fatalf("Stop(logs): %v", err)
		}
		h.elapse(DefaultIdleGrace + time.Second)
		waitFor(t, "the log source closing", func() bool { return h.opener.stillOpen(registryKey) == 0 })
		if got := h.m.ActiveDockerLogStreams.Value(); got != 0 {
			t.Errorf("active_docker_log_streams = %d after the log source closed, want 0", got)
		}
		if got := h.reg.ActiveStatsStreams(); got != 1 {
			t.Errorf("ActiveStatsStreams() = %d, want the surviving stats source's 1", got)
		}
		if got := h.m.ActiveStreamLeases.Value(); got != 1 {
			t.Errorf("active_stream_leases = %d, want the stats requester's 1", got)
		}
	})
}

// T18 (A12) — invariant 6, structurally. Opening a stats key builds no log sink, no warner
// and no publish queue: the log path's sink is a JetStream LogPublisher, so a stats source
// that reached it would be durable telemetry on the wrong transport, and nothing about the
// message would look wrong (AC3; spec D3, D6).
func TestStatsSourceNeverBuildsALogSink(t *testing.T) {
	h := newStatsHarness(t)
	h.start(t, registryStatsKey, "requester-a")

	if built := h.sinks.built(); built != 0 {
		t.Errorf("RegistryConfig.NewSink was invoked %d times for a stats key, want 0", built)
	}
	if n := h.warners.Load(); n != 0 {
		t.Errorf("RegistryConfig.NewWarner was invoked %d times for a stats key, want 0", n)
	}
	if built := h.statsSinks.built(); built != 1 {
		t.Errorf("NewStatsSink was invoked %d times, want exactly 1", built)
	}
	h.reg.mu.Lock()
	rec := h.reg.sources[registryStatsKey]
	queue, pump, logSrc, statsSrc := rec.queue, rec.pumpDone, rec.src, rec.stats
	h.reg.mu.Unlock()
	if queue != nil || pump != nil {
		t.Errorf("the stats record carries a publish queue (%v) or a pump (%v); the stats path has neither",
			queue != nil, pump != nil)
	}
	if logSrc != nil || statsSrc == nil {
		t.Errorf("the record holds src=%v stats=%v, want only the stats source", logSrc != nil, statsSrc != nil)
	}
}

// endedLen and endedHas read the record of self-ended log generations under the lock.
func (h *regHarness) endedLen() int {
	h.reg.mu.Lock()
	defer h.reg.mu.Unlock()
	return len(h.reg.ended)
}

func (h *regHarness) endedHas(k LogicalKey) bool {
	h.reg.mu.Lock()
	defer h.reg.mu.Unlock()
	_, ok := h.reg.ended[k]
	return ok
}

// selfEnd simulates Docker EOF on key's open source and waits for the drain to reap it.
func (h *regHarness) selfEnd(t *testing.T, key LogicalKey) {
	t.Helper()
	var src *fakeSource
	h.opener.mu.Lock()
	for _, s := range h.opener.sources {
		if s.logical == key {
			src = s
		}
	}
	h.opener.mu.Unlock()
	if src == nil {
		t.Fatalf("no source was opened for %s", key.ContainerID[:8])
	}
	src.end()
	waitFor(t, "the source's reap", func() bool {
		h.reg.mu.Lock()
		defer h.reg.mu.Unlock()
		_, live := h.reg.sources[key]
		return !live
	})
}

// T1–T5, T9 (A15) — TakeLastGeneration's contract, spec MVP-M6-A15 §6.3: the live generation
// unconsumed, else a self-ended one exactly once and only while fresh, and never anything a
// non-self-end path left behind. No row may open or mint (AC1, AC3, AC4; D2, D3, D5, D6).
func TestTakeLastGeneration(t *testing.T) {
	take := func(t *testing.T, h *regHarness, key LogicalKey, want string, wantOK bool) {
		t.Helper()
		if got, ok := h.reg.TakeLastGeneration(key); got != want || ok != wantOK {
			t.Fatalf("TakeLastGeneration(%s) = (%q, %v), want (%q, %v)", key.ContainerID[:8], got, ok, want, wantOK)
		}
	}
	noEntry := func(t *testing.T, h *regHarness) {
		t.Helper()
		take(t, h, registryKey, "", false)
		if n := h.endedLen(); n != 0 {
			t.Errorf("%d ended entries, want 0: only a self-ended source is remembered (D3)", n)
		}
	}
	rows := []struct {
		name                 string
		run                  func(t *testing.T, h *regHarness)
		wantOpens, wantMints int
	}{
		{"self_end_is_taken_once", func(t *testing.T, h *regHarness) {
			h.start(t, registryKey, "requester-a")
			h.selfEnd(t, registryKey)
			take(t, h, registryKey, "gen-001", true)
			take(t, h, registryKey, "", false)
			if _, ok := h.reg.Generation(registryKey); ok {
				t.Error("Generation reports the reaped key: it must stay live only, or runningPrecheck " +
					"skips CONTAINER_NOT_RUNNING for an exited container (D2)")
			}
		}, 1, 1},
		{"live_is_reported_not_consumed", func(t *testing.T, h *regHarness) {
			h.start(t, registryKey, "requester-a")
			take(t, h, registryKey, "gen-001", true)
			take(t, h, registryKey, "gen-001", true)
			if g, ok := h.reg.Generation(registryKey); !ok || g != "gen-001" || h.endedLen() != 0 {
				t.Errorf("after two takes Generation = (%q, %v) with %d ended entries, want the live "+
					"gen-001 and none", g, ok, h.endedLen())
			}
		}, 1, 1},
		{"fresh_until_ttl", func(t *testing.T, h *regHarness) {
			h.start(t, registryKey, "requester-a")
			h.start(t, registryKeyB, "requester-a")
			h.selfEnd(t, registryKey)
			h.selfEnd(t, registryKeyB)
			h.clock.advance(endedGenerationTTL - time.Nanosecond) // no sweep: freshness is the lookup's own
			take(t, h, registryKey, "gen-001", true)
			h.clock.advance(time.Nanosecond)
			take(t, h, registryKeyB, "", false)
			if h.endedHas(registryKeyB) {
				t.Error("an expired entry survived the lookup that found it expired")
			}
		}, 2, 2},
		{"reopen_clears_the_entry", func(t *testing.T, h *regHarness) {
			h.start(t, registryKey, "requester-a")
			h.selfEnd(t, registryKey)
			if second := h.start(t, registryKey, "requester-a"); second != "gen-002" {
				t.Fatalf("the reopen returned %q, want gen-002", second)
			}
			if h.endedHas(registryKey) {
				t.Error("the reaped entry survived the new generation's publish (D6)")
			}
			take(t, h, registryKey, "gen-002", true)
		}, 2, 2},
		{"idle_grace_close", func(t *testing.T, h *regHarness) {
			h.start(t, registryKey, "requester-a")
			if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			h.elapse(DefaultIdleGrace + time.Second) // sweep joins the drain, reap included
			noEntry(t, h)
		}, 1, 1},
		{"registry_close", func(t *testing.T, h *regHarness) {
			h.start(t, registryKey, "requester-a")
			if err := h.reg.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			noEntry(t, h)
		}, 1, 1},
		{"failed_open", func(t *testing.T, h *regHarness) {
			h.opener.failWith(errOpenBoom)
			if _, err := h.reg.Start(context.Background(), registryKey, "requester-a", 0, testOpenOptions); err == nil {
				t.Fatal("Start succeeded with a failing opener")
			}
			noEntry(t, h)
		}, 1, 0},
		{"pending_reopen_reports_reaped", func(t *testing.T, h *regHarness) {
			h.start(t, registryKey, "requester-a")
			h.selfEnd(t, registryKey)
			gate := h.opener.gate(registryKey)
			reopened := make(chan string, 1)
			go func() {
				g, _ := h.reg.Start(context.Background(), registryKey, "requester-a", 0, testOpenOptions)
				reopened <- g
			}()
			waitFor(t, "the reopen to be in flight", func() bool { return h.opener.opens(registryKey) == 2 })
			take(t, h, registryKey, "gen-001", true) // the die concerns the reaped generation
			close(gate)
			if g := <-reopened; g != "gen-002" {
				t.Fatalf("the gated reopen published %q, want gen-002", g)
			}
		}, 2, 2},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			h := newRegHarness(t)
			r.run(t, h)
			if opens, minted := h.opener.totalOpens(), h.minted(); opens != r.wantOpens || minted != r.wantMints {
				t.Errorf("%d opens and %d mints, want %d and %d: a lookup must never open or mint (AC4)",
					opens, minted, r.wantOpens, r.wantMints)
			}
			if v := h.opener.doubleOpens(); len(v) != 0 {
				t.Errorf("double opens recorded: %v", v)
			}
		})
	}
}

// T6–T7 (A15) — invariant 5 on the new map: at most one entry per log key and never more than
// maxEndedGenerations, oldest evicted, stats never recorded; and the sweeper alone empties it
// once the TTL has passed (AC2, AC3; D3, D4).
func TestEndedGenerationsAreBounded(t *testing.T) {
	t.Run("cap_evicts_oldest", func(t *testing.T) {
		h := newRegHarness(t)
		keyAt := func(i int) LogicalKey {
			return LogicalKey{HostID: testHostID, ContainerID: fmt.Sprintf("%064x", i), StreamType: StreamTypeLogs}
		}
		t0 := h.clock.now()
		h.reg.mu.Lock()
		defer h.reg.mu.Unlock()
		for i := 0; i <= maxEndedGenerations; i++ {
			h.reg.recordEndedLocked(keyAt(i), fmt.Sprintf("gen-%d", i), t0.Add(time.Duration(i)*time.Millisecond))
		}
		_, oldest := h.reg.ended[keyAt(0)]
		_, newest := h.reg.ended[keyAt(maxEndedGenerations)]
		if n := len(h.reg.ended); n != maxEndedGenerations || oldest || !newest {
			t.Fatalf("%d entries (oldest kept %v, newest kept %v), want %d with only the oldest evicted",
				n, oldest, newest, maxEndedGenerations)
		}
		h.reg.recordEndedLocked(LogicalKey{HostID: testHostID, ContainerID: testContainerID, StreamType: StreamTypeStats},
			"gen-stats", t0.Add(time.Hour))
		h.reg.recordEndedLocked(keyAt(1), "gen-again", t0.Add(time.Hour))
		_, second := h.reg.ended[keyAt(2)]
		if n := len(h.reg.ended); n != maxEndedGenerations || !second || h.reg.ended[keyAt(1)].generation != "gen-again" {
			t.Errorf("%d entries after a stats record and a re-reap (key 2 kept %v, key 1 holds %q), want "+
				"%d: stats records nothing, and a re-reap overwrites its own entry and evicts nobody",
				n, second, h.reg.ended[keyAt(1)].generation, maxEndedGenerations)
		}
	})

	t.Run("sweep_prunes_without_lookup", func(t *testing.T) {
		h := newRegHarness(t)
		h.start(t, registryKey, "requester-a")
		h.selfEnd(t, registryKey)
		if n := h.endedLen(); n != 1 {
			t.Fatalf("%d ended entries after a self-end, want 1", n)
		}
		h.elapse(endedGenerationTTL)
		if n := h.endedLen(); n != 0 {
			t.Errorf("%d ended entries after the TTL and one sweep, want 0: the time bound must not "+
				"depend on a lookup ever arriving", n)
		}
	})
}
