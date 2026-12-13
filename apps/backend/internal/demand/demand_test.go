package demand

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Every case here drives the manager against an injected Control fake and an injected clock and
// ticker, so no case sleeps for time to pass and none needs a NATS server: the wire itself is
// covered by natsclient's TestStreamControlRoundTrips.

const (
	testHost = "host_01"
	opStart  = "start"
	opRenew  = "renew"
	opStop   = "stop"
)

var (
	cidA = strings.Repeat("a1", 32)
	cidB = strings.Repeat("b2", 32)
	keyA = Key{HostID: testHost, ContainerID: cidA, StreamType: StreamTypeLogs}
	keyB = Key{HostID: testHost, ContainerID: cidB, StreamType: StreamTypeStats}
)

// call is one stream-control RPC the manager issued.
type call struct {
	op    string
	key   Key
	lease time.Duration
	opts  natsclient.StreamOptions
}

// mode is how one host's agent behaves: the zero value answers at once; hang blocks until the
// call's context ends; delay waits d (on the clock in force — the bubble's under synctest) and
// then fails with err, or answers when err is nil.
type mode struct {
	hang  bool
	delay time.Duration
	err   error
}

// rec is one call with when it started and ended and its context's error at return.
type rec struct {
	call
	at, end time.Time
	ctxErr  error
}

// fakeControl is the agent as far as these cases are concerned: it records every call, answers
// from an injected reply function or a per-host mode, and counts calls in flight.
type fakeControl struct {
	mu                    sync.Mutex
	calls                 []call
	recs                  []rec
	reply                 func(call) (string, error)
	modes                 map[string]mode
	inflight, maxInflight int
}

func (f *fakeControl) record(ctx context.Context, c call) (string, error) {
	f.mu.Lock()
	f.calls = append(f.calls, c)
	i := len(f.recs)
	f.recs = append(f.recs, rec{call: c, at: time.Now()})
	n, reply, md := len(f.calls), f.reply, f.modes[c.key.HostID]
	f.inflight++
	f.maxInflight = max(f.maxInflight, f.inflight)
	f.mu.Unlock()
	err := md.wait(ctx)
	f.mu.Lock()
	f.inflight--
	f.recs[i].end, f.recs[i].ctxErr = time.Now(), ctx.Err()
	f.mu.Unlock()
	switch {
	case err != nil:
		return "", err
	case reply != nil:
		return reply(c)
	}
	return fmt.Sprintf("gen-%d", n), nil
}

// wait returns what natsclient would (spec §7): a deadline is ErrHostUnavailable, a cancel bare.
func (md mode) wait(ctx context.Context) error {
	var timer <-chan time.Time
	switch {
	case md.hang:
	case md.delay > 0:
		timer = time.After(md.delay)
	default:
		return md.err
	}
	select {
	case <-timer:
		return md.err
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.Canceled) {
			return fmt.Errorf("fake control: %w", ctx.Err())
		}
		return fmt.Errorf("fake control: %w: %w", natsclient.ErrHostUnavailable, ctx.Err())
	}
}

func (f *fakeControl) snapshot() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.calls...)
}

// records returns hostID's calls in order, or every call for "".
func (f *fakeControl) records(hostID string) []rec {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []rec
	for _, r := range f.recs {
		if hostID == "" || r.key.HostID == hostID {
			out = append(out, r)
		}
	}
	return out
}

func (f *fakeControl) answer(reply func(call) (string, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reply = reply
}

func (f *fakeControl) set(hostID string, md mode) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.modes == nil {
		f.modes = map[string]mode{}
	}
	f.modes[hostID] = md
}

func (f *fakeControl) inFlight() (now, peak int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inflight, f.maxInflight
}

func (f *fakeControl) StartLogStream(ctx context.Context, hostID, containerID string, lease time.Duration, opts natsclient.StreamOptions) (string, error) {
	return f.record(ctx, call{op: opStart, key: Key{hostID, containerID, StreamTypeLogs}, lease: lease, opts: opts})
}

func (f *fakeControl) RenewLogStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error) {
	return f.record(ctx, call{op: opRenew, key: Key{hostID, containerID, StreamTypeLogs}, lease: lease})
}

func (f *fakeControl) StopLogStream(ctx context.Context, hostID, containerID string) error {
	_, err := f.record(ctx, call{op: opStop, key: Key{hostID, containerID, StreamTypeLogs}})
	return err
}

func (f *fakeControl) StartStatsStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error) {
	return f.record(ctx, call{op: opStart, key: Key{hostID, containerID, StreamTypeStats}, lease: lease})
}

func (f *fakeControl) RenewStatsStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error) {
	return f.record(ctx, call{op: opRenew, key: Key{hostID, containerID, StreamTypeStats}, lease: lease})
}

func (f *fakeControl) StopStatsStream(ctx context.Context, hostID, containerID string) error {
	_, err := f.record(ctx, call{op: opStop, key: Key{hostID, containerID, StreamTypeStats}})
	return err
}

// clock is the injected Config.Now: it only moves when a case moves it.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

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

// harness is a manager wired to the fake, the clock and an unbuffered tick channel.
type harness struct {
	m    *Manager
	ctrl *fakeControl
	tick chan time.Time
	clk  *clock
	logs *syncBuffer
}

const (
	testRenew = time.Second // ticks are manual; this only sets the R/2 budgets (spec L1-M2-B08 §7 gotcha 6)
	testLease = 45 * time.Second
	testTTL   = 150 * time.Second
)

var testOptions = natsclient.StreamOptions{IncludeStdout: true, IncludeStderr: true, IncludeTimestamps: true}

func newHarness(t *testing.T, tweak func(*Config)) *harness {
	t.Helper()
	h := &harness{
		ctrl: &fakeControl{},
		tick: make(chan time.Time),
		clk:  &clock{t: time.Date(2026, 9, 18, 12, 0, 0, 0, time.UTC)},
		logs: &syncBuffer{},
	}
	cfg := Config{
		Control: h.ctrl, RenewInterval: testRenew, LeaseDuration: testLease, EntryTTL: testTTL,
		MaxEntries: 1024, MaxEntriesPerHost: 256,
		StartOptions: testOptions, Now: h.clk.now, Tick: h.tick, Logger: logging.New(h.logs, slog.LevelDebug),
	}
	if tweak != nil {
		tweak(&cfg)
	}
	m, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.m = m
	return h
}

// run starts the owned goroutine and closes it at the end of the case.
func (h *harness) run(t *testing.T) {
	t.Helper()
	if err := h.m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := h.m.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
}

// drive sends n ticks. The channel is unbuffered, so the i-th send returns only once the loop
// has finished the (i-1)-th pass and come back to its select — ticks never overlap.
func (h *harness) drive(t *testing.T, n int) {
	t.Helper()
	for i := range n {
		select {
		case h.tick <- h.clk.now():
		case <-time.After(3 * time.Second):
			t.Fatalf("the demand loop did not accept tick %d within 3s", i+1)
		}
	}
}

// waitCalls blocks until the fake has recorded exactly want calls and returns them, failing if
// the count overshoots or is still short after 3 s.
func waitCalls(t *testing.T, f *fakeControl, want int) []call {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		got := f.snapshot()
		switch {
		case len(got) == want:
			return got
		case len(got) > want:
			t.Fatalf("%d calls recorded, want %d: %+v", len(got), want, got)
		case time.Now().After(deadline):
			t.Fatalf("%d calls recorded within 3s, want %d: %+v", len(got), want, got)
		}
	}
}

func (h *harness) entries() int {
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	return len(h.m.entries)
}

// perHostCounts checks the spec L1-M2-B11 §6.3 invariant under m.mu — perHost[h] is exactly h's
// live entries, and no zero count is kept — and returns a copy of the counts.
func (h *harness) perHostCounts(t *testing.T) map[string]int {
	t.Helper()
	h.m.mu.Lock()
	defer h.m.mu.Unlock()
	want := map[string]int{}
	for k := range h.m.entries {
		want[k.HostID]++
	}
	if !maps.Equal(want, h.m.perHost) {
		t.Errorf("perHost = %v, want %v counted from the entries", h.m.perHost, want)
	}
	return maps.Clone(h.m.perHost)
}

// T1 — New validates its whole configuration and returns an error rather than a half-built
// manager, including the cross-check that an entry must outlive one tick. Both caps are required
// and the per-host one may not exceed the global one (spec L1-M2-B11 T11, D12).
func TestNew(t *testing.T) {
	valid := Config{Control: &fakeControl{}, RenewInterval: testRenew, LeaseDuration: testLease, EntryTTL: testTTL,
		MaxEntries: 1024, MaxEntriesPerHost: 256}
	for _, row := range []struct {
		name  string
		tweak func(*Config)
	}{
		{"nil_control", func(c *Config) { c.Control = nil }},
		{"zero_renew_interval", func(c *Config) { c.RenewInterval = 0 }},
		{"negative_lease", func(c *Config) { c.LeaseDuration = -time.Second }},
		{"zero_entry_ttl", func(c *Config) { c.EntryTTL = 0 }},
		{"entry_ttl_within_one_tick", func(c *Config) { c.EntryTTL = c.RenewInterval }},
		{"zero_max_entries", func(c *Config) { c.MaxEntries = 0 }},
		{"zero_max_entries_per_host", func(c *Config) { c.MaxEntriesPerHost = 0 }},
		{"per_host_above_global", func(c *Config) { c.MaxEntriesPerHost = c.MaxEntries + 1 }},
	} {
		cfg := valid
		row.tweak(&cfg)
		if m, err := New(cfg); err == nil || m != nil {
			t.Errorf("%s: New = %v, %v; want a nil manager and an error", row.name, m, err)
		}
	}
	m, err := New(valid)
	if err != nil || m.max != 1024 || m.maxPerHost != 256 || m.now == nil || m.log == nil {
		t.Fatalf("New(valid) = %v; want both caps as given and the defaults for Now and Logger", err)
	}
}

// T2 — the first acquire for a key sends exactly one Start*, carrying the configured lease and
// the configured log options, and nothing else (spec AC1 clause 1, AC2).
func TestAcquireFirstSendsOneStart(t *testing.T) {
	h := newHarness(t, nil)
	h.run(t)
	if err := h.m.Acquire(context.Background(), keyA); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	calls := waitCalls(t, h.ctrl, 1)
	want := call{op: opStart, key: keyA, lease: testLease, opts: testOptions}
	if calls[0] != want {
		t.Errorf("call %+v, want %+v", calls[0], want)
	}
	// A stats key takes the stats surface, and the agent ignores log options there.
	if err := h.m.Acquire(context.Background(), keyB); err != nil {
		t.Fatalf("Acquire(stats): %v", err)
	}
	calls = waitCalls(t, h.ctrl, 2)
	if wantStats := (call{op: opStart, key: keyB, lease: testLease}); calls[1] != wantStats {
		t.Errorf("stats call %+v, want %+v", calls[1], wantStats)
	}
}

// T3 — additional acquires for a key already under demand send no RPC at all: recovery of a key
// whose Start* failed is the ticker's job, not the next acquirer's, so acquire rate can never
// drive RPC rate (spec AC1 clause 2, D10).
func TestAcquireAdditionalSendsNothing(t *testing.T) {
	h := newHarness(t, nil)
	h.run(t)
	for i := range 4 {
		if err := h.m.Acquire(context.Background(), keyA); err != nil {
			t.Fatalf("Acquire %d: %v", i+1, err)
		}
	}
	calls := waitCalls(t, h.ctrl, 1)
	if calls[0].op != opStart {
		t.Errorf("call %+v, want one start", calls[0])
	}
	h.m.mu.Lock()
	refs := h.m.entries[keyA].refs
	h.m.mu.Unlock()
	if refs != 4 {
		t.Errorf("refs = %d after four acquires, want 4", refs)
	}
}

// T5 — releasing a reference that is not the last keeps the entry and its renewal; releasing the
// last one removes it, sends the best-effort Stop* and stops renewal for good (spec AC1 clause 4).
func TestReleaseStopsRenewal(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, nil)
	h.run(t)
	if err := h.m.Acquire(ctx, keyA); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := h.m.Acquire(ctx, keyA); err != nil {
		t.Fatalf("second Acquire: %v", err)
	}
	waitCalls(t, h.ctrl, 1)

	h.m.Release(ctx, keyA) // refs 2 -> 1: no Stop*, renewal continues
	h.drive(t, 1)
	calls := waitCalls(t, h.ctrl, 2)
	if calls[1].op != opRenew {
		t.Fatalf("after a non-final release the tick sent %+v, want a renew", calls[1])
	}

	h.m.Release(ctx, keyA) // the last reference
	calls = waitCalls(t, h.ctrl, 3)
	if calls[2] != (call{op: opStop, key: keyA}) {
		t.Errorf("final release sent %+v, want one stop for %v", calls[2], keyA)
	}
	if h.entries() != 0 {
		t.Errorf("%d entries after the last release, want 0", h.entries())
	}
	h.drive(t, 2)
	if got := h.ctrl.snapshot(); len(got) != 3 {
		t.Errorf("%d calls after two further ticks, want the renewal stopped at 3: %+v", len(got), got)
	}
}

// T7 — Renew refreshes the TTL and does nothing else: no RPC for a known key, ErrNoDemand for an
// unknown one, which is the caller's signal to Acquire instead (spec D14, H2).
func TestRenewRefreshesTTLOnly(t *testing.T) {
	h := newHarness(t, nil)
	h.run(t)
	if err := h.m.Acquire(context.Background(), keyA); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	waitCalls(t, h.ctrl, 1)
	h.m.mu.Lock()
	before := h.m.entries[keyA].expiresAt
	h.m.mu.Unlock()

	h.clk.advance(testTTL / 2)
	if err := h.m.Renew(keyA); err != nil {
		t.Fatalf("Renew: %v", err)
	}
	h.m.mu.Lock()
	after := h.m.entries[keyA].expiresAt
	h.m.mu.Unlock()
	if !after.Equal(before.Add(testTTL / 2)) {
		t.Errorf("expiresAt %v, want %v extended by half a TTL", after, before)
	}
	if err := h.m.Renew(keyB); !errors.Is(err, ErrNoDemand) {
		t.Errorf("Renew(unknown) = %v, want %v", err, ErrNoDemand)
	}
	if got := h.ctrl.snapshot(); len(got) != 1 {
		t.Errorf("%d calls, want Renew to issue none: %+v", len(got), got)
	}
}

// T12 — the demand map is bounded: a new key at MaxEntries is refused with no RPC, while a key
// already under demand still acquires (spec AC7, D12; invariant 5).
func TestMaxEntriesBoundsTheMap(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, func(c *Config) { c.MaxEntries, c.MaxEntriesPerHost = 2, 2 })
	h.run(t)
	for _, k := range []Key{keyA, keyB} {
		if err := h.m.Acquire(ctx, k); err != nil {
			t.Fatalf("Acquire(%v): %v", k, err)
		}
	}
	waitCalls(t, h.ctrl, 2)

	third := Key{HostID: testHost, ContainerID: cidB, StreamType: StreamTypeLogs}
	if err := h.m.Acquire(ctx, third); !errors.Is(err, ErrDemandFull) {
		t.Errorf("Acquire at the bound = %v, want %v", err, ErrDemandFull)
	}
	if got := h.ctrl.snapshot(); len(got) != 2 {
		t.Errorf("%d calls, want a refused acquire to issue none: %+v", len(got), got)
	}
	if err := h.m.Acquire(ctx, keyA); err != nil {
		t.Errorf("Acquire on an existing key at the bound = %v, want it to succeed", err)
	}
	if h.entries() != 2 {
		t.Errorf("%d entries, want 2", h.entries())
	}
}

// T14 — an invalid key is rejected before any RPC, so nothing unvalidated can reach a subject
// constructor (invariant 4 adjacency).
func TestKeyValidate(t *testing.T) {
	for _, row := range []struct {
		name string
		key  Key
		want error
	}{
		{"empty_host", Key{"", cidA, StreamTypeLogs}, subjects.ErrInvalidHostID},
		{"wildcard_host", Key{"host.*", cidA, StreamTypeLogs}, subjects.ErrInvalidHostID},
		{"empty_container", Key{testHost, "", StreamTypeLogs}, subjects.ErrInvalidContainerID},
		{"spaced_container", Key{testHost, "a b", StreamTypeLogs}, subjects.ErrInvalidContainerID},
		{"greedy_container", Key{testHost, ">", StreamTypeLogs}, subjects.ErrInvalidContainerID},
		{"unknown_stream_type", Key{testHost, cidA, StreamType("events")}, ErrInvalidKey},
		{"empty_stream_type", Key{testHost, cidA, ""}, ErrInvalidKey},
	} {
		h := newHarness(t, nil)
		err := h.m.Acquire(context.Background(), row.key)
		if !errors.Is(err, ErrInvalidKey) || !errors.Is(err, row.want) {
			t.Errorf("%s: Acquire = %v, want %v wrapping %v", row.name, err, ErrInvalidKey, row.want)
		}
		if got := h.ctrl.snapshot(); len(got) != 0 {
			t.Errorf("%s: %d calls, want none: %+v", row.name, len(got), got)
		}
	}
	for _, k := range []Key{keyA, keyB} {
		if err := k.Validate(); err != nil {
			t.Errorf("Validate(%v) = %v, want nil", k, err)
		}
	}
}

// T15 — the map, the refcount and the loop share one key under concurrent acquire and release.
// One reference is held throughout, so the contract is exact: one Start* at the beginning, one
// Stop* at the end, and nothing in between.
func TestConcurrentAcquireRelease(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, nil)
	h.run(t)
	if err := h.m.Acquire(ctx, keyA); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	waitCalls(t, h.ctrl, 1)

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8 {
				if err := h.m.Acquire(ctx, keyA); err != nil {
					t.Errorf("concurrent Acquire: %v", err)
					return
				}
				if err := h.m.Renew(keyA); err != nil {
					t.Errorf("concurrent Renew: %v", err)
				}
				h.m.Release(ctx, keyA)
			}
		}()
	}
	wg.Wait()

	h.m.mu.Lock()
	refs := h.m.entries[keyA].refs
	h.m.mu.Unlock()
	if refs != 1 {
		t.Errorf("refs = %d after balanced concurrent acquires and releases, want 1", refs)
	}
	h.m.Release(ctx, keyA)
	calls := waitCalls(t, h.ctrl, 2)
	if calls[0].op != opStart || calls[1].op != opStop || h.entries() != 0 {
		t.Errorf("calls %+v with %d entries left, want exactly one start then one stop and no entry",
			calls, h.entries())
	}
}

// The two hosts of the per-host cap cases; every isolation case runs both (L1_DESIGN.md §8).
const (
	host1 = "host_01"
	host2 = "host_02"
)

var cidC = strings.Repeat("c3", 32)

// acquireAll acquires keys in order and fails the case on the first error.
func acquireAll(t *testing.T, m *Manager, keys ...Key) {
	t.Helper()
	for _, k := range keys {
		if err := m.Acquire(context.Background(), k); err != nil {
			t.Fatalf("Acquire(%v): %v", k, err)
		}
	}
}

// L1-M2-B11 T7 — a host at its cap is refused with ErrDemandFull and no RPC, while another host
// still acquires the very same container ids, and an existing key of the capped host still
// acquires (spec L1-M2-B11 AC3, AC1, D10; invariant 9).
func TestPerHostCapIsolatesHosts(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, func(c *Config) { c.MaxEntries, c.MaxEntriesPerHost = 8, 2 })
	acquireAll(t, h.m, logsKey(host1, cidA), logsKey(host1, cidB))

	if err := h.m.Acquire(ctx, logsKey(host1, cidC)); !errors.Is(err, ErrDemandFull) || !strings.Contains(err.Error(), "for host") {
		t.Errorf("host_01's third new key = %v, want %v naming the per-host cap", err, ErrDemandFull)
	}
	if got := h.ctrl.records(host1); len(got) != 2 {
		t.Errorf("host_01 has %d calls, want the refusal to send none", len(got))
	}
	acquireAll(t, h.m, logsKey(host2, cidA), logsKey(host2, cidB))
	if got := h.ctrl.records(host2); len(got) != 2 || got[0].op != opStart || got[1].op != opStart {
		t.Errorf("host_02 calls %+v, want two starts while host_01 is at its cap", got)
	}
	if err := h.m.Acquire(ctx, logsKey(host1, cidA)); err != nil {
		t.Errorf("an existing host_01 key at the cap = %v, want it to acquire", err)
	}
	if got := h.ctrl.records(""); len(got) != 4 {
		t.Errorf("%d calls, want the existing-key acquire to send none", len(got))
	}
	if got := h.perHostCounts(t); got[host1] != 2 || got[host2] != 2 {
		t.Errorf("perHost = %v, want 2 for each host", got)
	}
}

// L1-M2-B11 T8 — the per-host count follows the entry out of the map on both removal paths, the
// last Release and the pass's expiry, so a host at its cap acquires again after either (spec
// L1-M2-B11 AC3, D10).
func TestPerHostCountFollowsReleaseAndExpiry(t *testing.T) {
	ctx := context.Background()
	for _, row := range []struct {
		name  string
		drop  func(t *testing.T, h *harness)
		calls int // every RPC once the drop has settled
	}{
		{"release", func(_ *testing.T, h *harness) { h.m.Release(ctx, logsKey(host1, cidA)) }, 5},
		{"expiry", func(t *testing.T, h *harness) {
			h.clk.advance(testTTL - time.Second)
			for _, k := range []Key{logsKey(host2, cidA), logsKey(host2, cidB)} {
				if err := h.m.Renew(k); err != nil {
					t.Fatalf("Renew(%v): %v", k, err)
				}
			}
			h.clk.advance(time.Second) // host_01's entries are now due; host_02's were renewed
			h.drive(t, 1)
		}, 8},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, func(c *Config) { c.MaxEntries, c.MaxEntriesPerHost = 8, 2 })
			h.run(t)
			acquireAll(t, h.m, logsKey(host1, cidA), logsKey(host1, cidB), logsKey(host2, cidA), logsKey(host2, cidB))
			if err := h.m.Acquire(ctx, logsKey(host1, cidC)); !errors.Is(err, ErrDemandFull) {
				t.Fatalf("host_01 at its cap = %v, want %v", err, ErrDemandFull)
			}
			row.drop(t, h)
			waitCalls(t, h.ctrl, row.calls)
			counts := h.perHostCounts(t)
			if counts[host2] != 2 {
				t.Errorf("perHost = %v, want host_02 untouched at 2", counts)
			}
			if err := h.m.Acquire(ctx, logsKey(host1, cidC)); err != nil {
				t.Errorf("host_01 after its %s = %v, want it to acquire", row.name, err)
			}
			h.perHostCounts(t)
		})
	}
}

// L1-M2-B11 T9 — the global cap is still one budget shared by every host: a host under its own
// cap is refused once the map is full, and acquires again once another host releases (spec
// L1-M2-B11 AC3, D11, R3).
func TestGlobalCapStillBoundsAllHosts(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, func(c *Config) { c.MaxEntries, c.MaxEntriesPerHost = 3, 2 })
	acquireAll(t, h.m, logsKey(host1, cidA), logsKey(host1, cidB), logsKey(host2, cidA))
	err := h.m.Acquire(ctx, logsKey(host2, cidB))
	if !errors.Is(err, ErrDemandFull) || strings.Contains(err.Error(), "for host") {
		t.Errorf("host_02 under its own cap with the map full = %v, want %v naming the global cap", err, ErrDemandFull)
	}
	h.m.Release(ctx, logsKey(host1, cidA))
	if err := h.m.Acquire(ctx, logsKey(host2, cidB)); err != nil {
		t.Errorf("host_02 after host_01 released = %v, want it to acquire", err)
	}
	if got := h.perHostCounts(t); got[host1] != 1 || got[host2] != 2 {
		t.Errorf("perHost = %v, want host_01 1 and host_02 2", got)
	}
}

// L1-M2-B11 T10 — concurrent Acquire and Release over two hosts keep the per-host count exact:
// no sample ever shows a host above its cap or the map above the global one, and balanced use
// leaves both maps empty. The runtime's map-misuse detector backs this without -race (spec
// L1-M2-B11 AC3, AC4, D15; §7 F3).
func TestConcurrentAcquireReleaseKeepsPerHostCountsExact(t *testing.T) {
	const perHostCap, globalCap, workers, iterations = 3, 8, 8, 64
	ctx := context.Background()
	h := newHarness(t, func(c *Config) { c.MaxEntries, c.MaxEntriesPerHost = globalCap, perHostCap })
	cids := []string{cidA, cidB, cidC, strings.Repeat("d4", 32)}

	stop, sampled := make(chan struct{}), make(chan int)
	go func() {
		n := 0
		for {
			select {
			case <-stop:
				sampled <- n
				return
			default:
			}
			total := 0
			for host, c := range h.perHostCounts(t) {
				if c > perHostCap {
					t.Errorf("sample %d: %s holds %d keys, cap %d", n, host, c, perHostCap)
				}
				total += c
			}
			if total > globalCap {
				t.Errorf("sample %d: %d keys, global cap %d", n, total, globalCap)
			}
			n++
		}
	}()

	var wg sync.WaitGroup
	for g := range 2 * workers {
		host := []string{host1, host2}[g%2]
		wg.Go(func() {
			for i := range iterations {
				k := logsKey(host, cids[(g*7+i)%len(cids)])
				switch err := h.m.Acquire(ctx, k); {
				case err == nil:
					h.m.Release(ctx, k)
				case !errors.Is(err, ErrDemandFull):
					t.Errorf("Acquire(%v) = %v, want nil or %v", k, err, ErrDemandFull)
				}
			}
		})
	}
	wg.Wait()
	close(stop)
	if n := <-sampled; n == 0 {
		t.Error("no mid-run sample was taken")
	}
	if got := h.perHostCounts(t); len(got) != 0 || h.entries() != 0 {
		t.Errorf("after balanced use: perHost %v and %d entries, want both empty", got, h.entries())
	}
}

// L1-M3-B14 T5 — the host reload's release: every entry of a host keep refuses goes, refs and all,
// with no RPC; the other host is untouched; a later Release of a dropped key sends nothing; and the
// per-host count is exact afterwards, so the removed host re-acquires its whole cap (spec
// L1-M3-B14 AC3, AC4, D7).
func TestRetainHosts(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, func(c *Config) { c.MaxEntries, c.MaxEntriesPerHost = 8, 3 })
	statsX := Key{HostID: host2, ContainerID: cidC, StreamType: StreamTypeStats}
	acquireAll(t, h.m, logsKey(host2, cidA), logsKey(host2, cidA), logsKey(host2, cidB), statsX,
		logsKey(host1, cidA), logsKey(host1, cidB))
	before := len(h.ctrl.snapshot())
	keep := func(id string) bool { return id != host2 }

	t.Run("drops_the_host_without_rpc", func(t *testing.T) {
		if n := h.m.RetainHosts(keep); n != 3 || h.m.HostLen(host2) != 0 || h.m.HostLen(host1) != 2 {
			t.Errorf("RetainHosts = %d, HostLen = %d/%d; want 3 dropped, host_02 0 and host_01 2", n, h.m.HostLen(host2), h.m.HostLen(host1))
		}
		if err := h.m.Renew(logsKey(host2, cidA)); !errors.Is(err, ErrNoDemand) {
			t.Errorf("Renew of a dropped key = %v, want %v", err, ErrNoDemand)
		}
		h.m.Release(ctx, logsKey(host2, cidA))
		if n := h.m.RetainHosts(keep); n != 0 || len(h.ctrl.snapshot()) != before {
			t.Errorf("second RetainHosts = %d, %d calls after; want 0 and no RPC (no Stop*) from either", n, len(h.ctrl.snapshot())-before)
		}
		for _, k := range []Key{logsKey(host1, cidA), logsKey(host1, cidB)} {
			if err := h.m.Renew(k); err != nil {
				t.Errorf("host_01's %v renews %v, want nil", k, err)
			}
		}
	})
	t.Run("per_host_count_exact", func(t *testing.T) {
		acquireAll(t, h.m, logsKey(host2, cidA), logsKey(host2, cidB), logsKey(host2, cidC))
		if got := h.perHostCounts(t); got[host2] != 3 {
			t.Errorf("perHost = %v, want host_02 back at its cap of 3", got)
		}
	})
}
