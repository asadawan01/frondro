package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The batcher is tested through its public surface with two injected seams — a frozen Now
// and a fake timer factory that keeps an armed/stopped ledger — so nothing here sleeps or
// depends on a real clock (spec MVP-M2-A06 D9). "No running timer" is the ledger balancing.

const (
	testHostID     = "host_01"
	testGeneration = "0123456789abcdef0123456789abcdef"
)

var (
	testContainerID = strings.Repeat("c", 64)
	batchKey        = Key{HostID: testHostID, ContainerID: testContainerID, StreamGeneration: testGeneration}
	testNow         = time.Date(2026, 9, 16, 12, 0, 0, 0, time.UTC)
	errSinkBoom     = errors.New("sink refused the batch")
)

func testEntry(seq uint64, data []byte) *messagingv1.LogEntry {
	return &messagingv1.LogEntry{
		Sequence:          seq,
		ContainerId:       testContainerID,
		TimestampUnixNano: testNow.Add(-time.Minute).UnixNano(),
		Stream:            messagingv1.LogEntry_STREAM_STDOUT,
		Data:              data,
	}
}

type collector struct {
	batches []*messagingv1.LogBatch
	calls   int
	err     error
}

func (c *collector) collect(_ context.Context, b *messagingv1.LogBatch) error {
	c.calls++
	if c.err != nil {
		return c.err
	}
	c.batches = append(c.batches, b)
	return nil
}

// timerLedger is the D8 observation point: every Timer it hands out shares one channel the
// test fires by hand, and armed must equal stopped once Run has returned.
type timerLedger struct {
	armed, stopped int
	delays         []time.Duration
	fire           chan time.Time
}

func (l *timerLedger) arm(d time.Duration) Timer {
	l.armed++
	l.delays = append(l.delays, d)
	return &fakeTimer{ledger: l}
}

type fakeTimer struct {
	ledger *timerLedger
	done   bool
}

func (f *fakeTimer) Chan() <-chan time.Time { return f.ledger.fire }

func (f *fakeTimer) Stop() bool {
	if f.done {
		return false
	}
	f.done = true
	f.ledger.stopped++
	return true
}

type harness struct {
	b      *Batcher
	sink   *collector
	timers *timerLedger
	ids    int
}

func newHarness(t *testing.T, limits BatchLimits, tunes ...func(*BatcherConfig)) *harness {
	t.Helper()
	h := &harness{sink: &collector{}, timers: &timerLedger{fire: make(chan time.Time)}}
	cfg := BatcherConfig{
		HostID:     testHostID,
		Key:        batchKey,
		Limits:     limits,
		Sink:       h.sink.collect,
		NewBatchID: func() string { h.ids++; return fmt.Sprintf("batch-%02d", h.ids) },
		Now:        func() time.Time { return testNow },
		NewTimer:   h.timers.arm,
	}
	for _, tune := range tunes {
		tune(&cfg)
	}
	b, err := NewBatcher(cfg)
	if err != nil {
		t.Fatalf("NewBatcher: %v", err)
	}
	h.b = b
	return h
}

func roomyLimits() BatchLimits {
	return BatchLimits{MaxDelay: time.Second, MaxEntries: 100, MaxBytes: 1 << 20}
}

// TestBatcherAdd covers the pure accumulator: the two size triggers, the oversized-entry
// path and the fail-fast guards. None of it touches a timer.
func TestBatcherAdd(t *testing.T) {
	ctx := context.Background()

	// T1 — the Done-when burst: 250 entries cap at 100 per batch and stay contiguous and
	// ascending across the boundary (AC1, AC3).
	t.Run("flushes_at_max_entries", func(t *testing.T) {
		h := newHarness(t, roomyLimits())
		for i := uint64(0); i < 250; i++ {
			if err := h.b.Add(ctx, testEntry(i, []byte("line"))); err != nil {
				t.Fatalf("Add(%d): %v", i, err)
			}
		}
		if len(h.sink.batches) != 2 {
			t.Fatalf("emitted %d batches, want 2", len(h.sink.batches))
		}
		if h.b.Len() != 50 || !h.b.Pending() {
			t.Errorf("open batch holds %d entries, want 50 still pending", h.b.Len())
		}
		want := uint64(0)
		for i, batch := range h.sink.batches {
			if got := len(batch.GetEntries()); got != 100 {
				t.Errorf("batch %d holds %d entries, want 100", i, got)
			}
			if batch.GetFirstSequence() != want || batch.GetLastSequence() != want+99 {
				t.Errorf("batch %d spans %d..%d, want %d..%d", i,
					batch.GetFirstSequence(), batch.GetLastSequence(), want, want+99)
			}
			for _, e := range batch.GetEntries() {
				if e.GetSequence() != want {
					t.Fatalf("batch %d out of order: sequence %d, want %d", i, e.GetSequence(), want)
				}
				want++
			}
		}
	})

	// T2 — the byte trigger fires before the entry trigger, and the accounting really is an
	// upper bound on the wire size: if it undercounted, an emitted batch would exceed the
	// configured limit and later break A07's max_payload budget (AC3, D3, R3).
	t.Run("flushes_at_max_bytes", func(t *testing.T) {
		const maxBytes = 2048
		limits := BatchLimits{MaxDelay: time.Second, MaxEntries: 100, MaxBytes: maxBytes}
		h := newHarness(t, limits)
		payload := bytes.Repeat([]byte("x"), 200)
		for i := uint64(0); i < 30; i++ {
			if err := h.b.Add(ctx, testEntry(i, payload)); err != nil {
				t.Fatalf("Add(%d): %v", i, err)
			}
		}
		if len(h.sink.batches) == 0 {
			t.Fatal("no batch emitted: the byte trigger never fired")
		}
		for i, batch := range h.sink.batches {
			if n := proto.Size(batch); n > maxBytes {
				t.Errorf("batch %d serializes to %d bytes, over the %d limit", i, n, maxBytes)
			}
			if n := len(batch.GetEntries()); n >= limits.MaxEntries {
				t.Errorf("batch %d holds %d entries: the entry trigger fired, not the byte trigger", i, n)
			}
		}
		// The header budget must bound fields 1-8 even at their largest realistic values.
		header := &messagingv1.LogBatch{
			SchemaVersion: 1, BatchId: strings.Repeat("b", 32), HostId: strings.Repeat("h", 64),
			ContainerId: testContainerID, StreamGeneration: testGeneration,
			FirstSequence: math.MaxUint64, LastSequence: math.MaxUint64,
			IngestTimestampUnixNano: math.MaxInt64,
		}
		if n := proto.Size(header); n > batchHeaderBudget {
			t.Errorf("batchHeaderBudget = %d but a full header is %d bytes", batchHeaderBudget, n)
		}
	})

	// T3 — the Done-when 128 KB clause: an oversized entry arriving mid-batch closes the
	// partial batch and then emits alone, exceeding the limit rather than being dropped or
	// split. Two batches, in order (AC1, AC3, D4).
	t.Run("oversized_entry_emits_alone", func(t *testing.T) {
		const maxBytes = 64 << 10
		h := newHarness(t, BatchLimits{MaxDelay: time.Second, MaxEntries: 100, MaxBytes: maxBytes})
		for i := uint64(0); i < 3; i++ {
			if err := h.b.Add(ctx, testEntry(i, []byte("small"))); err != nil {
				t.Fatalf("Add(%d): %v", i, err)
			}
		}
		if err := h.b.Add(ctx, testEntry(3, bytes.Repeat([]byte("L"), 128<<10))); err != nil {
			t.Fatalf("Add(oversized): %v", err)
		}
		if len(h.sink.batches) != 2 {
			t.Fatalf("emitted %d batches, want 2 (the partial, then the oversized one)", len(h.sink.batches))
		}
		partial, alone := h.sink.batches[0], h.sink.batches[1]
		if len(partial.GetEntries()) != 3 || partial.GetLastSequence() != 2 {
			t.Errorf("partial batch holds %d entries ending at %d, want 3 ending at 2",
				len(partial.GetEntries()), partial.GetLastSequence())
		}
		if len(alone.GetEntries()) != 1 || alone.GetFirstSequence() != 3 || alone.GetLastSequence() != 3 {
			t.Errorf("oversized batch holds %d entries spanning %d..%d, want 1 at 3..3",
				len(alone.GetEntries()), alone.GetFirstSequence(), alone.GetLastSequence())
		}
		if n := proto.Size(alone); n <= maxBytes {
			t.Errorf("oversized batch is %d bytes, expected it to exceed the %d limit", n, maxBytes)
		}
		if h.b.Pending() {
			t.Error("a batch is still open after the oversized entry flushed")
		}
	})

	// T4 — fail fast, and leave the open batch exactly as it was: bounds that survive a
	// rejection can never describe entries the batch does not hold (AC3, D15).
	t.Run("rejects_bad_entries", func(t *testing.T) {
		foreign := testEntry(6, []byte("elsewhere"))
		foreign.ContainerId = strings.Repeat("d", 64)
		rows := []struct {
			name  string
			entry *messagingv1.LogEntry
			want  error
		}{
			{"equal_sequence", testEntry(5, []byte("dup")), ErrSequenceOutOfOrder},
			{"lower_sequence", testEntry(4, []byte("old")), ErrSequenceOutOfOrder},
			{"foreign_container_id", foreign, ErrEntryMismatch},
			{"nil_entry", nil, ErrEntryMismatch},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				h := newHarness(t, roomyLimits())
				if err := h.b.Add(ctx, testEntry(5, []byte("first"))); err != nil {
					t.Fatalf("Add: %v", err)
				}
				entries, size := h.b.Len(), h.b.Bytes()
				if err := h.b.Add(ctx, r.entry); !errors.Is(err, r.want) {
					t.Fatalf("Add error = %v, want %v", err, r.want)
				}
				if h.b.Len() != entries || h.b.Bytes() != size {
					t.Errorf("open batch changed after a rejection: %d/%d, was %d/%d",
						h.b.Len(), h.b.Bytes(), entries, size)
				}
				if h.sink.calls != 0 {
					t.Errorf("a rejection emitted %d batches", h.sink.calls)
				}
			})
		}
	})

	// T5 — every telemetry.proto:34-45 field is populated from the batcher's key and clock,
	// bounds come from the Span and stay right across a sequence gap (D-32), and each flush
	// mints its own batch_id (AC1, AC3).
	t.Run("batch_fields_are_complete", func(t *testing.T) {
		h := newHarness(t, roomyLimits())
		for _, seq := range []uint64{0, 1, 7} {
			if err := h.b.Add(ctx, testEntry(seq, []byte("body"))); err != nil {
				t.Fatalf("Add(%d): %v", seq, err)
			}
		}
		if err := h.b.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		batch := h.sink.batches[0]
		if batch.GetSchemaVersion() != 1 || batch.GetBatchId() != "batch-01" ||
			batch.GetHostId() != testHostID || batch.GetContainerId() != testContainerID ||
			batch.GetStreamGeneration() != testGeneration {
			t.Errorf("header fields wrong: %d/%s/%s/%s/%s", batch.GetSchemaVersion(), batch.GetBatchId(),
				batch.GetHostId(), batch.GetContainerId(), batch.GetStreamGeneration())
		}
		if batch.GetFirstSequence() != 0 || batch.GetLastSequence() != 7 {
			t.Errorf("bounds %d..%d over sequences 0,1,7; want 0..7 (never first+len-1)",
				batch.GetFirstSequence(), batch.GetLastSequence())
		}
		if batch.GetIngestTimestampUnixNano() != testNow.UnixNano() {
			t.Errorf("ingest_timestamp %d, want the flush clock %d",
				batch.GetIngestTimestampUnixNano(), testNow.UnixNano())
		}
		if n := len(batch.GetEntries()); n != 3 {
			t.Errorf("batch holds %d entries, want 3", n)
		}
		seen := map[string]bool{batch.GetBatchId(): true}
		for round := uint64(1); round <= 2; round++ {
			if err := h.b.Add(ctx, testEntry(7+round, []byte("more"))); err != nil {
				t.Fatalf("Add: %v", err)
			}
			if err := h.b.Flush(ctx); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			id := h.sink.batches[round].GetBatchId()
			if seen[id] {
				t.Errorf("batch_id %s reused", id)
			}
			seen[id] = true
		}
		if h.ids != 3 {
			t.Errorf("minted %d batch ids over 3 flushes, want 3", h.ids)
		}
	})
}

// TestBatcherFlush covers the flush path the delay timer walks into on every quiet cycle.
func TestBatcherFlush(t *testing.T) {
	// T6 — an empty flush emits nothing and mints no batch_id (AC3).
	t.Run("empty_flush_is_a_noop", func(t *testing.T) {
		h := newHarness(t, roomyLimits())
		if err := h.b.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if h.sink.calls != 0 || h.ids != 0 {
			t.Errorf("empty flush made %d sink calls and minted %d ids, want 0 and 0", h.sink.calls, h.ids)
		}
		if h.b.Pending() || h.b.Len() != 0 || h.b.Bytes() != batchHeaderBudget {
			t.Errorf("empty batcher reports %d entries / %d bytes", h.b.Len(), h.b.Bytes())
		}
	})
}

// TestBatcherRun covers the loop layer: the delay trigger, the timer lifecycle and the two
// exits. Every case drives the fake timer by hand, so no case waits on wall-clock time.
func TestBatcherRun(t *testing.T) {
	// T7 — the Done-when trickle: two entries under every size limit flush when the delay
	// timer fires, and the timer was armed for exactly MaxDelay (AC1, AC5).
	t.Run("delay_flushes_a_trickle", func(t *testing.T) {
		limits := BatchLimits{MaxDelay: 50 * time.Millisecond, MaxEntries: 100, MaxBytes: 1 << 20}
		h := newHarness(t, limits)
		in := make(chan *messagingv1.LogEntry)
		done := make(chan error, 1)
		go func() { done <- h.b.Run(context.Background(), in) }()

		in <- testEntry(0, []byte("a"))
		in <- testEntry(1, []byte("b"))
		h.timers.fire <- testNow // blocks until Run is waiting on the armed timer
		close(in)
		if err := <-done; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(h.sink.batches) != 1 || len(h.sink.batches[0].GetEntries()) != 2 {
			t.Fatalf("emitted %d batches, want one of 2 entries", len(h.sink.batches))
		}
		if h.timers.armed != 1 || h.timers.stopped != 1 {
			t.Errorf("timer ledger armed %d / stopped %d, want 1 / 1", h.timers.armed, h.timers.stopped)
		}
		if h.timers.delays[0] != limits.MaxDelay {
			t.Errorf("timer armed for %v, want %v", h.timers.delays[0], limits.MaxDelay)
		}
	})

	// T8 — one timer per open batch: three entries in one batch arm it once, the size-
	// triggered flush stops it, and the next entry arms a fresh one (AC5, D7).
	t.Run("timer_armed_once_per_open_batch", func(t *testing.T) {
		h := newHarness(t, BatchLimits{MaxDelay: time.Second, MaxEntries: 3, MaxBytes: 1 << 20})
		in := make(chan *messagingv1.LogEntry)
		done := make(chan error, 1)
		go func() { done <- h.b.Run(context.Background(), in) }()

		for i := uint64(0); i < 4; i++ {
			in <- testEntry(i, []byte("x"))
		}
		close(in)
		if err := <-done; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(h.sink.batches) != 2 ||
			len(h.sink.batches[0].GetEntries()) != 3 || len(h.sink.batches[1].GetEntries()) != 1 {
			t.Fatalf("emitted %d batches, want one of 3 then one of 1", len(h.sink.batches))
		}
		if h.timers.armed != 2 || h.timers.stopped != 2 {
			t.Errorf("timer ledger armed %d / stopped %d, want 2 / 2", h.timers.armed, h.timers.stopped)
		}
	})

	// T9 — a stream that never carries an entry arms no timer at all, whether it ends by a
	// closed channel or by its context, and Run starts no goroutine of its own (AC1, AC5, D8).
	t.Run("idle_stream_arms_no_timer", func(t *testing.T) {
		h := newHarness(t, roomyLimits())
		base := runtime.NumGoroutine()

		ended := make(chan *messagingv1.LogEntry)
		close(ended)
		if err := h.b.Run(context.Background(), ended); err != nil {
			t.Fatalf("Run over a stream that produced nothing: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := h.b.Run(ctx, make(chan *messagingv1.LogEntry)); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run over an open quiet stream = %v, want context.Canceled", err)
		}
		if h.timers.armed != 0 || h.timers.stopped != 0 {
			t.Errorf("a stream carrying no entry armed %d timers", h.timers.armed)
		}
		if h.sink.calls != 0 {
			t.Errorf("an empty stream emitted %d batches", h.sink.calls)
		}
		if n := runtime.NumGoroutine(); n > base {
			t.Errorf("Run left %d goroutine(s) behind", n-base)
		}
	})

	// T10 — MVP-M2-A05's termination contract: a closed Entries channel flushes the partial
	// batch, stops the timer and returns nil (AC1, AC5, D14).
	t.Run("closed_channel_flushes_and_returns_nil", func(t *testing.T) {
		h := newHarness(t, roomyLimits())
		in := make(chan *messagingv1.LogEntry, 2)
		in <- testEntry(0, []byte("a"))
		in <- testEntry(1, []byte("b"))
		close(in)
		if err := h.b.Run(context.Background(), in); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if h.sink.calls != 1 || len(h.sink.batches[0].GetEntries()) != 2 {
			t.Fatalf("made %d sink calls, want one batch of 2", h.sink.calls)
		}
		if h.b.Pending() {
			t.Error("a batch is still open after the stream ended")
		}
		if h.timers.armed != 1 || h.timers.stopped != 1 {
			t.Errorf("timer ledger armed %d / stopped %d, want 1 / 1", h.timers.armed, h.timers.stopped)
		}
	})

	// T11 — cancellation stops the timer and returns ctx.Err() without flushing into a dead
	// context (AC5, D14).
	t.Run("ctx_cancel_stops_timer_without_flushing", func(t *testing.T) {
		h := newHarness(t, roomyLimits())
		ctx, cancel := context.WithCancel(context.Background())
		in := make(chan *messagingv1.LogEntry)
		done := make(chan error, 1)
		go func() { done <- h.b.Run(ctx, in) }()

		in <- testEntry(0, []byte("a"))
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if h.sink.calls != 0 {
			t.Errorf("flushed %d batches into a cancelled context", h.sink.calls)
		}
		if h.timers.armed != 1 || h.timers.stopped != 1 {
			t.Errorf("timer ledger armed %d / stopped %d, want 1 / 1", h.timers.armed, h.timers.stopped)
		}
	})

	// T12 — a sink error ends the loop with the error wrapped, and the timer is still
	// stopped on the way out; an early return is exactly how that leaks (AC5).
	t.Run("sink_error_stops_the_loop", func(t *testing.T) {
		h := newHarness(t, BatchLimits{MaxDelay: time.Second, MaxEntries: 2, MaxBytes: 1 << 20})
		h.sink.err = errSinkBoom
		in := make(chan *messagingv1.LogEntry, 2)
		in <- testEntry(0, []byte("a"))
		in <- testEntry(1, []byte("b"))

		err := h.b.Run(context.Background(), in)
		if !errors.Is(err, errSinkBoom) {
			t.Fatalf("Run = %v, want the sink error wrapped", err)
		}
		if !strings.Contains(err.Error(), "batch-01") {
			t.Errorf("error %q does not name the batch it failed on", err)
		}
		if h.timers.armed != 1 || h.timers.stopped != 1 {
			t.Errorf("timer ledger armed %d / stopped %d, want 1 / 1 — the timer leaked",
				h.timers.armed, h.timers.stopped)
		}
	})
}

// TestBatchLimits — T13: NewBatcher refuses a limit that would make it spin at 0 ms or
// flush every entry as its own batch, and refuses a nil sink (AC2).
func TestBatchLimits(t *testing.T) {
	t.Run("rejects_non_positive", func(t *testing.T) {
		rows := []struct {
			name   string
			limits BatchLimits
		}{
			{"zero_delay", BatchLimits{MaxDelay: 0, MaxEntries: 1, MaxBytes: 1024}},
			{"negative_delay", BatchLimits{MaxDelay: -time.Second, MaxEntries: 1, MaxBytes: 1024}},
			{"zero_entries", BatchLimits{MaxDelay: time.Second, MaxEntries: 0, MaxBytes: 1024}},
			{"negative_entries", BatchLimits{MaxDelay: time.Second, MaxEntries: -1, MaxBytes: 1024}},
			{"zero_bytes", BatchLimits{MaxDelay: time.Second, MaxEntries: 1, MaxBytes: 0}},
			{"negative_bytes", BatchLimits{MaxDelay: time.Second, MaxEntries: 1, MaxBytes: -1}},
		}
		noop := func(context.Context, *messagingv1.LogBatch) error { return nil }
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				if err := r.limits.Validate(); !errors.Is(err, ErrInvalidLimits) {
					t.Errorf("Validate() = %v, want ErrInvalidLimits", err)
				}
				if _, err := NewBatcher(BatcherConfig{Key: batchKey, Limits: r.limits, Sink: noop}); !errors.Is(err, ErrInvalidLimits) {
					t.Errorf("NewBatcher(%+v) = %v, want ErrInvalidLimits", r.limits, err)
				}
			})
		}
		if _, err := NewBatcher(BatcherConfig{Key: batchKey, Limits: roomyLimits()}); err == nil {
			t.Error("NewBatcher accepted a nil sink")
		}
	})
}

// TestBatcherNeverLogsEntryPayload — T14: this file is the first in package stream to hold
// a LogBatch, which costs A04's structural guarantee that no entry payload could reach a
// log. What replaces it is this: a sentinel in entry.Data reaches neither a log record nor
// a returned error string. The no-log-content-in-logs gate covers logging calls; error
// strings are what it cannot see (AC4, D6). It also pins the two imports batching.go must
// never grow (invariants 1 and 6).
func TestBatcherNeverLogsEntryPayload(t *testing.T) {
	const secret = "SENTINEL-PAYLOAD-cf29-never-log-me"
	ctx := context.Background()
	payload := []byte(secret)
	var logs bytes.Buffer

	h := newHarness(t, BatchLimits{MaxDelay: time.Second, MaxEntries: 3, MaxBytes: 1 << 20},
		func(c *BatcherConfig) {
			c.Logger = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		})

	var failures []string
	record := func(err error) {
		if err != nil {
			failures = append(failures, err.Error())
		}
	}
	foreign := testEntry(9, payload)
	foreign.ContainerId = strings.Repeat("d", 64)

	record(h.b.Add(ctx, testEntry(0, payload)))
	record(h.b.Add(ctx, testEntry(1, payload)))
	record(h.b.Add(ctx, testEntry(1, payload))) // out of order
	record(h.b.Add(ctx, foreign))               // foreign container_id
	record(h.b.Add(ctx, testEntry(2, payload))) // flushes at MaxEntries

	broken := newHarness(t, BatchLimits{MaxDelay: time.Second, MaxEntries: 1, MaxBytes: 1 << 20})
	broken.sink.err = errSinkBoom
	record(broken.b.Add(ctx, testEntry(0, payload)))

	if len(failures) != 3 {
		t.Fatalf("collected %d error strings, want 3 (out-of-order, mismatch, sink)", len(failures))
	}
	if logs.Len() == 0 {
		t.Fatal("no log record was written, so the assertion below would be vacuous")
	}
	if strings.Contains(logs.String(), secret) {
		t.Errorf("entry payload reached a log record: %s", logs.String())
	}
	for _, f := range failures {
		if strings.Contains(f, secret) {
			t.Errorf("entry payload reached an error string: %s", f)
		}
	}

	src, err := os.ReadFile("batching.go")
	if err != nil {
		t.Fatalf("read batching.go: %v", err)
	}
	imports, _, _ := strings.Cut(string(src), "\n)")
	for _, banned := range []string{"nats", "moby", "internal/docker"} {
		if strings.Contains(imports, banned) {
			t.Errorf("batching.go imports %q: it must stay transport-free and Docker-free", banned)
		}
	}
}
