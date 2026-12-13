package stream

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
)

// The queue is tested through its public surface: Enqueue, Run, Close and the three
// observability accessors. Nothing here reads the item slice directly — what survived an
// eviction is observed by letting the pump drain it, which is the same thing a real sink
// sees. `go test -race` cannot run in this environment (CGO_ENABLED=0), so the concurrent
// cases are structured around deterministic handoffs rather than a detector.

var errWarnUndelivered = errors.New("natsclient: stream status publish failed")

// qBatch builds a flushed batch of n entries, each carrying size bytes, spanning the
// sequences [first, first+n-1]. Its proto.Size is what the bound is applied to.
func qBatch(id string, first uint64, n, size int) *messagingv1.LogBatch {
	b := &messagingv1.LogBatch{
		SchemaVersion: 1, BatchId: id, HostId: testHostID, ContainerId: testContainerID,
		StreamGeneration: testGeneration, FirstSequence: first,
		LastSequence:            first + uint64(n) - 1, //nolint:gosec // G115: test fixture
		IngestTimestampUnixNano: testNow.UnixNano(),
	}
	for i := 0; i < n; i++ {
		b.Entries = append(b.Entries, testEntry(first+uint64(i), []byte(strings.Repeat("x", size)))) //nolint:gosec // G115: test fixture
	}
	return b
}

// warner records every WarnFunc call and fails the first failFirst of them, which is how the
// retry contract (D8) is driven without a broker.
type warner struct {
	mu        sync.Mutex
	calls     []*messagingv1.StreamStatus
	failFirst int
	onCall    func(n int) // run inside the call, before the verdict; nil → nothing
}

func (w *warner) warn(_ context.Context, s *messagingv1.StreamStatus) error {
	w.mu.Lock()
	w.calls = append(w.calls, s)
	n := len(w.calls)
	fail := n <= w.failFirst
	hook := w.onCall
	w.mu.Unlock()
	if hook != nil {
		hook(n)
	}
	if fail {
		return errWarnUndelivered
	}
	return nil
}

func (w *warner) seen() []*messagingv1.StreamStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]*messagingv1.StreamStatus(nil), w.calls...)
}

// newQueue builds a queue over a collector sink with a deterministic id minter.
func newQueue(t *testing.T, tune func(*PublishQueueConfig)) (*PublishQueue, *collector, *metrics.Agent) {
	t.Helper()
	c, m, ids := &collector{}, metrics.NewAgent(), 0
	cfg := PublishQueueConfig{
		Key:     batchKey,
		Sink:    c.collect,
		Metrics: m,
		NewID:   func() string { ids++; return fmt.Sprintf("status-%03d", ids) },
	}
	if tune != nil {
		tune(&cfg)
	}
	q, err := NewPublishQueue(cfg)
	if err != nil {
		t.Fatalf("NewPublishQueue: %v", err)
	}
	return q, c, m
}

// drainThroughPump closes the queue and runs the pump to completion on the caller's
// goroutine, which publishes everything still queued and attempts the pending warning once.
func drainThroughPump(t *testing.T, q *PublishQueue) {
	t.Helper()
	_ = q.Close()
	if err := q.Run(context.Background()); err != nil {
		t.Fatalf("pump: %v", err)
	}
}

func ids(batches []*messagingv1.LogBatch) []string {
	out := make([]string, 0, len(batches))
	for _, b := range batches {
		out = append(out, b.GetBatchId())
	}
	return out
}

// T1 — invariant 5's other half: the bound must not be paid for with a blocked producer.
// With a sink that never returns on its own, every Enqueue still returns promptly, the queue
// never grows past its bound, and the queue itself starts no goroutine — its pump is its
// owner's, which is what makes the Docker reader keep running through an outage (AC2, AC5).
func TestPublishQueueEnqueueNeverBlocks(t *testing.T) {
	const enqueues = 500
	const maxBytes = 16 << 10

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	blocked := func(ctx context.Context, _ *messagingv1.LogBatch) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	q, _, m := newQueue(t, func(c *PublishQueueConfig) { c.Sink = blocked; c.MaxBytes = maxBytes })

	// Before the pump exists at all: construction alone must have started nothing.
	settled := settle()
	ctx, cancel := context.WithCancel(context.Background())
	pump := make(chan error, 1)
	go func() { pump <- q.Run(ctx) }()

	var worst time.Duration
	for i := 0; i < enqueues; i++ {
		b := qBatch(fmt.Sprintf("b%03d", i), uint64(i)*4, 4, 64) //nolint:gosec // G115: test fixture
		start := time.Now()
		if err := q.Enqueue(ctx, b); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
		if d := time.Since(start); d > worst {
			worst = d
		}
		if got := q.Bytes(); got > maxBytes+proto.Size(b) {
			t.Fatalf("queue holds %d bytes after enqueue %d, want at most MaxBytes %d plus one batch", got, i, maxBytes)
		}
	}

	if worst > 250*time.Millisecond {
		t.Errorf("slowest Enqueue took %v against a blocked sink, want a prompt return", worst)
	}
	if after := settle(); after > settled+1 {
		t.Errorf("goroutines went %d→%d over %d enqueues; the queue owns none of its own", settled, after, enqueues)
	}
	dropped, overflows := q.Dropped()
	if dropped == 0 || overflows == 0 {
		t.Errorf("Dropped() = %d entries over %d overflows; a bound that never dropped did not hold", dropped, overflows)
	}
	if m.LogEntriesDroppedTotal.Value() != dropped || m.QueueOverflowTotal.Value() != overflows {
		t.Errorf("metrics %d/%d disagree with the queue's own %d/%d",
			m.LogEntriesDroppedTotal.Value(), m.QueueOverflowTotal.Value(), dropped, overflows)
	}
	t.Logf("%d enqueues against a blocked sink: slowest %v, %d entries dropped over %d overflows, %d bytes held (bound %d)",
		enqueues, worst, dropped, overflows, q.Bytes(), maxBytes)

	cancel()
	if err := <-pump; !errors.Is(err, context.Canceled) {
		t.Errorf("pump returned %v on a cancelled context, want context.Canceled", err)
	}
}

// settle waits for the goroutine count to stop moving and returns it.
func settle() int {
	last := -1
	for stable := 0; stable < 3; time.Sleep(20 * time.Millisecond) {
		if n := runtime.NumGoroutine(); n == last {
			stable++
		} else {
			stable, last = 0, n
		}
	}
	return last
}

// T2 — MVP_SCOPE.md §5 Q16 :394 in full: bounded by *bytes*, drop-*oldest*, counted. The rows
// cover the ordinary eviction, the oversized batch the bound must still retain, and the
// counter semantics the catalogue fixes — entries summed over evicted batches, overflows
// counted once per Enqueue that evicted, however many batches it took (AC2, spec R3).
func TestPublishQueueDropsOldestOnOverflow(t *testing.T) {
	// Equal-width ids and sequences well clear of a varint boundary, so all four two-entry
	// batches serialize to exactly `small` and a bound stated as a multiple of it is exact.
	uniform := func(n int, first uint64) *messagingv1.LogBatch {
		return qBatch(fmt.Sprintf("b%03d", n), first, 2, 32)
	}
	small := proto.Size(uniform(1, 100))
	big := proto.Size(qBatch("huge", 108, 40, 64))

	rows := []struct {
		name          string
		maxBytes      int
		enqueue       []*messagingv1.LogBatch
		wantSurvivors []string
		wantDropped   uint64
		wantOverflows uint64
	}{
		{
			name: "within_bound_drops_nothing", maxBytes: small * 4,
			enqueue:       []*messagingv1.LogBatch{uniform(1, 100), uniform(2, 102), uniform(3, 104)},
			wantSurvivors: []string{"b001", "b002", "b003"},
		},
		{
			// Two batches fit; the third and fourth each evict exactly one, oldest first.
			name: "evicts_oldest_first", maxBytes: small * 2,
			enqueue:       []*messagingv1.LogBatch{uniform(1, 100), uniform(2, 102), uniform(3, 104), uniform(4, 106)},
			wantSurvivors: []string{"b003", "b004"}, wantDropped: 4, wantOverflows: 2,
		},
		{
			// The batcher may legitimately emit a batch larger than the bound; it is retained,
			// so MaxBytes is a high-water policy and never a rejection rule.
			name: "oversized_newest_is_retained", maxBytes: small,
			enqueue:       []*messagingv1.LogBatch{uniform(1, 100), qBatch("huge", 108, 40, 64)},
			wantSurvivors: []string{"huge"}, wantDropped: 2, wantOverflows: 1,
		},
		{
			// One Enqueue evicting three batches is one overflow *event*, not three.
			name: "one_enqueue_evicting_many_counts_one_overflow", maxBytes: big,
			enqueue: []*messagingv1.LogBatch{
				uniform(1, 100), uniform(2, 102), uniform(3, 104), qBatch("huge", 108, 40, 64),
			},
			wantSurvivors: []string{"huge"}, wantDropped: 6, wantOverflows: 1,
		},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			q, sink, m := newQueue(t, func(c *PublishQueueConfig) { c.MaxBytes = r.maxBytes })
			for i, b := range r.enqueue {
				if err := q.Enqueue(context.Background(), b); err != nil {
					t.Fatalf("enqueue %d: %v", i, err)
				}
			}
			if r.wantDropped == 0 && q.Bytes() > r.maxBytes {
				t.Errorf("queue holds %d bytes, want at most MaxBytes %d", q.Bytes(), r.maxBytes)
			}
			drainThroughPump(t, q)

			if got := ids(sink.batches); !equalStrings(got, r.wantSurvivors) {
				t.Errorf("survivors %v, want %v: eviction is oldest-first", got, r.wantSurvivors)
			}
			dropped, overflows := q.Dropped()
			if dropped != r.wantDropped || overflows != r.wantOverflows {
				t.Errorf("Dropped() = %d entries over %d overflows, want %d over %d",
					dropped, overflows, r.wantDropped, r.wantOverflows)
			}
			if m.LogEntriesDroppedTotal.Value() != r.wantDropped || m.QueueOverflowTotal.Value() != r.wantOverflows {
				t.Errorf("log_entries_dropped_total/queue_overflow_total = %d/%d, want %d/%d",
					m.LogEntriesDroppedTotal.Value(), m.QueueOverflowTotal.Value(), r.wantDropped, r.wantOverflows)
			}
			if q.Bytes() != 0 || q.Len() != 0 {
				t.Errorf("queue holds %d bytes in %d batches after a full drain, want 0", q.Bytes(), q.Len())
			}
		})
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// T3 — the wire shape of the warning. On the NATS wire the field is dropped_entries, not the
// browser envelope's `count` (D1), the reason is MESSAGES_DROPPED, and the sequence bounds
// span every eviction folded into this report — which is what lets a viewer see exactly which
// part of the tail it lost (AC3).
func TestPublishQueueWarningShape(t *testing.T) {
	w := &warner{}
	small := proto.Size(qBatch("probe", 0, 2, 32))
	q, _, _ := newQueue(t, func(c *PublishQueueConfig) { c.MaxBytes = small; c.Warn = w.warn })

	// Three evictions: sequences 0-1, 2-3 and 4-5 are dropped, 6-7 survives.
	for i := 0; i < 4; i++ {
		if err := q.Enqueue(context.Background(), qBatch(fmt.Sprintf("b%d", i), uint64(i)*2, 2, 32)); err != nil { //nolint:gosec // G115: test fixture
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	drainThroughPump(t, q)

	seen := w.seen()
	if len(seen) != 1 {
		t.Fatalf("got %d warnings, want exactly 1 for one accumulation", len(seen))
	}
	s := seen[0]
	if s.GetSchemaVersion() != 1 || s.GetStatusId() != "status-001" || s.GetHostId() != testHostID ||
		s.GetContainerId() != testContainerID || s.GetStreamType() != "logs" ||
		s.GetStreamGeneration() != testGeneration || s.GetTimestampUnixNano() == 0 {
		t.Errorf("status identity %v does not carry the source's host/container/generation and a timestamp", s)
	}
	warning := s.GetWarning()
	if warning == nil {
		t.Fatalf("status carries %T, want a StreamWarning", s.GetKind())
	}
	if warning.GetReason() != messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED {
		t.Errorf("reason %v, want STREAM_WARNING_REASON_MESSAGES_DROPPED", warning.GetReason())
	}
	if warning.GetDroppedEntries() != 6 || warning.GetFirstDroppedSequence() != 0 || warning.GetLastDroppedSequence() != 5 {
		t.Errorf("dropped_entries/first/last = %d/%d/%d, want 6/0/5 across the three evictions",
			warning.GetDroppedEntries(), warning.GetFirstDroppedSequence(), warning.GetLastDroppedSequence())
	}
}

// T4 — D8's delivery contract and D9's independence from it. A warner that fails is retried
// with the *same* status_id, so OBS_EVENTS' duplicate_window can dedupe a re-delivery, and
// the accounting keeps accumulating until an attempt actually succeeds. With no drops there
// is no warning at all, and with no warner configured the queue still bounds and counts —
// a broken warning path must never unbound the queue (AC3, AC2).
func TestPublishQueueWarningRetriesUntilDelivered(t *testing.T) {
	small := proto.Size(qBatch("probe", 0, 2, 32))

	t.Run("retries_same_status_id_until_delivered", func(t *testing.T) {
		w := &warner{failFirst: 2}
		var q *PublishQueue
		// The first failed attempt drops two more batches, so the retry must carry a larger
		// count under the same id: the accumulator is cleared only on success.
		w.onCall = func(n int) {
			if n != 1 {
				return
			}
			for i := 4; i < 7; i++ {
				_ = q.Enqueue(context.Background(), qBatch(fmt.Sprintf("b%d", i), uint64(i)*2, 2, 32)) //nolint:gosec // G115: test fixture
			}
		}
		built, _, m := newQueue(t, func(c *PublishQueueConfig) {
			c.MaxBytes, c.Warn, c.WarnRetry = small, w.warn, 5*time.Millisecond
		})
		q = built

		for i := 0; i < 3; i++ {
			if err := q.Enqueue(context.Background(), qBatch(fmt.Sprintf("b%d", i), uint64(i)*2, 2, 32)); err != nil { //nolint:gosec // G115: test fixture
				t.Fatalf("enqueue %d: %v", i, err)
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		pump := make(chan error, 1)
		go func() { pump <- q.Run(ctx) }()

		deadline := time.Now().Add(5 * time.Second)
		for len(w.seen()) < 3 {
			if time.Now().After(deadline) {
				t.Fatalf("only %d warning attempts after 5s, want 3 (2 failures then a success)", len(w.seen()))
			}
			time.Sleep(5 * time.Millisecond)
		}
		// Past the success: no fourth attempt, however many retry intervals elapse.
		time.Sleep(100 * time.Millisecond)
		attempts := w.seen()
		if len(attempts) != 3 {
			t.Fatalf("got %d attempts, want exactly 3: the retry must stop once delivered", len(attempts))
		}
		for i, a := range attempts {
			if a.GetStatusId() != attempts[0].GetStatusId() {
				t.Errorf("attempt %d carries status_id %q, want %q on every retry", i, a.GetStatusId(), attempts[0].GetStatusId())
			}
		}
		first, last := attempts[0].GetWarning().GetDroppedEntries(), attempts[2].GetWarning().GetDroppedEntries()
		dropped, _ := q.Dropped()
		if first != 4 || last <= first || last != dropped {
			t.Errorf("dropped_entries went %d → %d over the retries, want it to grow to the queue's total %d", first, last, dropped)
		}
		if m.LogEntriesDroppedTotal.Value() != dropped {
			t.Errorf("log_entries_dropped_total = %d, want the queue's %d", m.LogEntriesDroppedTotal.Value(), dropped)
		}
		cancel()
		<-pump
	})

	t.Run("no_drops_publishes_no_warning", func(t *testing.T) {
		w := &warner{}
		q, _, _ := newQueue(t, func(c *PublishQueueConfig) { c.MaxBytes = small * 8; c.Warn = w.warn })
		for i := 0; i < 3; i++ {
			if err := q.Enqueue(context.Background(), qBatch(fmt.Sprintf("b%d", i), uint64(i)*2, 2, 32)); err != nil { //nolint:gosec // G115: test fixture
				t.Fatalf("enqueue %d: %v", i, err)
			}
		}
		drainThroughPump(t, q)
		if got := len(w.seen()); got != 0 {
			t.Errorf("got %d warnings with nothing dropped, want 0", got)
		}
	})

	t.Run("nil_warner_still_bounds_and_counts", func(t *testing.T) {
		q, _, m := newQueue(t, func(c *PublishQueueConfig) { c.MaxBytes = small })
		for i := 0; i < 4; i++ {
			if err := q.Enqueue(context.Background(), qBatch(fmt.Sprintf("b%d", i), uint64(i)*2, 2, 32)); err != nil { //nolint:gosec // G115: test fixture
				t.Fatalf("enqueue %d: %v", i, err)
			}
		}
		drainThroughPump(t, q)
		dropped, overflows := q.Dropped()
		if dropped != 6 || overflows != 3 || m.LogEntriesDroppedTotal.Value() != 6 {
			t.Errorf("with no warner: Dropped() = %d/%d and the metric %d, want 6 entries over 3 overflows",
				dropped, overflows, m.LogEntriesDroppedTotal.Value())
		}
	})
}

// T5 — the queue must not swallow what the sink means as a caller error. A crossed-stream
// bug still stops the batcher, one batch later than it used to; a context error is shutdown
// and must not poison the queue for good (AC2).
func TestPublishQueueSurfacesSinkCallerError(t *testing.T) {
	rows := []struct {
		name       string
		sinkErr    error
		wantRun    error
		wantSticky error
	}{
		{"caller_error_becomes_sticky", errSinkBoom, errSinkBoom, errSinkBoom},
		{"context_error_is_not_sticky", context.DeadlineExceeded, context.DeadlineExceeded, nil},
		{"success_is_not_sticky", nil, nil, nil},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			q, sink, _ := newQueue(t, nil)
			sink.err = r.sinkErr
			if err := q.Enqueue(context.Background(), qBatch("b1", 0, 2, 32)); err != nil {
				t.Fatalf("first enqueue: %v", err)
			}
			_ = q.Close()
			err := q.Run(context.Background())
			if !errors.Is(err, r.wantRun) {
				t.Fatalf("pump returned %v, want %v", err, r.wantRun)
			}
			// Reopened queues do not exist; a second Enqueue after Close reports the sticky
			// error in preference to ErrQueueClosed, because the caller must see the bug.
			next := q.Enqueue(context.Background(), qBatch("b2", 2, 2, 32))
			switch {
			case r.wantSticky != nil && !errors.Is(next, r.wantSticky):
				t.Errorf("next Enqueue = %v, want the sticky %v", next, r.wantSticky)
			case r.wantSticky == nil && !errors.Is(next, ErrQueueClosed):
				t.Errorf("next Enqueue = %v, want ErrQueueClosed and no sticky error", next)
			}
		})
	}
}

// T6 — the shutdown contract the Registry's teardown order depends on: Close drains what is
// queued and stops, it is idempotent, and nothing may be enqueued afterwards. A cancelled
// context is the other path — it abandons the queue immediately, because shutdown is not a
// delivery obligation (ARCHITECTURE.md §29.5) (AC5).
func TestPublishQueueCloseDrainsAndStops(t *testing.T) {
	t.Run("close_drains_then_returns", func(t *testing.T) {
		q, sink, _ := newQueue(t, nil)
		for i := 0; i < 3; i++ {
			if err := q.Enqueue(context.Background(), qBatch(fmt.Sprintf("b%d", i), uint64(i)*2, 2, 32)); err != nil { //nolint:gosec // G115: test fixture
				t.Fatalf("enqueue %d: %v", i, err)
			}
		}
		if err := q.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := q.Close(); err != nil {
			t.Fatalf("second Close: %v, want idempotent", err)
		}
		if err := q.Run(context.Background()); err != nil {
			t.Fatalf("pump: %v", err)
		}
		if got := ids(sink.batches); !equalStrings(got, []string{"b0", "b1", "b2"}) {
			t.Errorf("Close drained %v, want every queued batch in order", got)
		}
		if err := q.Enqueue(context.Background(), qBatch("b9", 9, 1, 8)); !errors.Is(err, ErrQueueClosed) {
			t.Errorf("Enqueue after Close = %v, want ErrQueueClosed", err)
		}
	})

	t.Run("cancelled_context_abandons_the_queue", func(t *testing.T) {
		q, sink, _ := newQueue(t, nil)
		for i := 0; i < 3; i++ {
			if err := q.Enqueue(context.Background(), qBatch(fmt.Sprintf("b%d", i), uint64(i)*2, 2, 32)); err != nil { //nolint:gosec // G115: test fixture
				t.Fatalf("enqueue %d: %v", i, err)
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := q.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("pump returned %v on a dead context, want context.Canceled", err)
		}
		if sink.calls != 0 {
			t.Errorf("the sink was called %d times during an abandoned shutdown, want 0", sink.calls)
		}
	})
}

// T7 — the constructor refuses a queue that could not hold its own contract, and zero takes
// the documented default rather than meaning "unbounded" (AC2, AC4).
func TestNewPublishQueueRejectsBadConfig(t *testing.T) {
	c, m := &collector{}, metrics.NewAgent()
	good := PublishQueueConfig{Key: batchKey, Sink: c.collect, Metrics: m}

	rows := []struct {
		name string
		tune func(*PublishQueueConfig)
		want error
	}{
		{"nil_sink", func(cfg *PublishQueueConfig) { cfg.Sink = nil }, nil},
		{"nil_metrics", func(cfg *PublishQueueConfig) { cfg.Metrics = nil }, nil},
		{"empty_generation", func(cfg *PublishQueueConfig) { cfg.Key.StreamGeneration = "" }, ErrInvalidKey},
		{"empty_container_id", func(cfg *PublishQueueConfig) { cfg.Key.ContainerID = " " }, ErrInvalidKey},
		{"negative_max_bytes", func(cfg *PublishQueueConfig) { cfg.MaxBytes = -1 }, nil},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			cfg := good
			r.tune(&cfg)
			q, err := NewPublishQueue(cfg)
			if err == nil || q != nil {
				t.Fatalf("NewPublishQueue = %v, %v; want nil and an error", q, err)
			}
			if r.want != nil && !errors.Is(err, r.want) {
				t.Errorf("error %q does not match %v", err, r.want)
			}
		})
	}

	t.Run("zero_max_bytes_takes_the_default", func(t *testing.T) {
		q, err := NewPublishQueue(good)
		if err != nil {
			t.Fatalf("NewPublishQueue: %v", err)
		}
		if q.cfg.MaxBytes != DefaultPublishQueueMaxBytes {
			t.Errorf("MaxBytes = %d, want DefaultPublishQueueMaxBytes %d", q.cfg.MaxBytes, DefaultPublishQueueMaxBytes)
		}
	})
}
