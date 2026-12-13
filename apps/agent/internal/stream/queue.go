package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// This file is the bounded publish queue MVP_DESIGN.md §5 :151 reserves and invariant 5
// :78 demands: the one async boundary between the batcher and JetStream. It is a
// SinkFunc→SinkFunc decorator — Enqueue has the shape of a sink, Sink is the sink it
// fronts — so it names no natsclient type and the binding happens where every other one
// does, in cmd/agent (spec MVP-M3-A11 D2).
//
// The policy is MVP_SCOPE.md §5 Q16 :394 exactly: bounded by *bytes*, drop-oldest, with a
// drop counter and a stream_warning. Enqueue never blocks, so the Docker reader keeps
// running during a NATS outage instead of stalling behind a publish that cannot land
// (ARCHITECTURE.md §2.5, §29.5). What is lost is the oldest data, counted honestly, never
// an unbounded offline queue.

// ErrQueueClosed is returned by Enqueue after Close. It is not a transport failure: the
// stream is shutting down.
var ErrQueueClosed = errors.New("stream: publish queue is closed")

// DefaultPublishQueueMaxBytes is the bound when PublishQueueConfig leaves MaxBytes zero. It
// is byte-identical to config.DefaultPublishQueueMaxBytes and to .env.example's 4MB, so a
// stack that sets AGENT_PUBLISH_QUEUE_MAX_BYTES nowhere behaves exactly as documented.
const DefaultPublishQueueMaxBytes = 4 << 20

// DefaultWarnRetryInterval is how long the pump waits before re-attempting an undelivered
// stream_warning while the queue is otherwise idle. Without it "delivered once NATS
// returns" would depend on the container staying chatty: a stream that went quiet during
// the outage would hold its warning until the next batch arrived (spec D8, R2).
const DefaultWarnRetryInterval = time.Second

// WarnFunc publishes one StreamStatus. Unlike SinkFunc it *returns* its transport error, so
// the queue can retry until the warning is actually delivered — a log publisher swallows
// its failures, so nothing else on this path can tell the queue that NATS came back
// (spec MVP-M3-A11 D8; natsclient publishers.go D4).
type WarnFunc func(context.Context, *messagingv1.StreamStatus) error

// WarnFactory builds the warner for one open source, alongside SinkFactory.
// natsclient.NewStatusPublisher + Publish satisfies it at the one binding site in cmd/agent.
type WarnFactory func(key LogicalKey, generation string) (WarnFunc, error)

// PublishQueueConfig configures NewPublishQueue. Key, Sink and Metrics are required; the
// rest have documented defaults.
type PublishQueueConfig struct {
	Key      Key            // host / container / generation; stamps every warning
	MaxBytes int            // 0 → DefaultPublishQueueMaxBytes; negative → rejected
	Sink     SinkFunc       // required; the downstream publisher this queue fronts
	Warn     WarnFunc       // nil → bound and count only, publish nothing (spec D9)
	Metrics  *metrics.Agent // required
	NewID    func() string  // nil → newID (generation.go); the deterministic-test seam

	// WarnRetry is the idle re-attempt interval for an undelivered warning.
	// 0 → DefaultWarnRetryInterval; a test shortens it rather than sleeping.
	WarnRetry time.Duration
	Logger    *slog.Logger // nil → discard
}

// drops is the accounting one stream_warning reports: how many entries were evicted and the
// sequence span they covered. It accumulates across evictions and is cleared only when the
// warning carrying it has actually been delivered (spec D8).
type drops struct {
	entries     uint64
	first, last uint64
	have        bool
}

// queued is one flushed batch waiting for the sink, with the serialized size that was
// charged against the bound. The size is measured once, on the way in: re-measuring on
// eviction would be quadratic and could disagree with what was charged.
type queued struct {
	batch *messagingv1.LogBatch
	size  int
}

// PublishQueue is the byte-bounded, drop-oldest publish queue for one stream generation. Its
// pump is a single goroutine its owner runs (Run) and joins; the queue starts none itself,
// which is why it belongs to the Registry and not to a sink closure — a sink has no
// shutdown hook, so its goroutine would leak per stream (spec D2).
type PublishQueue struct {
	cfg PublishQueueConfig
	log *slog.Logger

	// signal wakes the pump; closing is Close's one-shot broadcast. Neither is ever closed
	// twice: closing is guarded by closed, signal is never closed at all.
	signal  chan struct{}
	closing chan struct{}

	mu        sync.Mutex
	items     []queued
	bytes     int
	closed    bool
	sticky    error // a non-context sink error, surfaced from the next Enqueue
	pending   drops
	warnID    string // minted once per accumulation, kept across every retry (D8)
	warnAt    int64
	dropped   uint64 // totals for Dropped(); the metric counters are process-wide
	overflows uint64
}

// NewPublishQueue validates cfg and returns a queue whose pump is not yet running. Nothing
// is published until Run is called, and Enqueue is safe to call before it is.
func NewPublishQueue(cfg PublishQueueConfig) (*PublishQueue, error) {
	for _, f := range []struct{ name, value string }{
		{"HostID", cfg.Key.HostID},
		{"ContainerID", cfg.Key.ContainerID},
		{"StreamGeneration", cfg.Key.StreamGeneration},
	} {
		if strings.TrimSpace(f.value) == "" {
			return nil, fmt.Errorf("%w: %s is empty", ErrInvalidKey, f.name)
		}
	}
	if cfg.Sink == nil {
		return nil, errors.New("stream: publish queue needs a sink")
	}
	if cfg.Metrics == nil {
		return nil, errors.New("stream: publish queue needs metrics")
	}
	if cfg.MaxBytes < 0 {
		return nil, errors.New("stream: publish queue max bytes must not be negative")
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = DefaultPublishQueueMaxBytes
	}
	if cfg.NewID == nil {
		cfg.NewID = newID
	}
	if cfg.WarnRetry <= 0 {
		cfg.WarnRetry = DefaultWarnRetryInterval
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &PublishQueue{
		cfg:     cfg,
		log:     log.With(logging.ContainerID(cfg.Key.ContainerID), logging.StreamGeneration(cfg.Key.StreamGeneration)),
		signal:  make(chan struct{}, 1),
		closing: make(chan struct{}),
	}, nil
}

// Enqueue accepts one flushed batch and returns immediately — it has the shape of SinkFunc
// and never blocks, which is the whole point: the batcher, and behind it the Docker reader,
// keep running whatever the publisher is doing.
//
// When the batch takes the queue past MaxBytes the *oldest* batches are evicted until it
// fits, each folded into the drop accounting and counted. The newest batch is always kept
// even if it alone exceeds MaxBytes — the batcher legitimately emits an oversized
// single-entry batch (batching.go) — so the bound is a high-water policy, not a rejection
// rule, and the steady-state ceiling is MaxBytes plus at most one oversized batch.
//
// It returns the sticky downstream error if the pump ever got a non-context error from the
// sink (so a crossed-stream bug still stops the batcher, one batch later than before),
// ErrQueueClosed after Close, ctx.Err() for an already-dead context, and otherwise nil. A
// transport failure never surfaces here: the log publisher swallows those by contract.
func (q *PublishQueue) Enqueue(ctx context.Context, b *messagingv1.LogBatch) error {
	size := proto.Size(b)

	q.mu.Lock()
	switch {
	case q.sticky != nil:
		err := q.sticky
		q.mu.Unlock()
		return err
	case q.closed:
		q.mu.Unlock()
		return ErrQueueClosed
	}
	if err := ctx.Err(); err != nil {
		q.mu.Unlock()
		return err
	}
	q.items = append(q.items, queued{batch: b, size: size})
	q.bytes += size

	evicted := 0
	for q.bytes > q.cfg.MaxBytes && len(q.items) > 1 {
		oldest := q.items[0]
		q.items[0] = queued{}
		q.items = q.items[1:]
		q.bytes -= oldest.size
		q.accountLocked(oldest.batch)
		evicted++
	}
	if evicted > 0 {
		// Once per overflow *event*, not per evicted batch: catalogue.go defines the metric as
		// "times a bounded agent queue overflowed and applied its drop policy" (spec R3).
		q.overflows++
		q.cfg.Metrics.QueueOverflowTotal.Inc()
	}
	held, bytes := len(q.items), q.bytes
	q.mu.Unlock()

	if evicted > 0 {
		q.log.Warn("publish queue overflowed",
			slog.Int("evicted_batches", evicted),
			slog.Int("queued_batches", held),
			slog.Int("queued_bytes", bytes),
			slog.Int("max_bytes", q.cfg.MaxBytes))
	}
	q.wake()
	return nil
}

// accountLocked folds one evicted batch into the pending warning and the drop counters. It
// is the only place log_entries_dropped_total moves for a queue eviction; the publisher's
// own swallowed failures are a disjoint population (spec D7).
func (q *PublishQueue) accountLocked(b *messagingv1.LogBatch) {
	n := uint64(len(b.GetEntries())) //nolint:gosec // G115: a batch length is never negative
	q.pending.entries += n
	if !q.pending.have || b.GetFirstSequence() < q.pending.first {
		q.pending.first = b.GetFirstSequence()
	}
	if !q.pending.have || b.GetLastSequence() > q.pending.last {
		q.pending.last = b.GetLastSequence()
	}
	q.pending.have = true
	q.dropped += n
	q.cfg.Metrics.LogEntriesDroppedTotal.Add(n)
}

// wake nudges the pump without ever blocking: one pending wakeup is as good as ten.
func (q *PublishQueue) wake() {
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

// Run is the pump: the one goroutine that moves batches from the queue to the sink and
// publishes the drop warnings. Exactly one owner calls it, and it returns when ctx ends,
// when Close is called, or when the sink reports a caller error.
//
// A cancelled ctx returns at once and abandons whatever is queued — shutdown is not a
// delivery obligation (ARCHITECTURE.md §29.5). Close drains what is there first.
func (q *PublishQueue) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("stream: publish queue pump needs a context")
	}
	for {
		// Checked before the drain, not only in the wait: a pump started or resumed under a
		// dead context abandons what is queued rather than publishing into a cancelled call.
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := q.drainOnce(ctx); err != nil {
			return err
		}
		stop, err := q.wait(ctx)
		if stop {
			return err
		}
	}
}

// wait blocks until there is something to do again. It reports stop=true when the pump is
// finished, with the error Run should return. The retry timer exists only while a warning is
// owed, so an idle stream holds no timer (the batcher's rule, batching.go).
func (q *PublishQueue) wait(ctx context.Context) (stop bool, err error) {
	var retry <-chan time.Time
	if q.warnOutstanding() {
		t := time.NewTimer(q.cfg.WarnRetry)
		defer t.Stop()
		retry = t.C
	}
	select {
	case <-ctx.Done():
		return true, ctx.Err()
	case <-q.closing:
		// The final, best-effort drain: whatever is queued is published under the still live
		// source context, bounded by the publisher's own timeout per batch (spec R1).
		return true, q.drainOnce(ctx)
	case <-q.signal:
		return false, nil
	case <-retry:
		return false, nil
	}
}

// drainOnce empties the queue into the sink and then attempts the pending warning. A sink
// error that is a context error is returned but is not made sticky — a dead context is
// shutdown, not a crossed stream (spec D8, T5).
func (q *PublishQueue) drainOnce(ctx context.Context) error {
	for {
		b, ok := q.dequeue()
		if !ok {
			break
		}
		if err := q.cfg.Sink(ctx, b); err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			q.mu.Lock()
			q.sticky = err
			q.mu.Unlock()
			return err
		}
	}
	q.publishWarning(ctx)
	return nil
}

func (q *PublishQueue) dequeue() (*messagingv1.LogBatch, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return nil, false
	}
	head := q.items[0]
	q.items[0] = queued{}
	q.items = q.items[1:]
	q.bytes -= head.size
	return head.batch, true
}

// warnOutstanding reports whether a warning is owed and can be sent.
func (q *PublishQueue) warnOutstanding() bool {
	if q.cfg.Warn == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pending.have
}

// publishWarning sends the accumulated drop report, keeping the accounting and the status_id
// until an attempt actually succeeds. The same status_id across retries is what makes a
// re-delivery idempotent: OBS_EVENTS' duplicate_window answers a repeat with
// PubAck.Duplicate and stores nothing (deploy/nats/streams/OBS_EVENTS.json; spec D8).
//
// With no warner configured the queue still bounds, evicts and counts — a broken warning
// path must never unbound the queue (spec D9).
func (q *PublishQueue) publishWarning(ctx context.Context) {
	if q.cfg.Warn == nil {
		return
	}
	q.mu.Lock()
	if !q.pending.have {
		q.mu.Unlock()
		return
	}
	if q.warnID == "" {
		q.warnID, q.warnAt = q.cfg.NewID(), time.Now().UTC().UnixNano()
	}
	status := q.statusLocked()
	q.mu.Unlock()

	if err := q.cfg.Warn(ctx, status); err != nil {
		q.log.Warn("stream warning not delivered; will retry",
			slog.String("status_id", status.GetStatusId()),
			slog.Uint64("dropped_entries", status.GetWarning().GetDroppedEntries()),
			slog.Any("error", err))
		return
	}
	q.mu.Lock()
	q.pending, q.warnID, q.warnAt = drops{}, "", 0
	q.mu.Unlock()
	q.log.Info("stream warning delivered",
		slog.String("status_id", status.GetStatusId()),
		slog.Uint64("dropped_entries", status.GetWarning().GetDroppedEntries()))
}

// statusLocked builds the warning from the accounting standing now. On the wire the field is
// dropped_entries (telemetry.proto:143); `count` is the browser envelope's JSON name, which
// the backend maps from this one (spec D1).
func (q *PublishQueue) statusLocked() *messagingv1.StreamStatus {
	return &messagingv1.StreamStatus{
		SchemaVersion:     1,
		StatusId:          q.warnID,
		HostId:            q.cfg.Key.HostID,
		ContainerId:       q.cfg.Key.ContainerID,
		StreamType:        string(StreamTypeLogs),
		StreamGeneration:  q.cfg.Key.StreamGeneration,
		TimestampUnixNano: q.warnAt,
		Kind: &messagingv1.StreamStatus_Warning{Warning: &messagingv1.StreamWarning{
			Reason:               messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED,
			DroppedEntries:       q.pending.entries,
			FirstDroppedSequence: q.pending.first,
			LastDroppedSequence:  q.pending.last,
		}},
	}
}

// Close stops accepting batches and tells the pump to drain and return. It is idempotent and
// does not itself wait: the owner joins the pump, which is what makes the goroutine's
// lifetime the Registry's (spec D2, §6.2).
func (q *PublishQueue) Close() error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil
	}
	q.closed = true
	q.mu.Unlock()
	close(q.closing)
	return nil
}

// Bytes is the serialized size of everything queued, the value the bound is applied to.
func (q *PublishQueue) Bytes() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

// Len is how many flushed batches are waiting for the sink.
func (q *PublishQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// Dropped reports this queue's own totals: entries evicted, and overflow events that evicted
// them. The process-wide counters carry the same numbers summed over every stream.
func (q *PublishQueue) Dropped() (entries, overflows uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped, q.overflows
}
