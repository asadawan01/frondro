package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// This file is the one member of package stream that imports the wire types: it is where
// entries and sequences are bound into a LogBatch (ARCHITECTURE.md §9; spec MVP-M2-A06 D6).
// generation.go and sequencing.go stay proto-free. Three guarantees replace the structural
// protection that buys: the proto import is confined to this file; no type here that holds
// entries defines String, LogValue or Format, so no value can leak payload through a %v;
// and every log line and every error string below carries ids, counts and sizes only. The
// no-log-content-in-logs gate (scripts/check-log-hygiene) enforces the last at logging calls.
//
// The batcher adds no queue: the sink is called synchronously, so backpressure runs straight
// back into the reader's bounded channel and nothing is buffered beyond the open batch
// (MVP_DESIGN.md §2 invariant 5; spec D13). It publishes nothing — MVP-M2-A07 supplies the
// sink that puts a LogBatch on JetStream.

// Sentinel errors this file adds. ErrSequenceOutOfOrder (sequencing.go) is reused, not
// redefined: an out-of-order entry is a sequencing fault wherever it is noticed.
var (
	// ErrInvalidLimits is wrapped by every BatchLimits validation failure.
	ErrInvalidLimits = errors.New("stream: invalid batch limits")
	// ErrEntryMismatch is returned by Add for a nil entry or one carrying a foreign
	// container_id — the signature of two streams merged into one batcher.
	ErrEntryMismatch = errors.New("stream: entry does not belong to this batcher")
)

// batchHeaderBudget is a conservative upper bound on LogBatch fields 1-8 on the wire
// (telemetry.proto:35-42): schema_version <= 6, batch_id 34, host_id <= 66, container_id 66,
// stream_generation 34, two uint64 <= 11 each and one int64 <= 11 — 239 at most. Only a
// host_id longer than 64 bytes can exceed it, and the consequence is a batch a few bytes
// past its trigger, never a wrong batch (spec D3, R3).
const batchHeaderBudget = 256

// BatchLimits are the three flush conditions, whichever fires first (MVP_SCOPE.md §3.3,
// §5.1). They are configuration, not constants: the values come from config.Config's
// LOG_BATCH_MAX_DELAY / _MAX_ENTRIES / _MAX_BYTES.
type BatchLimits struct {
	MaxDelay   time.Duration // how long a partial batch waits before it is flushed
	MaxEntries int           // entries after which the batch is flushed
	MaxBytes   int           // serialized bytes after which the batch is flushed (spec D3)
}

// Validate reports the first non-positive limit, wrapping ErrInvalidLimits. A zero MaxDelay
// would spin, a zero MaxEntries or MaxBytes would flush every entry as its own batch.
func (l BatchLimits) Validate() error {
	for _, f := range []struct {
		name string
		ok   bool
	}{
		{"MaxDelay", l.MaxDelay > 0},
		{"MaxEntries", l.MaxEntries > 0},
		{"MaxBytes", l.MaxBytes > 0},
	} {
		if !f.ok {
			return fmt.Errorf("%w: %s must be positive", ErrInvalidLimits, f.name)
		}
	}
	return nil
}

// BatchIDFunc mints LogBatch.batch_id. NewBatchID satisfies it; tests and any future
// republisher substitute a deterministic minter through this seam, mirroring GenerationFunc.
type BatchIDFunc func() string

// NewBatchID returns a fresh batch_id: 32 lower-hex characters from crypto/rand. The
// contract is only global uniqueness and stability across a republish (telemetry.proto:37),
// which 128 random bits satisfy for MVP-M2-A07's dedupe header and MVP-M2-B06's LRU key.
func NewBatchID() string { return newID() }

var _ BatchIDFunc = NewBatchID

// SinkFunc receives one flushed batch. It is called synchronously on the caller's
// goroutine: a slow sink blocks the batcher, which blocks the reader feeding it. That is
// the bound — there is no queue between them (spec D13; MVP_DESIGN.md §2 invariant 5).
type SinkFunc func(context.Context, *messagingv1.LogBatch) error

// Timer is the slice of time.Timer the delay flush needs. The seam exists so a test can
// fire the delay without a clock, and so the batcher's timer lifecycle is observable.
type Timer interface {
	Chan() <-chan time.Time
	Stop() bool
}

// NewTimerFunc arms a Timer that fires once after d.
type NewTimerFunc func(d time.Duration) Timer

type realTimer struct{ t *time.Timer }

func (r realTimer) Chan() <-chan time.Time { return r.t.C }
func (r realTimer) Stop() bool             { return r.t.Stop() }

// newRealTimer is the production NewTimerFunc: a wrapper with no logic of its own.
func newRealTimer(d time.Duration) Timer { return realTimer{t: time.NewTimer(d)} }

var _ NewTimerFunc = newRealTimer

// BatcherConfig configures NewBatcher. Sink is required; the three seams and the logger
// have documented defaults.
type BatcherConfig struct {
	HostID     string           // LogBatch.host_id (telemetry.proto:38)
	Key        Key              // host / container / generation scope of this stream
	Limits     BatchLimits      // required; all three positive
	Sink       SinkFunc         // required; called once per flushed batch, synchronously
	NewBatchID BatchIDFunc      // nil → NewBatchID
	Now        func() time.Time // nil → time.Now; stamps ingest_timestamp_unix_nano
	NewTimer   NewTimerFunc     // nil → real one-shot timers
	Logger     *slog.Logger     // nil → discard
}

// Batcher accumulates one stream's entries and flushes them as a LogBatch on whichever of
// the three limits fires first. It is not safe for concurrent use: exactly one goroutine
// owns it, the same one that reads the stream it batches.
type Batcher struct {
	cfg     BatcherConfig
	log     *slog.Logger
	entries []*messagingv1.LogEntry
	span    Span
	bytes   int // accounted serialized bytes of the open batch, header budget included
}

// NewBatcher validates the limits, requires a sink and defaults the seams.
func NewBatcher(cfg BatcherConfig) (*Batcher, error) {
	if err := cfg.Limits.Validate(); err != nil {
		return nil, err
	}
	if cfg.Sink == nil {
		return nil, errors.New("stream: batcher needs a sink")
	}
	if cfg.NewBatchID == nil {
		cfg.NewBatchID = NewBatchID
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.NewTimer == nil {
		cfg.NewTimer = newRealTimer
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Batcher{
		cfg: cfg,
		log: log.With(logging.ContainerID(cfg.Key.ContainerID),
			logging.StreamGeneration(cfg.Key.StreamGeneration)),
		entries: make([]*messagingv1.LogEntry, 0, cfg.Limits.MaxEntries),
		bytes:   batchHeaderBudget,
	}, nil
}

// varintLen is how many bytes protobuf spends on the length prefix n.
func varintLen(n int) int {
	size := 1
	for n >= 0x80 {
		n >>= 7
		size++
	}
	return size
}

// entrySize is e's exact contribution to LogBatch.entries on the wire: the one-byte tag for
// field 9 (field numbers <= 15 take one byte), the length prefix, and the encoded message.
// proto.Size counts the message body alone, which is what the correction adds back. It is
// computed once per entry in Add and never recomputed — proto.Size over the whole batch on
// every entry would be quadratic (spec D3).
func entrySize(e *messagingv1.LogEntry) int {
	n := proto.Size(e)
	return 1 + varintLen(n) + n
}

// Len is how many entries the open batch holds.
func (b *Batcher) Len() int { return b.span.Len() }

// Bytes is the accounted serialized size of the open batch, header budget included. It is
// an upper bound on proto.Size of the LogBatch a flush would emit.
func (b *Batcher) Bytes() int { return b.bytes }

// Pending reports whether a flush would emit anything.
func (b *Batcher) Pending() bool { return b.span.Len() > 0 }

// Flush emits the open batch through the sink and resets the batcher for the next one. An
// empty batch is a no-op: no sink call and no batch_id minted, so a quiet timer cycle costs
// nothing. first_sequence and last_sequence come from the Span — the sequences actually
// issued, never arithmetic over a count, which would be wrong across a gap (D-32).
func (b *Batcher) Flush(ctx context.Context) error {
	if !b.Pending() {
		return nil
	}
	bounds, _ := b.span.Bounds()
	batch := &messagingv1.LogBatch{
		SchemaVersion:           1,
		BatchId:                 b.cfg.NewBatchID(),
		HostId:                  b.cfg.HostID,
		ContainerId:             b.cfg.Key.ContainerID,
		StreamGeneration:        b.cfg.Key.StreamGeneration,
		FirstSequence:           bounds.First,
		LastSequence:            bounds.Last,
		IngestTimestampUnixNano: b.cfg.Now().UnixNano(),
		Entries:                 b.entries,
	}
	count, size := b.span.Len(), b.bytes
	// The slice escapes with the batch; the next one gets its own backing array.
	b.entries = make([]*messagingv1.LogEntry, 0, b.cfg.Limits.MaxEntries)
	b.span.Reset()
	b.bytes = batchHeaderBudget

	if err := b.cfg.Sink(ctx, batch); err != nil {
		return fmt.Errorf("stream: publish batch %s: %w", batch.GetBatchId(), err)
	}
	b.log.Debug("log batch flushed",
		logging.BatchID(batch.GetBatchId()),
		slog.Int("entry_count", count),
		slog.Int("batch_bytes", size),
		slog.Uint64("first_sequence", bounds.First),
		slog.Uint64("last_sequence", bounds.Last))
	return nil
}

// Add appends e to the open batch. It flushes first when e would carry the batch past a
// limit, and again when e itself reaches one, so a single Add emits 0, 1 or 2 batches, in
// that order. An entry that alone reaches MaxBytes is accepted and flushed as a batch of
// one that legitimately exceeds the limit: the limit is a flush trigger, not a rejection
// rule, and nothing is ever dropped or truncated (spec D4; D-33).
//
// A nil entry, a foreign container_id or a sequence that does not advance is refused and
// leaves the open batch untouched, so its bounds never describe entries it does not hold
// (spec D15).
func (b *Batcher) Add(ctx context.Context, e *messagingv1.LogEntry) error {
	if e == nil {
		return fmt.Errorf("%w: nil entry", ErrEntryMismatch)
	}
	if e.GetContainerId() != b.cfg.Key.ContainerID {
		return fmt.Errorf("%w: container_id %s", ErrEntryMismatch, e.GetContainerId())
	}
	size := entrySize(e)
	limits := b.cfg.Limits
	if b.Pending() && (b.span.Len()+1 > limits.MaxEntries || b.bytes+size > limits.MaxBytes) {
		if err := b.Flush(ctx); err != nil {
			return err
		}
	}
	if err := b.span.Observe(e.GetSequence()); err != nil {
		return err
	}
	b.entries = append(b.entries, e)
	b.bytes += size
	if b.span.Len() >= limits.MaxEntries || b.bytes >= limits.MaxBytes {
		return b.Flush(ctx)
	}
	return nil
}

// Run drains in until it closes or ctx ends, and owns the delay timer while it does. It
// starts no goroutine: the caller's goroutine owns the batcher, the timer and the sink
// calls (MVP_DESIGN.md §6.1).
//
// There is one timer per open batch and none at all while the batch is empty: it is armed
// only on the empty→non-empty transition, stopped on every flush and on every return, and
// never re-armed while the same batch stays open. A stream that is open but quiet therefore
// holds no timer, which is what "an idle stream leaves no running timer" means here — not a
// ticker per stream (spec D7, D8).
//
// A closed in is the flush-and-stop signal: the partial batch is flushed and Run returns
// nil. A cancelled ctx stops the timer and returns ctx.Err() without flushing, since the
// sink's context is dead too (spec D14).
func (b *Batcher) Run(ctx context.Context, in <-chan *messagingv1.LogEntry) error {
	var t Timer
	// fire is nil whenever no timer is armed: a receive on a nil channel blocks forever,
	// which is exactly the "no timer running" state.
	var fire <-chan time.Time
	stop := func() {
		if t != nil {
			// Go >= 1.23 (go.mod: go 1.26.0) guarantees no stale send after Stop, so the
			// channel must never be drained here.
			t.Stop()
			t, fire = nil, nil
		}
	}
	defer stop()

	for {
		select {
		case <-ctx.Done():
			stop()
			return ctx.Err()
		case e, ok := <-in:
			if !ok {
				stop()
				return b.Flush(ctx)
			}
			if err := b.Add(ctx, e); err != nil {
				return err
			}
			switch {
			case !b.Pending():
				stop() // Add's flush closed the batch: no timer while it is empty
			case b.Len() == 1:
				// This entry opened a batch — either the first one or the one that
				// follows a flush Add just performed. Exactly one arm per open batch.
				stop()
				t = b.cfg.NewTimer(b.cfg.Limits.MaxDelay)
				fire = t.Chan()
			}
		case <-fire:
			stop()
			if err := b.Flush(ctx); err != nil {
				return err
			}
		}
	}
}
