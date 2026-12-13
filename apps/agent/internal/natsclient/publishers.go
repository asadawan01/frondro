package natsclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file carries two of the six invariants (MVP_DESIGN.md §2).
//
// Invariant 5 — every async boundary is bounded. Publish is synchronous on its caller's
// goroutine: it waits for the PubAck and returns. This package starts no goroutine and
// never calls PublishAsync, so the in-flight bound is exactly one unacknowledged publish
// per stream — strictly stronger than the library's 4000-message async default, which at
// LOG_BATCH_MAX_BYTES would retain ~256 MB while NATS is down (spec MVP-M2-A07 D3).
//
// Since MVP-M3-A11 this publisher is fronted by stream.PublishQueue, which is what actually
// decouples the Docker reader from a stalled broker: the queue is the byte bound and the
// drop policy, and this bound is the one *inside* it. The queue replaces A11's system-level
// policy, it never relaxes this one — Publish stays synchronous and single-flight (D11).
//
// Invariant 6 — the transport split is never merged. A LogBatch leaves only through
// jetstream.JetStream, durable and acked; Client.Publish (Core NATS, fire and forget) is
// never called from here.
//
// A transport failure is counted, logged once and swallowed: the batch is abandoned and the
// batcher keeps running (MVP_SCOPE.md §6.1 :465; D4, D5). Returning it would kill the
// container's stream on a blip, and there is no supervisor in M2. Abandoning it is still a
// loss, so since MVP-M3-A11 the entries go on log_entries_dropped_total, which
// telemetry.proto:105 defines as "entries dropped before JetStream accepted them" — a
// rejected publish is exactly that. It is disjoint from the queue's evictions
// (published-and-rejected versus never-published), so nothing is counted twice (A11 D7).

// DefaultPublishTimeout bounds one publish-and-ack round trip. It is a constant rather than
// configuration (spec MVP-M2-A07 D14) and is explicit because a deadline-less context
// silently inherits the client library's own 5 s API timeout.
const DefaultPublishTimeout = 5 * time.Second

// ErrBatchMismatch is returned for a nil batch, an empty batch_id, or a batch belonging to
// another stream — the signature of two streams crossed onto one publisher. Nothing is
// published and nothing is counted: it is a programming error, not a transport failure.
var ErrBatchMismatch = errors.New("natsclient: batch does not belong to this publisher")

// Publish failure reasons. They are log attributes only — no metric name and no label is
// added (packages/metrics/catalogue.go is closed; spec MVP-M2-A07 D4).
const (
	reasonMarshal          = "marshal"
	reasonMaxPayload       = "max_payload"
	reasonReconnectBuffer  = "reconnect_buffer"
	reasonNoStreamResponse = "no_stream_response"
	reasonStalled          = "stalled"
	reasonDeadline         = "deadline"
	reasonOther            = "other"
)

// LogPublisherConfig configures NewLogPublisher. The three identity fields are plain
// strings rather than a stream.Key, so the publisher's own contract names no stream type: the
// SinkFunc shape is proven at the one binding site in cmd/agent (spec MVP-M2-A07 D8). The
// package does now import internal/stream — requests.go holds a *stream.Registry for the six
// stream-control subjects (spec MVP-M3-A10 D13) — but the sink seam stays free of it.
type LogPublisherConfig struct {
	HostID, ContainerID, StreamGeneration string
	Metrics                               *metrics.Agent // required
	PublishTimeout                        time.Duration  // 0 → DefaultPublishTimeout
	Logger                                *slog.Logger   // nil → discard
}

// LogPublisher publishes one container's LogBatches to OBS_LOGS with ack tracking. There is
// one publisher per log stream and its subject is built once, in the constructor, so no
// subject is computed on the hot path (invariant 4; spec MVP-M2-A07 D15).
type LogPublisher struct {
	js      jetstream.JetStream
	subject string
	cfg     LogPublisherConfig
	log     *slog.Logger
}

// NewLogPublisher validates the configuration and binds the JetStream context. It performs
// no I/O: jetstream.New only reuses the connection's inbox prefix for its replies, which
// the agent's existing _INBOX grant already covers — publishing needs no $JS.API grant.
func NewLogPublisher(c *Client, cfg LogPublisherConfig) (*LogPublisher, error) {
	if c == nil || cfg.Metrics == nil {
		return nil, errors.New("natsclient: log publisher needs a client and metrics")
	}
	subject, err := subjects.TelemetryLogs(cfg.HostID, cfg.ContainerID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: log subject: %w", err)
	}
	js, err := jetstream.New(c.nc)
	if err != nil {
		return nil, fmt.Errorf("natsclient: jetstream context: %w", err)
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = DefaultPublishTimeout
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &LogPublisher{
		js: js, subject: subject, cfg: cfg,
		log: log.With(logging.ContainerID(cfg.ContainerID), logging.StreamGeneration(cfg.StreamGeneration)),
	}, nil
}

// Publish serializes b and publishes it to OBS_LOGS with Nats-Msg-Id = batch_id, waiting
// for the PubAck. It has the shape of stream.SinkFunc.
//
// The dedupe header is what makes a republish idempotent: within the stream's
// duplicate_window the server answers a repeated batch_id with PubAck.Duplicate and stores
// no second message (spec MVP-M2-A07 D6).
//
// Errors are three classes. A caller error wraps ErrBatchMismatch and stops the batcher. A
// cancelled parent context returns ctx.Err() uncounted — shutdown is not a publish failure.
// Anything else is a transport failure: counted once, warned once, and swallowed (D4, D9).
func (p *LogPublisher) Publish(ctx context.Context, b *messagingv1.LogBatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.match(b); err != nil {
		return err
	}
	// Counts and sizes are bound on their own lines and only the ints are ever logged: no
	// log content may reach an operational log (MVP_DESIGN.md §6.6, no-log-content-in-logs).
	batchID := b.GetBatchId()
	count := len(b.GetEntries())

	data, err := proto.Marshal(b)
	if err != nil {
		return p.failed(ctx, batchID, count, 0, reasonMarshal, err)
	}
	size := len(data)

	pctx, cancel := context.WithTimeout(ctx, p.cfg.PublishTimeout)
	defer cancel()
	ack, err := p.js.PublishMsg(pctx,
		&nats.Msg{Subject: p.subject, Data: data},
		jetstream.WithMsgID(batchID))
	if err != nil {
		return p.failed(ctx, batchID, count, size, publishReason(err), err)
	}

	p.log.Debug("log batch published",
		logging.BatchID(batchID),
		slog.String("stream", ack.Stream),
		slog.Uint64("seq", ack.Sequence),
		slog.Bool("duplicate", ack.Duplicate),
		slog.Int("entry_count", count),
		slog.Int("batch_bytes", size))
	return nil
}

// match applies the caller-error guards of D9. A crossed stream is a bug, so it is returned
// and stops the batcher rather than being counted as a transport failure.
func (p *LogPublisher) match(b *messagingv1.LogBatch) error {
	switch {
	case b == nil:
		return fmt.Errorf("%w: nil batch", ErrBatchMismatch)
	case b.GetBatchId() == "":
		return fmt.Errorf("%w: empty batch_id", ErrBatchMismatch)
	case b.GetHostId() != p.cfg.HostID:
		return fmt.Errorf("%w: host_id %s", ErrBatchMismatch, b.GetHostId())
	case b.GetContainerId() != p.cfg.ContainerID:
		return fmt.Errorf("%w: container_id %s", ErrBatchMismatch, b.GetContainerId())
	}
	return nil
}

// failed is the one transport-failure path: count it once, warn once with ids, counts and
// sizes, and return nil so the batcher survives the blip. A parent context that is already
// done is shutdown, not a failure — it is returned uncounted and unlogged (D4, D9).
//
// The batch is abandoned here, so its entries are dropped: they are added to
// log_entries_dropped_total, which closes MVP-M2-A07 R4 as counted, not warned. No
// StreamWarning is emitted and queue_overflow_total is untouched — this is a publish that
// failed, not a queue that overflowed (spec MVP-M3-A11 D7).
func (p *LogPublisher) failed(ctx context.Context, batchID string, count, size int, reason string, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	p.cfg.Metrics.JetStreamPublishErrorsTotal.Inc()
	p.cfg.Metrics.LogEntriesDroppedTotal.Add(uint64(count)) //nolint:gosec // G115: an entry count is never negative
	p.log.Warn("log batch publish failed",
		logging.BatchID(batchID),
		slog.Int("entry_count", count),
		slog.Int("batch_bytes", size),
		slog.String("reason", reason),
		slog.Any("error", err))
	return nil
}

// publishReason names a transport failure for the operator reading the log. An oversized
// batch is rejected client-side, headers included, and takes the same counted-and-dropped
// path as any other failure (spec MVP-M2-A07 D5).
func publishReason(err error) string {
	switch {
	case errors.Is(err, nats.ErrMaxPayload):
		return reasonMaxPayload
	case errors.Is(err, nats.ErrReconnectBufExceeded):
		return reasonReconnectBuffer
	case errors.Is(err, jetstream.ErrNoStreamResponse):
		return reasonNoStreamResponse
	case errors.Is(err, jetstream.ErrTooManyStalledMsgs):
		return reasonStalled
	case errors.Is(err, context.DeadlineExceeded):
		return reasonDeadline
	default:
		return reasonOther
	}
}
