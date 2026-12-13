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

// This file is the agent's StreamStatus publisher: the first and only one (spec MVP-M3-A11
// D3). MVP-M3-A11 needs it for the bounded queue's drop warning and MVP-M3-A13 reuses it for
// its stream-ended status; neither builds a second.
//
// Invariant 6 holds here as it does for LogPublisher: a StreamStatus leaves only through
// jetstream.JetStream, into OBS_EVENTS, durable and acked. Client.Publish (Core NATS) is
// never called from here.
//
// The error contract deliberately *differs* from LogPublisher's. A log batch that cannot be
// published is counted and swallowed so the batcher survives the blip, which means nothing
// on the log path can tell the publish queue that NATS came back. The warning path is that
// signal, so its failure is returned and the queue retries the same status_id until it
// lands — idempotent inside OBS_EVENTS' duplicate_window (spec MVP-M3-A11 D8).

// ErrStatusMismatch is returned for a nil status, an empty status_id, or a status belonging
// to another stream. Nothing is published and nothing is counted: it is a programming error,
// not a transport failure.
var ErrStatusMismatch = errors.New("natsclient: status does not belong to this publisher")

// StatusPublisherConfig configures NewStatusPublisher. The identity fields are plain strings
// for the same reason LogPublisherConfig's are: this package's contract names no stream type,
// and the stream.WarnFunc shape is proven at the one binding site in cmd/agent.
type StatusPublisherConfig struct {
	HostID, ContainerID, StreamGeneration string
	Metrics                               *metrics.Agent // required
	PublishTimeout                        time.Duration  // 0 → DefaultPublishTimeout
	Logger                                *slog.Logger   // nil → discard
}

// StatusPublisher publishes one container's StreamStatus messages to OBS_EVENTS. There is one
// per stream and its subject is built once, in the constructor, so no subject is computed on
// the hot path (invariant 4).
type StatusPublisher struct {
	js      jetstream.JetStream
	subject string
	cfg     StatusPublisherConfig
	log     *slog.Logger
}

// NewStatusPublisher validates the configuration and binds the JetStream context. Like
// NewLogPublisher it performs no I/O.
func NewStatusPublisher(c *Client, cfg StatusPublisherConfig) (*StatusPublisher, error) {
	if c == nil || cfg.Metrics == nil {
		return nil, errors.New("natsclient: status publisher needs a client and metrics")
	}
	subject, err := subjects.TelemetryStreamStatus(cfg.HostID, cfg.ContainerID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: stream status subject: %w", err)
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
	return &StatusPublisher{
		js: js, subject: subject, cfg: cfg,
		log: log.With(logging.ContainerID(cfg.ContainerID), logging.StreamGeneration(cfg.StreamGeneration)),
	}, nil
}

// Publish serializes s and publishes it to OBS_EVENTS with Nats-Msg-Id = status_id, waiting
// for the PubAck. It has the shape of stream.WarnFunc.
//
// The dedupe header is what makes the queue's retry safe: within OBS_EVENTS'
// duplicate_window a repeated status_id is answered with PubAck.Duplicate and stores no
// second message, so "retry until delivered" cannot fan one warning out into many.
//
// A caller error wraps ErrStatusMismatch. A cancelled parent context returns ctx.Err()
// uncounted — shutdown is not a publish failure. Any other failure is counted once, warned
// once, and *returned*, so the caller knows the warning has not landed yet (D8).
func (p *StatusPublisher) Publish(ctx context.Context, s *messagingv1.StreamStatus) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.match(s); err != nil {
		return err
	}
	statusID := s.GetStatusId()

	data, err := proto.Marshal(s)
	if err != nil {
		return p.failed(ctx, statusID, reasonMarshal, err)
	}

	pctx, cancel := context.WithTimeout(ctx, p.cfg.PublishTimeout)
	defer cancel()
	ack, err := p.js.PublishMsg(pctx,
		&nats.Msg{Subject: p.subject, Data: data},
		jetstream.WithMsgID(statusID))
	if err != nil {
		return p.failed(ctx, statusID, publishReason(err), err)
	}

	p.log.Debug("stream status published",
		slog.String("status_id", statusID),
		slog.String("stream", ack.Stream),
		slog.Uint64("seq", ack.Sequence),
		slog.Bool("duplicate", ack.Duplicate),
		slog.Int("status_bytes", len(data)))
	return nil
}

// match refuses a status this publisher does not own. A crossed stream is a bug, so it is
// returned rather than counted as a transport failure.
func (p *StatusPublisher) match(s *messagingv1.StreamStatus) error {
	switch {
	case s == nil:
		return fmt.Errorf("%w: nil status", ErrStatusMismatch)
	case s.GetStatusId() == "":
		return fmt.Errorf("%w: empty status_id", ErrStatusMismatch)
	case s.GetHostId() != p.cfg.HostID:
		return fmt.Errorf("%w: host_id %s", ErrStatusMismatch, s.GetHostId())
	case s.GetContainerId() != p.cfg.ContainerID:
		return fmt.Errorf("%w: container_id %s", ErrStatusMismatch, s.GetContainerId())
	}
	return nil
}

// failed counts a transport failure once, warns once with ids only, and returns it. A parent
// context that is already done is shutdown, not a failure: returned uncounted and unlogged.
func (p *StatusPublisher) failed(ctx context.Context, statusID, reason string, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	p.cfg.Metrics.JetStreamPublishErrorsTotal.Inc()
	p.log.Warn("stream status publish failed",
		slog.String("status_id", statusID),
		slog.String("reason", reason),
		slog.Any("error", err))
	return fmt.Errorf("natsclient: publish stream status %s: %w", statusID, err)
}
