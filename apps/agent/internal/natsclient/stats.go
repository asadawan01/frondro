package natsclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the agent's ContainerStats publisher, and it is modelled on heartbeat.go
// rather than on publishers.go or status.go. That choice *is* invariant 6: logs and events
// are durable, acked and dedupe-safe on JetStream; stats and heartbeats are ephemeral and
// droppable on Core NATS, and the split is never merged (MVP_DESIGN.md §2 :79).
//
// Mechanically that means one thing above all: **this file never references jetstream.** A
// sample leaves through Client.Publish (client.go:163) and nowhere else, on a subject
// packages/subjects builds, which matches no JetStream stream filter. A newer sample
// supersedes an older one, so a publish is never retried and a dropped one is never replayed
// (ARCHITECTURE.md :609, :1193; spec MVP-M3-A12 D3, §6.4).

// ErrStatsMismatch is returned for a nil sample or one belonging to another container.
// Nothing is published: it is a programming error, not a transport failure.
var ErrStatsMismatch = errors.New("natsclient: stats sample does not belong to this publisher")

// StatsPublisherConfig configures NewStatsPublisher. There is no Metrics field and no
// generation: MVP_SCOPE.md §3.7 is a closed metric list (spec D4), and an ephemeral root
// carries no generation (telemetry.proto:15-16; D9).
type StatsPublisherConfig struct {
	HostID, ContainerID string
	Logger              *slog.Logger // nil → discard
}

// StatsPublisher publishes one container's ContainerStats samples over Core NATS. There is
// one per stats stream and its subject is built once, in the constructor, so no subject is
// computed on the hot path (invariant 4; the heartbeat.go:52 precedent).
type StatsPublisher struct {
	c       *Client
	subject string
	cfg     StatsPublisherConfig
	log     *slog.Logger
}

// NewStatsPublisher validates the configuration and builds the subject. It performs no I/O.
func NewStatsPublisher(c *Client, cfg StatsPublisherConfig) (*StatsPublisher, error) {
	if c == nil {
		return nil, errors.New("natsclient: stats publisher needs a client")
	}
	subject, err := subjects.TelemetryStats(cfg.HostID, cfg.ContainerID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: container stats subject: %w", err)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &StatsPublisher{
		c: c, subject: subject, cfg: cfg,
		log: log.With(logging.ContainerID(cfg.ContainerID)),
	}, nil
}

// Publish serializes s and publishes it on the container's stats subject, fire and forget.
// It has the shape of stream.StatsSinkFunc.
//
// A tick while disconnected is skipped and never replayed, exactly as a heartbeat is: a
// stats sample is liveness, not history, and queueing one for later would publish a number
// that was true a minute ago (heartbeat.go:118-122; ARCHITECTURE.md :1193). That is a
// success, not an error — the caller logs errors, and "NATS is down" would otherwise log at
// the sample rate.
func (p *StatsPublisher) Publish(ctx context.Context, s *messagingv1.ContainerStats) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.match(s); err != nil {
		return err
	}
	if !p.c.Connected() {
		p.log.Debug("stats sample skipped", slog.String("reason", "not connected"))
		return nil
	}
	data, err := proto.Marshal(s)
	if err != nil {
		return fmt.Errorf("natsclient: marshal container stats: %w", err)
	}
	if err := p.c.Publish(p.subject, data); err != nil {
		return fmt.Errorf("natsclient: publish container stats: %w", err)
	}
	p.log.Debug("container stats published", slog.Int("sample_bytes", len(data)))
	return nil
}

// match refuses a sample this publisher does not own. A crossed stream would publish one
// container's numbers on another's subject, so it is returned rather than swallowed.
func (p *StatsPublisher) match(s *messagingv1.ContainerStats) error {
	switch {
	case s == nil:
		return fmt.Errorf("%w: nil sample", ErrStatsMismatch)
	case s.GetHostId() != p.cfg.HostID:
		return fmt.Errorf("%w: host_id %s", ErrStatsMismatch, s.GetHostId())
	case s.GetContainerId() != p.cfg.ContainerID:
		return fmt.Errorf("%w: container_id %s", ErrStatsMismatch, s.GetContainerId())
	}
	return nil
}
