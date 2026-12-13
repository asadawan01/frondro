package natsclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

// This file is the agent's Docker lifecycle-event path: an EventPublisher of the house shape,
// and the EventForwarder that drains internal/docker's subscription into it for the process
// lifetime. It is the agent's only worker that exists without a lease behind it — the
// Heartbeat's Run(ctx) error shape, not the registry's (spec MVP-M3-A13 D10).
//
// Invariant 6 — the transport split is never merged. A DockerEvent and the StreamStatus that
// accompanies a die both leave only through jetstream.JetStream, into OBS_EVENTS, durable and
// acked with a PubAck awaited. Client.Publish (Core NATS) is never called from here.
//
// Invariant 5 — every async boundary is bounded. Run owns no goroutine of its own, it
// processes one event at a time, and every retry below is capped at RetryMax with each
// publish bounded by its own PublishTimeout.
//
// The error contract is LogPublisher's inverted, deliberately. A log batch is counted and
// swallowed because its loss is bounded and visible; a lifecycle event that is dropped makes
// the backend's inventory of the host permanently wrong (ARCHITECTURE.md §20), so a failed
// event publish is *returned* and the forwarder retries the same event_id until it lands or
// the context ends. Nats-Msg-Id is what makes that retry idempotent (spec MVP-M3-A13 D9).

// Publish retry bounds for the forwarder. Constants rather than configuration, for the same
// reason DefaultPublishTimeout is one (spec MVP-M3-A13 D8).
const (
	DefaultPublishRetryMin = 250 * time.Millisecond
	DefaultPublishRetryMax = 5 * time.Second

	// statusAttempts caps the stopped-status retry. Unlike the lifecycle event, the status is
	// derivable by the backend from the die itself, so abandoning it degrades the UI to "no
	// explicit stream end" rather than to a wrong inventory.
	statusAttempts = 3

	// eventActionDie is the one action that also produces a StreamStatus, and
	// eventStreamTypeLogs is the only stream type that gets one: a stats stream is ephemeral
	// Core NATS and carries no stream_generation for the status to be about (D11).
	eventActionDie      = "die"
	eventStreamTypeLogs = "logs"

	// containerStoppedDomain separates the status_id's hash input space from the event_id's.
	// Nats-Msg-Id dedupe is per *stream*, not per subject, and OBS_EVENTS carries both
	// obs.telemetry.events.> and obs.telemetry.stream_status.>, so reusing the event_id as
	// the status_id would make the status publish a silent no-op that stores nothing (D5).
	// Like docker.eventIDDomain it is deliberately not subject-shaped (invariant 4).
	containerStoppedDomain = "container-stopped.v1"
)

// ErrEventMismatch is returned for a nil event, an empty event_id, or an event belonging to
// another host. Nothing is published and nothing is counted: it is a programming error, not a
// transport failure.
var ErrEventMismatch = errors.New("natsclient: event does not belong to this publisher")

// EventPublisherConfig configures NewEventPublisher. host_id is the whole identity here: the
// events subject carries no container token (packages/subjects/jetstream.go:14-20), so one
// publisher serves every container on the host.
type EventPublisherConfig struct {
	HostID         string
	Metrics        *metrics.Agent // required
	PublishTimeout time.Duration  // 0 → DefaultPublishTimeout
	Logger         *slog.Logger   // nil → discard
}

// EventPublisher publishes DockerEvents to OBS_EVENTS. There is one per agent and its subject
// is built once, in the constructor, so no subject is computed on the hot path (invariant 4).
type EventPublisher struct {
	js      jetstream.JetStream
	subject string
	cfg     EventPublisherConfig
	log     *slog.Logger
}

// NewEventPublisher validates the configuration and binds the JetStream context. Like the
// other publishers in this package it performs no I/O.
func NewEventPublisher(c *Client, cfg EventPublisherConfig) (*EventPublisher, error) {
	if c == nil || cfg.Metrics == nil {
		return nil, errors.New("natsclient: event publisher needs a client and metrics")
	}
	subject, err := subjects.TelemetryEvents(cfg.HostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: events subject: %w", err)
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
	return &EventPublisher{js: js, subject: subject, cfg: cfg, log: log}, nil
}

// Publish serializes e and publishes it to OBS_EVENTS with Nats-Msg-Id = event_id, waiting for
// the PubAck. Because event_id is derived from the daemon event rather than minted per read
// (docker.newEventID), a re-read after a reconnect republishes the same id and JetStream
// stores it once inside duplicate_window.
//
// A caller error wraps ErrEventMismatch. A cancelled parent context returns ctx.Err()
// uncounted — shutdown is not a publish failure. Any other failure is counted once, warned
// once with ids only, and returned, so the forwarder knows the event has not landed (D9).
func (p *EventPublisher) Publish(ctx context.Context, e *messagingv1.DockerEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.match(e); err != nil {
		return err
	}
	eventID := e.GetEventId()

	data, err := proto.Marshal(e)
	if err != nil {
		return p.failed(ctx, eventID, reasonMarshal, err)
	}

	pctx, cancel := context.WithTimeout(ctx, p.cfg.PublishTimeout)
	defer cancel()
	ack, err := p.js.PublishMsg(pctx,
		&nats.Msg{Subject: p.subject, Data: data},
		jetstream.WithMsgID(eventID))
	if err != nil {
		return p.failed(ctx, eventID, publishReason(err), err)
	}

	p.log.Debug("docker event published",
		slog.String("event_id", eventID),
		slog.String("action", e.GetAction()),
		slog.String("stream", ack.Stream),
		slog.Uint64("seq", ack.Sequence),
		slog.Bool("duplicate", ack.Duplicate),
		slog.Int("event_bytes", len(data)))
	return nil
}

// match refuses an event this publisher does not own. An event with no id could never be
// deduped, which is the whole point of the derived id, so it is refused rather than published.
func (p *EventPublisher) match(e *messagingv1.DockerEvent) error {
	switch {
	case e == nil:
		return fmt.Errorf("%w: nil event", ErrEventMismatch)
	case e.GetEventId() == "":
		return fmt.Errorf("%w: empty event_id", ErrEventMismatch)
	case e.GetHostId() != p.cfg.HostID:
		return fmt.Errorf("%w: host_id %s", ErrEventMismatch, e.GetHostId())
	}
	return nil
}

// failed counts a transport failure once, warns once with ids only, and returns it. A parent
// context that is already done is shutdown, not a failure: returned uncounted and unlogged.
func (p *EventPublisher) failed(ctx context.Context, eventID, reason string, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	p.cfg.Metrics.JetStreamPublishErrorsTotal.Inc()
	p.log.Warn("docker event publish failed",
		slog.String("event_id", eventID),
		slog.String("reason", reason),
		slog.Any("error", err))
	return fmt.Errorf("natsclient: publish docker event %s: %w", eventID, err)
}

// EventForwarderConfig configures NewEventForwarder. Source is docker.EventStream.Events():
// the forwarder holds a channel and no docker.Engine, so there is no ContainerList for a
// polling loop to reach even if one were written (D10).
type EventForwarderConfig struct {
	HostID string
	Source <-chan *messagingv1.DockerEvent // required

	// LogGeneration reports the stream_generation of the live log stream for a container, or
	// of the one whose source ended on its own just before (MVP-M6-A15). forward calls it once
	// per die and never otherwise: the second answer is one-shot. It takes a plain string for
	// the same reason the publisher configs do: no stream.LogicalKey crosses into this
	// package's contract. nil → no stopped statuses.
	LogGeneration func(containerID string) (string, bool)

	Metrics            *metrics.Agent // required
	Logger             *slog.Logger   // nil → discard
	RetryMin, RetryMax time.Duration  // 0 → DefaultPublishRetryMin/Max
}

// EventForwarder drains one docker.EventStream into OBS_EVENTS for the agent's lifetime.
type EventForwarder struct {
	c   *Client
	pub *EventPublisher
	cfg EventForwarderConfig
	log *slog.Logger
}

// NewEventForwarder validates the configuration and builds the one event publisher. It
// performs no I/O and starts no goroutine: its caller owns the one that runs Run.
func NewEventForwarder(c *Client, cfg EventForwarderConfig) (*EventForwarder, error) {
	if c == nil || cfg.Metrics == nil {
		return nil, errors.New("natsclient: event forwarder needs a client and metrics")
	}
	if cfg.Source == nil {
		return nil, errors.New("natsclient: event forwarder needs an event source")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	pub, err := NewEventPublisher(c, EventPublisherConfig{
		HostID: cfg.HostID, Metrics: cfg.Metrics, Logger: log,
	})
	if err != nil {
		return nil, err
	}
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = DefaultPublishRetryMin
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = DefaultPublishRetryMax
	}
	if cfg.RetryMax < cfg.RetryMin {
		cfg.RetryMax = cfg.RetryMin
	}
	return &EventForwarder{c: c, pub: pub, cfg: cfg, log: log}, nil
}

// Run forwards every event on Source until the context is done or the source closes, and
// returns nil for both: neither is a failure, and there is no supervisor to restart it if it
// returned one. It starts no goroutine.
func (f *EventForwarder) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case e, ok := <-f.cfg.Source:
			if !ok {
				return nil
			}
			f.forward(ctx, e)
		}
	}
}

// forward is the per-event order, and the order is the ruling (D12): resolve the generation
// first, then publish the lifecycle event, then the status.
//
// Resolving first keeps the answer close to the die; publishing the event before the status
// means a status failure never delays inventory truth. A natural exit's EOF usually reaps the
// source before its die arrives, and the registry's bounded record of that generation covers
// the race (MVP-M6-A15). A die later than its TTL still gets no status, and the backend still
// sees the die — a degraded UI outcome, never a wrong one.
func (f *EventForwarder) forward(ctx context.Context, e *messagingv1.DockerEvent) {
	generation := ""
	if e.GetAction() == eventActionDie && f.cfg.LogGeneration != nil {
		if g, ok := f.cfg.LogGeneration(e.GetContainerId()); ok {
			generation = g
		}
	}
	if !f.publishEvent(ctx, e) {
		return
	}
	if generation == "" {
		return
	}
	f.publishStopped(ctx, e, generation)
}

// publishEvent retries the same event, with the same derived event_id, until it lands or ctx
// ends. It reports whether it landed. Nothing on this path is silently dropped: the broker
// deduplicates the repeats, and a stalled reader is re-read from the daemon after the reopen
// because the subscription resumes with Since (spec MVP-M3-A13 R1).
func (f *EventForwarder) publishEvent(ctx context.Context, e *messagingv1.DockerEvent) bool {
	delay := f.cfg.RetryMin
	for attempt := 1; ; attempt++ {
		err := f.pub.Publish(ctx, e)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		if errors.Is(err, ErrEventMismatch) {
			// A crossed host or a missing id is a bug, not a blip: retrying it forever would
			// stall every event behind it.
			f.log.Warn("docker event dropped",
				slog.String("event_id", e.GetEventId()),
				slog.String("reason", "mismatch"),
				slog.Any("error", err))
			return false
		}
		f.log.Debug("retrying docker event publish",
			slog.String("event_id", e.GetEventId()),
			slog.Int("attempt", attempt),
			slog.Duration("delay", delay))
		if !waitFor(ctx, delay) {
			return false
		}
		delay = nextDelay(delay, f.cfg.RetryMax)
	}
}

// publishStopped mints and publishes the CONTAINER_STOPPED status for a die whose container had
// a live, or just-ended, log stream. The state is CONTAINER_STOPPED, never ENDED:
// telemetry.proto:115-116 makes them mutually exclusive, and only this one lets the UI tell
// "the container stopped" from "the connection dropped" (D1).
//
// The publisher is the existing per-container StatusPublisher, constructed here and used once
// — its constructor does no I/O, and MVP-M3-A11 already ruled that no second StreamStatus
// publisher is built (D3).
func (f *EventForwarder) publishStopped(ctx context.Context, e *messagingv1.DockerEvent, generation string) {
	pub, err := NewStatusPublisher(f.c, StatusPublisherConfig{
		HostID: f.cfg.HostID, ContainerID: e.GetContainerId(), StreamGeneration: generation,
		Metrics: f.cfg.Metrics, Logger: f.cfg.Logger,
	})
	if err != nil {
		f.log.Warn("container stopped status not published",
			logging.ContainerID(e.GetContainerId()),
			slog.String("reason", "publisher"),
			slog.Any("error", err))
		return
	}
	status := &messagingv1.StreamStatus{
		SchemaVersion:     1,
		StatusId:          deriveID(containerStoppedDomain, e.GetEventId(), generation),
		HostId:            f.cfg.HostID,
		ContainerId:       e.GetContainerId(),
		StreamType:        eventStreamTypeLogs,
		StreamGeneration:  generation,
		TimestampUnixNano: e.GetTimestampUnixNano(),
		Kind: &messagingv1.StreamStatus_State{
			State: messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED},
	}
	delay := f.cfg.RetryMin
	for attempt := 1; attempt <= statusAttempts; attempt++ {
		err = pub.Publish(ctx, status)
		if err == nil || ctx.Err() != nil {
			return
		}
		if attempt == statusAttempts || !waitFor(ctx, delay) {
			break
		}
		delay = nextDelay(delay, f.cfg.RetryMax)
	}
	f.log.Warn("container stopped status abandoned",
		logging.ContainerID(e.GetContainerId()),
		logging.StreamGeneration(generation),
		slog.String("status_id", status.GetStatusId()),
		slog.Int("attempts", statusAttempts),
		slog.Any("error", err))
}

// waitFor is the bounded retry delay: it wakes early on cancellation, so shutdown never waits
// one out. It reports false when ctx ended first.
func waitFor(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func nextDelay(d, maxDelay time.Duration) time.Duration {
	if d *= 2; d > maxDelay {
		return maxDelay
	}
	return d
}

// deriveID derives a durable id deterministically from the values that identify what it is
// about, as 32 lower-case hex characters — the same shape as a random one, so nothing
// downstream can tell them apart. domain separates one derivation's input space from every
// other, which is the property that keeps a status_id distinct from the event_id it is
// derived from even though both land in the same JetStream stream (D5).
func deriveID(domain string, parts ...string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(domain))
	for _, p := range parts {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}
