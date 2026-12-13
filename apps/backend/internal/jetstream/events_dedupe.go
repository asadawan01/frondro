package jetstream

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the OBS_EVENTS duplicate guard. Like the OBS_LOGS one it exists because the
// durable pull consumer is at-least-once by construction (ARCHITECTURE.md §6.10): an event
// processed just before a lost ack is delivered again.
//
// D10 — the reuse is boundedStore[V], not Dedupe. Dedupe.Handle reads batch_id,
// stream_generation and last_sequence (dedupe.go:241-260), none of which a DockerEvent has, and
// it is typed to BatchHandler; generifying it would touch MVP-M2-B06's frozen construction
// (D-37). dedupe.go is not edited by this task.
//
// Invariant 5 — every async boundary is bounded. ONE store holds both kinds of id, at
// BACKEND_DEDUPE_MAX_ENTRIES / BACKEND_DEDUPE_WINDOW — the same two keys the log guard uses
// (D12), so one key sizes every dedupe store rather than two. Two separate stores would double
// the bound for no gain. Since L1-M2-B11 that store is partitioned by the verified host
// (hostStores, dedupe.go), each host's partition bounded on its own, so a noisy host evicts only
// its own ids (invariant 9; spec L1-M2-B11 D6-D8). Size is readable through SeenLen and
// HostSeenLen, which carry the boundedness contract in tests because the metric catalogue is
// closed (D-23); they are not a metric source.
//
// The keys are kind-prefixed, so an event_id can never collide with a status_id that happens to
// spell the same string — they are minted by different code paths on the agent and nothing makes
// them disjoint.
//
// D10 — an id is recorded only AFTER the wrapped handler returns nil, mirroring B06 D12: on a
// handler error nothing is recorded and the error is returned unchanged, so its class reaches the
// lane's settle intact and the redelivery republishes rather than being suppressed (spec
// L1-M2-B09 D8). Every suppression returns nil so the message acks: the duplicate is done, and
// MaxDeliver is bounded by BACKEND_JETSTREAM_MAX_DELIVER, so a suppressed-but-naked duplicate
// would burn every delivery and then be terminated.
//
// This guard is required beyond the broker's own Nats-Msg-Id dedupe: OBS_EVENTS.duplicate_window
// is 2m while its max_age is 1h, so a replay older than two minutes arrives undeduped.
//
// No sweeper goroutine and no Stop (D14 of B06): expiry is lazy, reaped on touch, and MaxEntries
// is the hard bound regardless.

// The kind prefixes for the shared store. The separator is NUL, which no id can contain: both
// ids are agent-minted hex-ish tokens and host/container ids are validated subject-safe upstream.
const (
	eventKeyPrefix  = "e" + markSeparator
	statusKeyPrefix = "s" + markSeparator
)

// ErrNilEventHandlers is returned by NewEventDedupe when either wrapped handler is nil. A zero
// collaborator is an error, not a default.
var ErrNilEventHandlers = errors.New("jetstream: event dedupe requires an event handler and a status handler")

// EventDedupeConfig configures NewEventDedupe. Both handlers and both bounds are required.
type EventDedupeConfig struct {
	Events     EventHandler     // required — the handler the guard wraps
	Status     StatusHandler    // required
	MaxEntries int              // required, 1..1000000, per host (BACKEND_DEDUPE_MAX_ENTRIES; L1-M2-B11 D6)
	Window     time.Duration    // required, 30s..60m (BACKEND_DEDUPE_WINDOW)
	Logger     *slog.Logger     // nil → discard
	Now        func() time.Time // nil → time.Now (the window's test seam)
}

// EventDedupe is the process-local duplicate guard for OBS_EVENTS (D10), partitioned per verified
// host (L1-M2-B11). It starts no goroutine and has no Stop.
type EventDedupe struct {
	events EventHandler
	status StatusHandler
	seen   *hostStores[struct{}] // per host: kind prefix + id
	log    *slog.Logger
}

// NewEventDedupe validates the configuration and builds the single partitioned store. It performs
// no I/O and starts nothing. The bounds share MinDedupeEntries/MaxDedupeEntries and
// MinDedupeWindow/MaxDedupeWindow with the log guard, and so do their sentinel errors.
func NewEventDedupe(cfg EventDedupeConfig) (*EventDedupe, error) {
	switch {
	case cfg.Events == nil || cfg.Status == nil:
		return nil, ErrNilEventHandlers
	case cfg.MaxEntries < MinDedupeEntries || cfg.MaxEntries > MaxDedupeEntries:
		return nil, ErrInvalidMaxEntries
	case cfg.Window < MinDedupeWindow || cfg.Window > MaxDedupeWindow:
		return nil, ErrInvalidDedupeWindow
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &EventDedupe{
		events: cfg.Events,
		status: cfg.Status,
		seen:   newHostStores[struct{}](cfg.MaxEntries, cfg.Window, now),
		log:    log,
	}, nil
}

// EventHandler returns HandleEvent, for EventsConsumerConfig.Events.
func (d *EventDedupe) EventHandler() EventHandler { return d.HandleEvent }

// StatusHandler returns HandleStatus, for EventsConsumerConfig.Status.
func (d *EventDedupe) StatusHandler() StatusHandler { return d.HandleStatus }

// SeenLen reports how many ids of both kinds are held, summed over every host. It is a size
// accessor for tests and operators, never a metric source (B06 D10, R5).
func (d *EventDedupe) SeenLen() int { return d.seen.len() }

// HostSeenLen reports how many ids of both kinds one host's partition holds, ≤ MaxEntries
// (L1-M2-B11 D6). It creates nothing.
func (d *EventDedupe) HostSeenLen(hostID string) int { return d.seen.lenOf(hostID) }

// RetainHosts drops the seen partition of every host keep refuses and returns how many it dropped;
// it is the host reload's hosts.Holder (spec L1-M3-B14 D11).
func (d *EventDedupe) RetainHosts(keep func(hostID string) bool) int { return d.seen.retain(keep) }

// HandleEvent is an EventHandler. A repeated event_id is suppressed and returns nil so the
// message acks; anything else is delegated, and only a delegation that returned nil is recorded.
// An empty event_id skips the store rather than collapsing every such event onto one entry —
// MVP-M3-A13 derives the id deterministically, so it is unreachable in practice. src is
// forwarded untouched and chooses the partition; the key within it is the id (L1-M2-B11 D8).
func (d *EventDedupe) HandleEvent(ctx context.Context, src subjects.Telemetry, e *messagingv1.DockerEvent, md *natsjs.MsgMetadata) error {
	if e == nil {
		return d.events(ctx, src, e, md) // the guard adds no failure mode of its own
	}
	p := d.seen.of(src.HostID)
	id := e.GetEventId()
	if id != "" {
		if _, dup := p.get(eventKeyPrefix + id); dup {
			d.log.Debug("duplicate docker event suppressed",
				slog.String("kind", "event_id"), slog.String("event_id", id),
				logging.HostID(src.HostID), logging.ContainerID(e.GetContainerId()),
				slog.String("action", e.GetAction()))
			return nil
		}
	}
	if err := d.events(ctx, src, e, md); err != nil {
		return err // unchanged, and nothing recorded (D10)
	}
	if id != "" {
		p.put(eventKeyPrefix+id, struct{}{})
	}
	return nil
}

// HandleStatus is a StatusHandler, with the same contract on status_id — the proto's own stable
// identity, unchanged when the same status is re-published (telemetry.proto:126).
func (d *EventDedupe) HandleStatus(ctx context.Context, src subjects.Telemetry, s *messagingv1.StreamStatus, md *natsjs.MsgMetadata) error {
	if s == nil {
		return d.status(ctx, src, s, md)
	}
	p := d.seen.of(src.HostID)
	id := s.GetStatusId()
	if id != "" {
		if _, dup := p.get(statusKeyPrefix + id); dup {
			d.log.Debug("duplicate stream status suppressed",
				slog.String("kind", "status_id"), slog.String("status_id", id),
				logging.HostID(src.HostID), logging.ContainerID(s.GetContainerId()),
				logging.StreamGeneration(s.GetStreamGeneration()))
			return nil
		}
	}
	if err := d.status(ctx, src, s, md); err != nil {
		return err
	}
	if id != "" {
		p.put(statusKeyPrefix+id, struct{}{})
	}
	return nil
}
