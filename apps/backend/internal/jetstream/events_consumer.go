package jetstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the backend's durable pull consumer for OBS_EVENTS — the second one, and the
// proof that MVP-M2-B05's pattern generalises (MVP_SCOPE.md §1.3). It is structurally parallel
// to logs_consumer.go rather than a generalisation of it (spec MVP-M3-B13 D11): the logs ack
// decision does not move, and a generic consumer[T] would rewrite a 725-line test file for no
// behavioural gain.
//
// Invariant 5 — every async boundary is bounded. The same two required, range-validated numbers
// bound this one: MaxAckPending server-side and PullMaxMessages client-side, shared with the logs
// consumer through one pair of env keys (D12). Neither may be "unlimited".
//
// Invariant 6 — the transport split is never merged. A DockerEvent or a StreamStatus reaches the
// backend only through natsjs.Consume on a durable, acked consumer; this package gains no Core
// NATS path. The ListContainers reconcile is a Core NATS RPC caller and therefore lives in
// internal/natsclient, never here.
//
// D2 — ConsumerConfig.FilterSubject stays EMPTY, exactly as on the logs consumer. nats.go sends
// CONSUMER.CREATE.<stream>.<consumer>.<filter> — seven tokens — whenever a filter is present, and
// the committed backend grant (deploy/nats/permissions.json users.backend) matches only the six-token
// form; a denied $JS.API request returns nothing at all, so the failure would look like a context
// deadline rather than a permissions error. OBS_EVENTS carries two subject roots, so an
// unfiltered durable receives both — which is why StreamStatus is in scope here and could not be
// declined to a later task.
//
// D15 — the two roots are told apart by SUBJECT, never by trial decode. DockerEvent and
// StreamStatus both begin `uint32 schema_version = 1; string <id> = 2;`, so proto.Unmarshal of a
// StreamStatus into a DockerEvent SUCCEEDS and yields a plausible-looking event carrying a
// status_id in event_id. The subject is read only through admission.Parse, which wraps
// subjects.ParseTelemetry, and the root is the switch on its subjects.Kind* constant (invariant 4;
// spec L1-M1-B02 D16, D-84). A subject the parser refuses is terminal.
//
// L1 invariant 8 — the subject names the host (spec L1-M1-B02 D1, D2). The payload's host_id,
// and for a stream status its container_id, must equal the parsed subject's before either
// handler runs; an event's subject carries no container, so an event compares the host only
// (P01 D10). A rejection is counted, then settled by exactly one Term, never a Nak, so no dedupe
// guard and no Centrifugo publish ever sees it. The handlers receive the verified identity as
// src and build the browser channel from it (D3); the host lane is chosen by the same host.
//
// L1-M1-B03 — registry membership, after the match in both Kind branches (D2): an unregistered
// host's event or status is counted as unregistered_host and settled by exactly one Ack (D1,
// scope §3.4.6); a registry failure leaves it unsettled and uncounted (D4).
//
// D14, as amended by spec L1-M2-B09 D14 — one Consume subscription, whose single nats.go dispatch
// goroutine runs admission and hands each admitted event or status, without blocking, to its
// host's lane (lanes.go). A host's events and statuses share one lane, so they stay serial and in
// order; different hosts' lanes run in parallel (L1 invariant 9). EventsConsumer owns the lanes
// and the InfoInterval ticker that refreshes NumPending; Start starts both and Stop joins both.

// Terminal failure classes on this durable. Both are terminal, not retries: a subject kind this
// durable does not take and a payload that is not its subject's root can never decode on a
// redelivery, and a nak still costs a delivery of the bounded BACKEND_JETSTREAM_MAX_DELIVER.
// ErrUnroutableSubject now marks only the unreachable default of the Kind switch: admission.Parse
// admits nothing else.
var (
	ErrUnroutableSubject = errors.New("jetstream: message subject matches no OBS_EVENTS payload root")
	ErrUndecodableEvent  = errors.New("jetstream: OBS_EVENTS payload could not be decoded")
)

// EventHandler processes one decoded lifecycle event on its host's lane. Returning nil acks it;
// an error wrapping ErrTerminal terminates and counts it; any other error redelivers it after
// NakDelay (spec L1-M2-B09 §6.2). src is the subject's verified identity (its ContainerID is ""), and
// the event's host_id already equals it. centrifugo.NewDockerEventHandler is the production value.
type EventHandler func(ctx context.Context, src subjects.Telemetry, e *messagingv1.DockerEvent, md *natsjs.MsgMetadata) error

// StatusHandler processes one decoded stream status or warning, with the same ack contract; its
// host_id and container_id already equal src's. centrifugo.NewStreamStatusHandler is the
// production value.
type StatusHandler func(ctx context.Context, src subjects.Telemetry, s *messagingv1.StreamStatus, md *natsjs.MsgMetadata) error

// EventsConsumerConfig configures NewEventsConsumer. Both handlers, Rejections, Membership,
// Metrics, Pending and every bound are required: a missing bound is the "unlimited until someone
// notices" invariant 5 forbids, and a missing handler would silently Term half the stream.
type EventsConsumerConfig struct {
	Events          EventHandler          // required
	Status          StatusHandler         // required (D2 — the durable receives both roots)
	Rejections      *admission.Rejections // required (L1-M1-B02 D1): shared with the other two consumers
	Membership      admission.Membership  // required (L1-M1-B03 D3): the host registry
	Metrics         *metrics.Backend      // required
	Pending         *PendingTracker       // required — shared with LogsConsumer (B05 D6)
	MaxAckPending   int                   // required, 1..10000 (BACKEND_JETSTREAM_MAX_ACK_PENDING)
	PullMaxMessages int                   // required, 1..MaxAckPending (BACKEND_JETSTREAM_PULL_MAX_MESSAGES)
	HostLanes       int                   // required, ≥ 1 (BACKEND_HOST_LANES; spec L1-M2-B09 D18)
	MaxDeliver      int                   // required, ≥ 2 (BACKEND_JETSTREAM_MAX_DELIVER)
	NakDelay        time.Duration         // required, > 0 (BACKEND_JETSTREAM_NAK_DELAY)
	AckWait         time.Duration         // 0 → DefaultAckWait
	InfoInterval    time.Duration         // 0 → DefaultInfoInterval
	Logger          *slog.Logger          // nil → discard
}

// EventsConsumer owns the backend-realtime-events durable on OBS_EVENTS: one subscription, its
// host lanes (separate from the logs durable's, spec L1-M2-B09 D1), one owned ticker.
type EventsConsumer struct {
	js  natsjs.JetStream
	cfg EventsConsumerConfig
	log *slog.Logger

	mu     sync.Mutex
	cc     natsjs.ConsumeContext
	cancel context.CancelFunc
	lanes  *hostLanes // set by Start, cleared by Stop under mu
	wg     sync.WaitGroup
}

// NewEventsConsumer validates the configuration and binds the JetStream context. It performs no
// I/O: natsjs.New only reuses the connection's inbox prefix for its replies.
func NewEventsConsumer(nc *nats.Conn, cfg EventsConsumerConfig) (*EventsConsumer, error) {
	switch {
	case nc == nil:
		return nil, errors.New("jetstream: events consumer needs a connection")
	case cfg.Events == nil || cfg.Status == nil:
		return nil, errors.New("jetstream: events consumer needs an event handler and a status handler")
	case cfg.Rejections == nil:
		return nil, errors.New("jetstream: events consumer needs a rejection counter")
	case cfg.Membership == nil:
		return nil, errors.New("jetstream: events consumer needs a host registry")
	case cfg.Metrics == nil || cfg.Pending == nil:
		return nil, errors.New("jetstream: events consumer needs metrics and a pending tracker")
	case cfg.MaxAckPending < 1:
		return nil, fmt.Errorf("jetstream: events consumer max_ack_pending %d must be at least 1", cfg.MaxAckPending)
	case cfg.PullMaxMessages < 1 || cfg.PullMaxMessages > cfg.MaxAckPending:
		return nil, fmt.Errorf("jetstream: events consumer pull_max_messages %d must be 1..%d",
			cfg.PullMaxMessages, cfg.MaxAckPending)
	}
	if err := checkLaneBounds("events consumer", cfg.HostLanes, cfg.MaxDeliver, cfg.NakDelay); err != nil {
		return nil, err
	}
	js, err := natsjs.New(nc)
	if err != nil {
		return nil, fmt.Errorf("jetstream: %w", err)
	}
	if cfg.AckWait <= 0 {
		cfg.AckWait = DefaultAckWait
	}
	if cfg.InfoInterval <= 0 {
		cfg.InfoInterval = DefaultInfoInterval
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &EventsConsumer{js: js, cfg: cfg, log: log}, nil
}

// Start creates the durable idempotently, starts its host lanes and begins consuming. ctx bounds
// only the create, which runs inside DefaultSetupTimeout; the subscription and the lanes then run
// on a context derived with context.WithoutCancel, so a cancelled signal context does not kill the
// consumer before the HTTP layer has stopped handing it work. Failure is fatal to the caller
// (B05 D13).
func (c *EventsConsumer) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cc != nil {
		return errors.New("jetstream: events consumer already started")
	}

	sctx, cancelSetup := context.WithTimeout(ctx, DefaultSetupTimeout)
	defer cancelSetup()
	cons, err := c.js.CreateOrUpdateConsumer(sctx, StreamEvents, natsjs.ConsumerConfig{
		Durable:       ConsumerEvents,           // == Name; drives the six-token CREATE subject
		AckPolicy:     natsjs.AckExplicitPolicy, // the zero value, written explicitly
		DeliverPolicy: natsjs.DeliverAllPolicy,  // the zero value; never DeliverNew
		AckWait:       c.cfg.AckWait,
		MaxAckPending: c.cfg.MaxAckPending,
		// Updated in place on an existing durable, which keeps its position (spec L1-M2-B09 D12).
		MaxDeliver: c.cfg.MaxDeliver,
		// FilterSubject: DELIBERATELY EMPTY (D2). A filter makes the CREATE subject seven tokens
		// and the committed grant denies it — silently, as a deadline. It would also be wrong
		// here: this durable wants both of OBS_EVENTS' roots, and the parsed Kind tells them apart.
		// MaxWaiting stays at the server default (512): it is not server-updatable (B05 R3), so it
		// is never set.
	})
	if err != nil {
		return fmt.Errorf("jetstream: consumer %s on stream %s: %w", ConsumerEvents, StreamEvents, err)
	}

	hl, err := newHostLanes(ConsumerEvents, c.cfg.HostLanes, c.cfg.MaxAckPending, c.cfg.MaxDeliver,
		c.cfg.NakDelay, c.cfg.Rejections, c.log)
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	cc, err := cons.Consume(func(msg natsjs.Msg) { c.handle(runCtx, hl, msg) },
		natsjs.PullMaxMessages(c.cfg.PullMaxMessages))
	if err != nil {
		hl.set.Close()
		cancel()
		<-hl.set.Done()
		return fmt.Errorf("jetstream: consume %s: %w", ConsumerEvents, err)
	}
	c.cc, c.cancel, c.lanes = cc, cancel, hl

	c.wg.Add(1)
	go c.refreshPending(runCtx, cons)

	c.log.Info("jetstream events consumer started",
		slog.String("stream", StreamEvents), slog.String("consumer", ConsumerEvents),
		slog.Int("max_ack_pending", c.cfg.MaxAckPending),
		slog.Int("pull_max_messages", c.cfg.PullMaxMessages),
		slog.String("ack_wait", c.cfg.AckWait.String()),
		slog.Int("host_lanes", c.cfg.HostLanes), slog.Int("lane_depth", hl.depth),
		slog.Int("max_deliver", c.cfg.MaxDeliver), slog.String("nak_delay", c.cfg.NakDelay.String()))
	return nil
}

// Stop is spec L1-M2-B09 D17, exactly as on the logs durable: drain the subscription, close the
// lanes and wait for every queued job to settle, then cancel the run context (an in-flight publish
// aborts; an unstarted job returns unsettled), join the lanes and the ticker, and return the first
// error. ConsumeContext.Stop is deliberately not used: it discards buffered messages unacked,
// manufacturing redeliveries out of a clean shutdown (B05 D15).
func (c *EventsConsumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	cc, cancel, hl := c.cc, c.cancel, c.lanes
	c.cc, c.cancel, c.lanes = nil, nil, nil
	c.mu.Unlock()
	if cc == nil {
		return nil
	}

	var err error
	cc.Drain()
	select {
	case <-cc.Closed():
	case <-ctx.Done():
		err = fmt.Errorf("jetstream: consumer %s did not drain: %w", ConsumerEvents, ctx.Err())
	}
	if lerr := hl.stop(ctx); err == nil {
		err = lerr
	}
	cancel()
	<-hl.set.Done()
	c.wg.Wait()
	c.cfg.Pending.Report(ConsumerEvents, 0)
	c.log.Info("jetstream events consumer stopped", slog.String("consumer", ConsumerEvents))
	return err
}

// handle is the per-message path (L1-M1-B02 §6.4, L1-M1-B03 §6.3, L1-M2-B09 D2): metadata → parse
// → decode → match → registry → shutdown check → hand-off to the host's lane. It is called serially
// from the subscription's single dispatch goroutine and never blocks on a lane. The outcomes
// settled here, as on the logs durable: Term for a rejected subject or identity or an undecodable
// payload, Ack for an unregistered host, and return-unacked while shutting down or after a
// registry failure (it redelivers after AckWait). The lane settles every handled message
// (lanes.go settle).
func (c *EventsConsumer) handle(ctx context.Context, hl *hostLanes, msg natsjs.Msg) {
	md, err := msg.Metadata()
	if err != nil {
		// Metadata is parsed from the reply subject: an unparseable one is as terminal as an
		// unparseable payload, and nothing downstream can be attributed without it.
		c.log.Error("jetstream message metadata unreadable",
			slog.String("stream", StreamEvents), slog.String("consumer", ConsumerEvents), slog.Any("error", err))
		c.term(msg)
		return
	}
	if md.NumDelivered > 1 {
		c.cfg.Metrics.JetStreamConsumerRedeliveriesTotal.Inc()
	}
	// Reported under ConsumerEvents, never a literal: two consumers Setting one unlabelled gauge
	// is what PendingTracker exists to prevent (B05 D6).
	c.cfg.Pending.Report(ConsumerEvents, int64(md.NumPending)) //nolint:gosec // G115: a server-reported count

	// The subject is the authority (L1 invariant 8), read here and nowhere else, and only through
	// the parser (invariant 4); a refused subject is counted under Unattributed (B02 D4).
	src, err := admission.Parse(msg.Subject(), subjects.KindEvents, subjects.KindStreamStatus)
	if err != nil {
		c.reject(msg, src, admission.ReasonInvalidSubject, err)
		return
	}

	// The size is bound on its own line and only ids, enum-like values and ints are ever logged:
	// no payload content may reach an operational log (MVP_DESIGN.md §6.6).
	size := len(msg.Data())
	switch src.Kind {
	case subjects.KindEvents:
		var e messagingv1.DockerEvent
		if err := proto.Unmarshal(msg.Data(), &e); err != nil {
			c.undecodable(msg, md, src, size, err)
			return
		}
		// src.ContainerID is "" for an events subject, so this compares the host only (P01 D10).
		if reason, err := admission.Match(src, e.GetHostId(), e.GetContainerId()); err != nil {
			c.reject(msg, src, reason, err)
			return
		}
		if !c.registered(ctx, msg, md, src) || ctx.Err() != nil {
			return // registered decided it, or shutting down: unacked and un-naked; it redelivers after AckWait
		}
		hl.dispatch(ctx, msg, md, src, func(ctx context.Context) error { return c.cfg.Events(ctx, src, &e, md) },
			"docker event", logging.HostID(src.HostID), logging.ContainerID(e.GetContainerId()),
			slog.String("event_id", e.GetEventId()), slog.String("action", e.GetAction()),
			slog.Uint64("num_delivered", md.NumDelivered))
	case subjects.KindStreamStatus:
		var s messagingv1.StreamStatus
		if err := proto.Unmarshal(msg.Data(), &s); err != nil {
			c.undecodable(msg, md, src, size, err)
			return
		}
		if reason, err := admission.Match(src, s.GetHostId(), s.GetContainerId()); err != nil {
			c.reject(msg, src, reason, err)
			return
		}
		if !c.registered(ctx, msg, md, src) || ctx.Err() != nil {
			return
		}
		hl.dispatch(ctx, msg, md, src, func(ctx context.Context) error { return c.cfg.Status(ctx, src, &s, md) },
			"stream status", logging.HostID(src.HostID), logging.ContainerID(src.ContainerID),
			slog.String("status_id", s.GetStatusId()), slog.String("stream_type", s.GetStreamType()),
			slog.Uint64("num_delivered", md.NumDelivered))
	default:
		// Unreachable: Parse admits only the two kinds above. Terminal either way.
		c.reject(msg, src, admission.ReasonInvalidSubject, fmt.Errorf("%w: kind %q", ErrUnroutableSubject, src.Kind))
	}
}

// reject is the only place an identity rejection is settled (L1-M1-B02 D2): counted under the
// subject's host and reason, then exactly one Term. Never Nak, NakWithDelay, Ack or InProgress.
// An unregistered host is not an identity rejection; it goes through ackUnregistered.
func (c *EventsConsumer) reject(msg natsjs.Msg, src subjects.Telemetry, reason admission.Reason, err error) {
	c.cfg.Rejections.Reject(src, reason, err)
	c.term(msg)
}

// registered is the registry step (L1-M1-B03 D2) and reports whether handle may carry on. An
// unregistered host is counted and Acked, even while shutting down (D1); a registry failure
// leaves the message unsettled and uncounted, so it redelivers after AckWait (D4).
func (c *EventsConsumer) registered(ctx context.Context, msg natsjs.Msg, md *natsjs.MsgMetadata, src subjects.Telemetry) bool {
	switch reason, err := admission.CheckRegistered(ctx, c.cfg.Membership, src); {
	case reason != "":
		c.ackUnregistered(msg, src, err)
		return false
	case err != nil:
		c.log.Warn("host registry check failed, left unsettled",
			slog.String("consumer", ConsumerEvents), slog.String("kind", string(src.Kind)), logging.HostID(src.HostID),
			slog.Uint64("num_delivered", md.NumDelivered), slog.Any("error", err))
		return false
	}
	return true
}

// ackUnregistered settles verified telemetry from a host the registry does not hold
// (L1-M1-B03 D1, scope §3.4.6): counted under the subject's host, then exactly one Ack. It is
// the only Ack of a message no handler saw; identity rejections go through reject (Term).
func (c *EventsConsumer) ackUnregistered(msg natsjs.Msg, src subjects.Telemetry, err error) {
	c.cfg.Rejections.Reject(src, admission.ReasonUnregisteredHost, err)
	if err := msg.Ack(); err != nil {
		c.log.Warn("jetstream ack failed", slog.String("consumer", ConsumerEvents), slog.Any("error", err))
	}
}

// undecodable terminates a payload that is not its subject's root. The subject already decided
// the root (D15), so redelivery can never help. The parsed identity names the subject.
func (c *EventsConsumer) undecodable(msg natsjs.Msg, md *natsjs.MsgMetadata, src subjects.Telemetry, size int, err error) {
	c.log.Error("undecodable OBS_EVENTS payload terminated",
		slog.String("stream", StreamEvents), slog.String("consumer", ConsumerEvents),
		slog.String("kind", string(src.Kind)), logging.HostID(src.HostID), logging.ContainerID(src.ContainerID),
		slog.Uint64("stream_seq", md.Sequence.Stream),
		slog.Int("bytes", size), slog.Any("error", fmt.Errorf("%w: %w", ErrUndecodableEvent, err)))
	c.term(msg)
}

// term ends a message's redelivery. MaxDeliver is bounded by BACKEND_JETSTREAM_MAX_DELIVER, and a
// nak still costs a delivery: terminating the failure classes that can never succeed keeps a
// poison payload from occupying the durable for every one of them (B05 R2).
func (c *EventsConsumer) term(msg natsjs.Msg) {
	if err := msg.Term(); err != nil {
		c.log.Warn("jetstream term failed", slog.String("consumer", ConsumerEvents), slog.Any("error", err))
	}
}

// refreshPending is the one goroutine this type owns. It reports immediately and then on every
// tick, because a restart against a backlog has a real NumPending long before the first message
// carries one in its metadata.
func (c *EventsConsumer) refreshPending(ctx context.Context, cons natsjs.Consumer) {
	defer c.wg.Done()
	tick := time.NewTicker(c.cfg.InfoInterval)
	defer tick.Stop()
	for {
		ictx, cancel := context.WithTimeout(ctx, DefaultSetupTimeout)
		info, err := cons.Info(ictx)
		cancel()
		switch {
		case err != nil:
			c.log.Debug("jetstream consumer info failed",
				slog.String("consumer", ConsumerEvents), slog.Any("error", err))
		default:
			c.cfg.Pending.Report(ConsumerEvents, int64(info.NumPending)) //nolint:gosec // G115: a server-reported count
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
