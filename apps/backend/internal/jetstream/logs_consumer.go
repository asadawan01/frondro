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

// This file is the backend's durable pull consumer for OBS_LOGS and carries two of the six
// invariants (MVP_DESIGN.md §2).
//
// Invariant 5 — every async boundary is bounded. Two numbers bound this one, both required
// configuration with validated ranges: MaxAckPending (server-side, unacknowledged messages in
// flight) and PullMaxMessages (client-side pull buffer). Neither may be "unlimited".
//
// Invariant 6 — the transport split is never merged. A LogBatch reaches the backend only
// through natsjs.Consume on a durable, acked consumer; Core NATS carries no log payload.
//
// D5 — ConsumerConfig.FilterSubject stays EMPTY, and FilterSubjects is never set. nats.go
// sends CONSUMER.CREATE.<stream>.<consumer>.<filter> — seven tokens — whenever a filter is
// present, and the committed backend grant (deploy/nats/permissions.json users.backend) matches only the
// six-token form. A denied $JS.API request returns nothing at all, so the failure would look
// like a context deadline rather than a permissions error. A filter is redundant anyway:
// OBS_LOGS' one subject filter is exactly the stream's contents (spec MVP-M1-I02 H4).
//
// D14, as amended by spec L1-M2-B09 D14 — one Consume subscription, whose single nats.go
// dispatch goroutine runs admission and hands each admitted message, without blocking, to one of
// HostLanes host lanes (lanes.go). Each lane is one owned goroutine that runs the handler and
// settles in order, so a host's batches are serial and different hosts' lanes run in parallel
// (L1 invariant 9). The ack decision stays in this package (lanes.go settle). LogsConsumer owns
// the lanes and the InfoInterval ticker that refreshes NumPending; Start starts both and Stop
// joins both.
//
// L1 invariant 8 — the subject names the host (spec L1-M1-B02 D1, D2). handle parses the
// subject with admission.Parse and compares every payload id with it (admission.MatchLogBatch)
// before the handler chain runs, so no dedupe guard and no Centrifugo publish ever sees a
// spoofed batch. A rejection is counted, then settled by exactly one Term, never a Nak: a nak
// still costs a delivery of the bounded BACKEND_JETSTREAM_MAX_DELIVER and can never succeed. The
// handler receives the verified identity as src and builds the browser channel from it, never
// from payload ids (D3). The lane is chosen by the same verified host.
//
// L1-M1-B03 — registry membership. After the match, admission.CheckRegistered asks the host
// registry about the verified host only (D2). A batch from an unregistered host is counted as
// unregistered_host and settled by exactly one Ack — a configuration state, not a forgery, so it
// leaves no Term advisory (D1, scope §3.4.6). A registry failure is transient: the batch is left
// unsettled and redelivers after AckWait, uncounted (D4).

const (
	// DefaultAckWait is the server default, written explicitly because it is the redelivery
	// interval a nak or a shutdown-abandoned message waits out.
	DefaultAckWait = 30 * time.Second
	// DefaultSetupTimeout bounds the durable create. A denied grant surfaces as a deadline,
	// not an error, so an unbounded create would hang startup (spec MVP-M2-B05 D13).
	DefaultSetupTimeout = 10 * time.Second
	// DefaultInfoInterval is how often NumPending is refreshed from ConsumerInfo. Per-message
	// metadata goes stale exactly when it matters: a restart with a backlog and no delivery yet.
	DefaultInfoInterval = 5 * time.Second
)

// ErrUndecodableBatch marks a payload that is not a LogBatch. It is terminal, not a retry: the
// root type is known from the subject (proto D-19), so redelivery can never help (D4).
var ErrUndecodableBatch = errors.New("jetstream: log batch could not be decoded")

// BatchHandler processes one decoded batch on its host's lane. Returning nil acks it; an error
// wrapping ErrTerminal terminates and counts it; any other error redelivers it after NakDelay
// (spec L1-M2-B09 §6.2). MVP-M2-B07 replaces M2's handler with the Centrifugo publish (D3): the ack
// decision stays here, and only the value of LogsConsumerConfig.Handler changes. src is the
// subject's verified identity, and the batch's own ids already equal it (L1-M1-B02 D3).
type BatchHandler func(ctx context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, md *natsjs.MsgMetadata) error

// NewLogHandler is M2's interim handler: it records ids and counts at debug and returns nil,
// so the durable acks at its own boundary until B07 supplies the publish (D3, R1).
func NewLogHandler(log *slog.Logger) BatchHandler {
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return func(_ context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, md *natsjs.MsgMetadata) error {
		count := len(b.GetEntries())
		log.Debug("log batch consumed",
			logging.BatchID(b.GetBatchId()),
			logging.HostID(src.HostID),
			logging.ContainerID(src.ContainerID),
			logging.StreamGeneration(b.GetStreamGeneration()),
			slog.Int("entry_count", count),
			slog.Uint64("first_sequence", b.GetFirstSequence()),
			slog.Uint64("last_sequence", b.GetLastSequence()),
			slog.Uint64("stream_seq", md.Sequence.Stream))
		return nil
	}
}

// PendingTracker sums each registered consumer's NumPending into the single unlabelled
// jetstream_consumer_pending gauge. The catalogue is closed and the handle carries no label
// (D-23), and its help text is already plural, so the sum is the documented reading. Without
// it MVP-M3-B13's events consumer would Set over this consumer's value (D6).
type PendingTracker struct {
	mu   sync.Mutex
	vals map[string]int64
	g    *metrics.Gauge
}

// NewPendingTracker binds a tracker to the pre-registered gauge; it registers nothing.
func NewPendingTracker(g *metrics.Gauge) *PendingTracker {
	return &PendingTracker{vals: map[string]int64{}, g: g}
}

// Report stores one consumer's pending count and sets the gauge to the sum across consumers.
func (t *PendingTracker) Report(consumer string, pending int64) {
	if t == nil || t.g == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.vals[consumer] = pending
	var sum int64
	for _, v := range t.vals {
		sum += v
	}
	t.g.Set(sum)
}

// LogsConsumerConfig configures NewLogsConsumer. Handler, Rejections, Membership, Metrics,
// Pending and every bound are required: a missing bound is the "unlimited until someone notices"
// invariant 5 forbids.
type LogsConsumerConfig struct {
	Handler         BatchHandler          // required (D3)
	Rejections      *admission.Rejections // required (L1-M1-B02 D1): the process's one counter
	Membership      admission.Membership  // required (L1-M1-B03 D3): the host registry
	Metrics         *metrics.Backend      // required
	Pending         *PendingTracker       // required (D6)
	MaxAckPending   int                   // required, 1..10000 (BACKEND_JETSTREAM_MAX_ACK_PENDING)
	PullMaxMessages int                   // required, 1..MaxAckPending (BACKEND_JETSTREAM_PULL_MAX_MESSAGES)
	HostLanes       int                   // required, ≥ 1 (BACKEND_HOST_LANES; spec L1-M2-B09 D18)
	MaxDeliver      int                   // required, ≥ 2 (BACKEND_JETSTREAM_MAX_DELIVER)
	NakDelay        time.Duration         // required, > 0 (BACKEND_JETSTREAM_NAK_DELAY)
	AckWait         time.Duration         // 0 → DefaultAckWait
	InfoInterval    time.Duration         // 0 → DefaultInfoInterval
	Logger          *slog.Logger          // nil → discard
}

// LogsConsumer owns the backend-realtime-logs durable on OBS_LOGS: one subscription, its host
// lanes, one owned ticker.
type LogsConsumer struct {
	js  natsjs.JetStream
	cfg LogsConsumerConfig
	log *slog.Logger

	mu     sync.Mutex
	cc     natsjs.ConsumeContext
	cancel context.CancelFunc
	lanes  *hostLanes // set by Start, cleared by Stop under mu
	wg     sync.WaitGroup
}

// NewLogsConsumer validates the configuration and binds the JetStream context. It performs no
// I/O: natsjs.New only reuses the connection's inbox prefix for its replies (D15).
func NewLogsConsumer(nc *nats.Conn, cfg LogsConsumerConfig) (*LogsConsumer, error) {
	switch {
	case nc == nil:
		return nil, errors.New("jetstream: logs consumer needs a connection")
	case cfg.Handler == nil:
		return nil, errors.New("jetstream: logs consumer needs a batch handler")
	case cfg.Rejections == nil:
		return nil, errors.New("jetstream: logs consumer needs a rejection counter")
	case cfg.Membership == nil:
		return nil, errors.New("jetstream: logs consumer needs a host registry")
	case cfg.Metrics == nil || cfg.Pending == nil:
		return nil, errors.New("jetstream: logs consumer needs metrics and a pending tracker")
	case cfg.MaxAckPending < 1:
		return nil, fmt.Errorf("jetstream: logs consumer max_ack_pending %d must be at least 1", cfg.MaxAckPending)
	case cfg.PullMaxMessages < 1 || cfg.PullMaxMessages > cfg.MaxAckPending:
		return nil, fmt.Errorf("jetstream: logs consumer pull_max_messages %d must be 1..%d",
			cfg.PullMaxMessages, cfg.MaxAckPending)
	}
	if err := checkLaneBounds("logs consumer", cfg.HostLanes, cfg.MaxDeliver, cfg.NakDelay); err != nil {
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
	return &LogsConsumer{js: js, cfg: cfg, log: log}, nil
}

// Start creates the durable idempotently, starts its host lanes and begins consuming. ctx bounds
// only the create, which runs inside DefaultSetupTimeout; the subscription and the lanes then run
// on a context derived with context.WithoutCancel, so a cancelled signal context does not kill
// the consumer before the HTTP layer has stopped handing it work (D15). Failure is fatal to the
// caller (D13).
func (c *LogsConsumer) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cc != nil {
		return errors.New("jetstream: logs consumer already started")
	}

	sctx, cancelSetup := context.WithTimeout(ctx, DefaultSetupTimeout)
	defer cancelSetup()
	cons, err := c.js.CreateOrUpdateConsumer(sctx, StreamLogs, natsjs.ConsumerConfig{
		Durable:       ConsumerLogs,             // == Name; drives the six-token CREATE subject
		AckPolicy:     natsjs.AckExplicitPolicy, // the zero value, written explicitly
		DeliverPolicy: natsjs.DeliverAllPolicy,  // the zero value; never DeliverNew (D8)
		AckWait:       c.cfg.AckWait,
		MaxAckPending: c.cfg.MaxAckPending,
		// The server updates an existing durable's MaxDeliver in place on this upsert, keeping its
		// stored position (spec L1-M2-B09 D12).
		MaxDeliver: c.cfg.MaxDeliver,
		// FilterSubject: DELIBERATELY EMPTY. A filter makes the CREATE subject seven tokens
		// and the committed grant (permissions.json users.backend) denies it — silently, as a deadline.
		// See D5 and spec MVP-M1-I02 H4. MaxWaiting stays at the server default (512): it is not
		// server-updatable (R3), so it is never set.
	})
	if err != nil {
		return fmt.Errorf("jetstream: consumer %s on stream %s: %w", ConsumerLogs, StreamLogs, err)
	}

	hl, err := newHostLanes(ConsumerLogs, c.cfg.HostLanes, c.cfg.MaxAckPending, c.cfg.MaxDeliver,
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
		return fmt.Errorf("jetstream: consume %s: %w", ConsumerLogs, err)
	}
	c.cc, c.cancel, c.lanes = cc, cancel, hl

	c.wg.Add(1)
	go c.refreshPending(runCtx, cons)

	c.log.Info("jetstream logs consumer started",
		slog.String("stream", StreamLogs), slog.String("consumer", ConsumerLogs),
		slog.Int("max_ack_pending", c.cfg.MaxAckPending),
		slog.Int("pull_max_messages", c.cfg.PullMaxMessages),
		slog.String("ack_wait", c.cfg.AckWait.String()),
		slog.Int("host_lanes", c.cfg.HostLanes), slog.Int("lane_depth", hl.depth),
		slog.Int("max_deliver", c.cfg.MaxDeliver), slog.String("nak_delay", c.cfg.NakDelay.String()))
	return nil
}

// Stop is spec L1-M2-B09 D17. It drains the subscription so every buffered message is admitted
// and handed off, waits for the dispatch goroutine to close, then closes the lanes and waits for
// every queued job to run and settle, so their acks reach the server. Only then, or once ctx
// expires, does it cancel the run context: an in-flight publish aborts and is redelivered after
// the delay, and a queued job not yet started returns unsettled. It joins the lanes and the
// ticker before returning, and returns the first error. ConsumeContext.Stop is deliberately not
// used: it discards buffered messages unacked, manufacturing redeliveries out of a clean
// shutdown (D15).
func (c *LogsConsumer) Stop(ctx context.Context) error {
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
		err = fmt.Errorf("jetstream: consumer %s did not drain: %w", ConsumerLogs, ctx.Err())
	}
	if lerr := hl.stop(ctx); err == nil {
		err = lerr
	}
	cancel()
	<-hl.set.Done()
	c.wg.Wait()
	c.cfg.Pending.Report(ConsumerLogs, 0)
	c.log.Info("jetstream logs consumer stopped", slog.String("consumer", ConsumerLogs))
	return err
}

// handle is the per-message path (spec MVP-M2-B05 §6, L1-M1-B02 §6.4, L1-M1-B03 §6.3,
// L1-M2-B09 D2): metadata → parse → decode → match → registry → shutdown check → hand-off to the
// host's lane. It is called serially from the subscription's single dispatch goroutine and never
// blocks on a lane; every outcome before the hand-off settles here, and the lane settles the rest.
func (c *LogsConsumer) handle(ctx context.Context, hl *hostLanes, msg natsjs.Msg) {
	md, err := msg.Metadata()
	if err != nil {
		// Metadata is parsed from the reply subject: an unparseable one is as terminal as an
		// unparseable payload, and nothing downstream can be attributed without it.
		c.log.Error("jetstream message metadata unreadable",
			slog.String("stream", StreamLogs), slog.String("consumer", ConsumerLogs), slog.Any("error", err))
		c.term(msg)
		return
	}
	if md.NumDelivered > 1 {
		c.cfg.Metrics.JetStreamConsumerRedeliveriesTotal.Inc()
	}
	c.cfg.Pending.Report(ConsumerLogs, int64(md.NumPending)) //nolint:gosec // G115: a server-reported count

	// The subject is the authority (L1 invariant 8). It is read here and nowhere else, and only
	// through the parser (invariant 4); a refused subject is counted under Unattributed (D4).
	src, err := admission.Parse(msg.Subject(), subjects.KindLogs)
	if err != nil {
		c.reject(msg, src, admission.ReasonInvalidSubject, err)
		return
	}

	// Counts and sizes are bound on their own lines and only the ints are ever logged: no log
	// content may reach an operational log (MVP_DESIGN.md §6.6, no-log-content-in-logs).
	size := len(msg.Data())
	var b messagingv1.LogBatch
	if err := proto.Unmarshal(msg.Data(), &b); err != nil {
		c.log.Error("undecodable log batch terminated",
			slog.String("stream", StreamLogs), slog.String("consumer", ConsumerLogs),
			slog.Uint64("stream_seq", md.Sequence.Stream), slog.Int("bytes", size),
			slog.Any("error", fmt.Errorf("%w: %w", ErrUndecodableBatch, err)))
		c.term(msg)
		return
	}
	if reason, err := admission.MatchLogBatch(src, &b); err != nil {
		c.reject(msg, src, reason, err) // Termed even while shutting down, like the undecodable branch
		return
	}
	switch reason, err := admission.CheckRegistered(ctx, c.cfg.Membership, src); {
	case reason != "":
		c.ackUnregistered(msg, src, err) // Acked even while shutting down (D1, D2)
		return
	case err != nil:
		c.log.Warn("host registry check failed, left unsettled",
			slog.String("consumer", ConsumerLogs), logging.HostID(src.HostID),
			slog.Uint64("num_delivered", md.NumDelivered), slog.Any("error", err))
		return // redelivers after AckWait, uncounted (D4)
	}
	if ctx.Err() != nil {
		return // shutting down: leave it unacked and un-naked; it redelivers after AckWait (D4)
	}

	count := len(b.GetEntries())
	hl.dispatch(ctx, msg, md, src, func(ctx context.Context) error { return c.cfg.Handler(ctx, src, &b, md) },
		"log batch", logging.BatchID(b.GetBatchId()), logging.HostID(src.HostID),
		logging.ContainerID(src.ContainerID), slog.Int("entry_count", count),
		slog.Uint64("num_delivered", md.NumDelivered))
}

// reject is the only place an identity rejection is settled (L1-M1-B02 D2): counted under the
// subject's host and reason, then exactly one Term. Never Nak, NakWithDelay, Ack or InProgress.
// An unregistered host is not an identity rejection; it goes through ackUnregistered.
func (c *LogsConsumer) reject(msg natsjs.Msg, src subjects.Telemetry, reason admission.Reason, err error) {
	c.cfg.Rejections.Reject(src, reason, err)
	c.term(msg)
}

// ackUnregistered settles verified telemetry from a host the registry does not hold
// (L1-M1-B03 D1, scope §3.4.6): counted under the subject's host, then exactly one Ack. It is
// the only Ack of a message no handler saw; identity rejections go through reject (Term).
func (c *LogsConsumer) ackUnregistered(msg natsjs.Msg, src subjects.Telemetry, err error) {
	c.cfg.Rejections.Reject(src, admission.ReasonUnregisteredHost, err)
	if err := msg.Ack(); err != nil {
		c.log.Warn("jetstream ack failed", slog.String("consumer", ConsumerLogs), slog.Any("error", err))
	}
}

// term ends a message's redelivery. MaxDeliver is bounded by BACKEND_JETSTREAM_MAX_DELIVER, and a
// nak still costs a delivery: terminating the failure classes that can never succeed keeps a
// poison payload from occupying the durable for every one of them (R2).
func (c *LogsConsumer) term(msg natsjs.Msg) {
	if err := msg.Term(); err != nil {
		c.log.Warn("jetstream term failed", slog.String("consumer", ConsumerLogs), slog.Any("error", err))
	}
}

// refreshPending is the one goroutine this package owns. It reports immediately and then on
// every tick, because a restart against a backlog has a real NumPending long before the first
// message carries one in its metadata.
func (c *LogsConsumer) refreshPending(ctx context.Context, cons natsjs.Consumer) {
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
				slog.String("consumer", ConsumerLogs), slog.Any("error", err))
		default:
			c.cfg.Pending.Report(ConsumerLogs, int64(info.NumPending)) //nolint:gosec // G115: a server-reported count
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
