package natsclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/lanes"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the backend's live half of invariant 6 — the transport split is never merged
// (MVP_DESIGN.md §2 :79, which names this exact file against apps/backend/internal/jetstream).
// The same process runs logs through a durable, acked, duplicate-suppressed pipeline and stats
// through this one: a plain Core NATS queue subscription with no durable, no ack, no dedupe
// cache and no replay. Mechanically that means this file, and this package, name nothing from
// internal/jetstream and import it nowhere (spec MVP-M3-B12 D12) — the package's only
// dependencies are the generated protos, packages/subjects, packages/logging, nats.go,
// internal/admission, which itself imports no transport package (spec L1-M1-B02 D8), and
// internal/lanes, which imports no internal package (spec L1-M2-B09 D1).
//
// L1 invariant 8 — the subject names the host (spec L1-M1-B02 D1, D2). handle parses the
// subject through admission.Parse and compares the sample's host_id and container_id with it
// before the handler runs. A rejection is counted and dropped: no reply, no retry, and the
// handler never sees it. The handler receives the verified identity as src and builds the
// browser channel from it (D3). After the match, admission.CheckRegistered drops and counts a
// sample from a host the registry does not hold as unregistered_host; a registry failure drops
// it uncounted (spec L1-M1-B03 D1, D2, D4).
//
// D6, amended by L1-M2-B10 D1 (D-58) — no durable, ack, retry or dedupe; the only goroutines
// are the subscription's owned, bounded host lanes (L1 invariants 5 and 9). The nats.go
// callback runs admission, then hands each admitted sample to its host's lane without
// blocking (B10 D3). A full lane drops the newcomer and counts it against that host as
// admission.ReasonStatsShed (B10 D6, D7), so one chatty host sheds only its own samples. The
// pending buffer in front of the callback is sized from the lanes (B10 D5) and sheds only if
// admission itself falls behind: nats.go then drops the newest and latches one ErrSlowConsumer
// into client.go's ErrorHandler, unattributed (B10 R1). A newer sample supersedes an older one
// (ARCHITECTURE.md:609, :1193, :2522), so nothing is retried, requeued or replayed.
//
// D12 — the Centrifugo side of the join is centrifugo.NewStatsHandler, which returns a
// SampleHandler; main.go joins the two. The import direction is what keeps the guard total.

// QueueGroupStats is the Core NATS queue group every backend replica joins for
// obs.telemetry.stats.> (subjects.TelemetryStatsAll), so each sample is handled exactly once
// across replicas (ARCHITECTURE.md:1798, MVP_SCOPE.md:271; spec MVP-M3-B12 D3). It is the Core
// NATS counterpart of jetstream.ConsumerLogs and is a constant, not configuration: the group is
// a plain wire string with no server-side validation, so a replica that joined a misspelled
// group would silently form a second group and double-publish every sample. A future durable
// metrics pipeline (ARCHITECTURE.md:609) gets its own group, never this one.
const QueueGroupStats = "backend-realtime-stats"

// Per-lane bounds (invariant 5; spec L1-M2-B10 D4, D5). Unexported, not configuration. Each host
// lane holds statsLaneDepth samples queued behind one in flight, so a host's worst-case
// staleness is about nine publish timeouts whatever its arrival rate. The subscription's own
// pending limits are HostLanes times these, so the shared buffer is never the first to shed.
const (
	statsLaneDepth        = 8       // queued samples per host lane, behind one in flight
	statsLanePendingBytes = 1 << 20 // one lane's share of the subscription's byte bound
)

// ErrNoSampleHandler is returned by NewStatsSubscriber when StatsConfig.Handler is nil.
var ErrNoSampleHandler = errors.New("natsclient: stats subscriber needs a sample handler")

// SampleHandler consumes one decoded sample. It runs on the subscription's lane for src's host:
// serial per host, parallel across lanes (spec L1-M2-B10 D1, D11), so it must be safe for
// concurrent use. A returned error is logged and the sample is discarded, never retried and
// never queued (ARCHITECTURE.md:609, :2522). ctx ends when Stop begins. src is the subject's
// verified identity, and the sample's own ids already equal it (L1-M1-B02 D3).
type SampleHandler func(ctx context.Context, src subjects.Telemetry, s *messagingv1.ContainerStats) error

// StatsConfig configures NewStatsSubscriber. There is no subject and no queue group field: both
// are constants (invariant 4, D3), and the per-lane bound is a constant too (spec L1-M2-B10 D4).
type StatsConfig struct {
	Handler    SampleHandler         // required
	Rejections *admission.Rejections // required (L1-M1-B02 D1): shared with the two durables
	Membership admission.Membership  // required (L1-M1-B03 D3): the host registry
	HostLanes  int                   // required, ≥ 1 (config.HostLanes; spec L1-M2-B10 D10)
	Logger     *slog.Logger          // nil → discard
}

// StatsSubscriber owns the backend's one Core NATS queue subscription on
// subjects.TelemetryStatsAll and the host lanes behind it. Construct it with NewStatsSubscriber,
// Start it once, Stop it once.
type StatsSubscriber struct {
	c   *Client
	cfg StatsConfig
	log *slog.Logger

	mu     sync.Mutex
	sub    *nats.Subscription
	set    *lanes.Set // this subscription's own lanes, never the durables' (spec L1-M2-B10 D2)
	cancel context.CancelFunc
}

// NewStatsSubscriber validates the configuration. It performs no I/O and opens no subscription.
func NewStatsSubscriber(c *Client, cfg StatsConfig) (*StatsSubscriber, error) {
	if c == nil {
		return nil, errors.New("natsclient: stats subscriber needs a client")
	}
	if cfg.Handler == nil {
		return nil, ErrNoSampleHandler
	}
	if cfg.Rejections == nil {
		return nil, errors.New("natsclient: stats subscriber needs a rejection counter")
	}
	if cfg.Membership == nil {
		return nil, errors.New("natsclient: stats subscriber needs a host registry")
	}
	if cfg.HostLanes < 1 {
		// Required, with no default here: the range is config's to check (spec L1-M2-B10 D10).
		return nil, fmt.Errorf("natsclient: stats subscriber needs at least one host lane, got %d", cfg.HostLanes)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &StatsSubscriber{c: c, cfg: cfg, log: log}, nil
}

// Start starts the host lanes, then opens the queue subscription and bounds it. The lanes come
// first because the callback can fire as soon as the subscribe is sent. ctx is the root of every
// handler invocation, derived with context.WithoutCancel so a cancelled signal context does not
// abandon a publish before Stop runs; Stop ends it. A subscribe the credentials do not allow
// fails asynchronously on the connection's error handler, not here.
func (s *StatsSubscriber) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sub != nil {
		return errors.New("natsclient: stats subscriber already started")
	}
	set, err := lanes.New(s.cfg.HostLanes, statsLaneDepth)
	if err != nil {
		return fmt.Errorf("natsclient: stats lanes: %w", err)
	}
	base, cancel := context.WithCancel(context.WithoutCancel(ctx))
	abort := func() { cancel(); set.Close() } // queued samples are discarded, as in Stop (D9)

	sub, err := s.c.Conn().QueueSubscribe(subjects.TelemetryStatsAll, QueueGroupStats,
		func(m *nats.Msg) { s.handle(base, set, m) })
	if err != nil {
		abort()
		return fmt.Errorf("natsclient: queue subscribe %s: %w", subjects.TelemetryStatsAll, err)
	}
	pendingMsgs, pendingBytes := s.cfg.HostLanes*statsLaneDepth, s.cfg.HostLanes*statsLanePendingBytes
	if err := sub.SetPendingLimits(pendingMsgs, pendingBytes); err != nil {
		_ = sub.Unsubscribe()
		abort()
		return fmt.Errorf("natsclient: pending limits %s: %w", subjects.TelemetryStatsAll, err)
	}
	s.sub, s.set, s.cancel = sub, set, cancel

	s.log.Info("stats subscription started",
		slog.String("subject", subjects.TelemetryStatsAll), slog.String("queue_group", QueueGroupStats),
		slog.Int("host_lanes", s.cfg.HostLanes), slog.Int("lane_depth", statsLaneDepth),
		slog.Int("pending_msgs", pendingMsgs), slog.Int("pending_bytes", pendingBytes))
	return nil
}

// Stop discards, then joins (spec L1-M2-B10 D9). It drains the subscription so no callback runs
// afterwards, ends the handler context, closes the lanes and waits for their goroutines. A
// queued sample is discarded unpublished and uncounted — a shed path has nothing worth waiting
// for, and a newer sample supersedes it — and the in-flight handler sees its ctx cancelled.
// It is bounded by ctx and idempotent: a second call is a no-op returning nil.
func (s *StatsSubscriber) Stop(ctx context.Context) error {
	s.mu.Lock()
	sub, set, cancel := s.sub, s.set, s.cancel
	s.sub, s.set, s.cancel = nil, nil, nil
	s.mu.Unlock()
	if sub == nil {
		return nil
	}

	dropped, _ := sub.Dropped()
	closed := sub.StatusChanged(nats.SubscriptionClosed)
	var err error
	if derr := sub.Drain(); derr != nil {
		err = fmt.Errorf("natsclient: stats drain: %w", derr)
	} else {
		select {
		case <-closed:
		case <-ctx.Done():
			err = fmt.Errorf("natsclient: stats subscription did not drain: %w", ctx.Err())
		}
	}
	cancel()
	set.Close()
	select {
	case <-set.Done():
	case <-ctx.Done():
		if err == nil {
			err = fmt.Errorf("natsclient: stats lanes did not stop: %w", ctx.Err())
		}
	}
	// The final unattributed shed count, logged once (D5): the per-episode ErrSlowConsumer
	// warning already reports it live from the connection's error handler.
	s.log.Info("stats subscription stopped",
		slog.String("queue_group", QueueGroupStats), slog.Int("dropped", dropped))
	return err
}

// Dropped is the number of samples nats.go shed on this subscription's shared pending buffer,
// ahead of the host lanes, because admission could not keep up (D5, D6; spec L1-M2-B10 D10).
// Those drops are unattributed; a full host lane is counted per host in Rejections as
// admission.ReasonStatsShed instead. It is 0 before Start and after Stop; the live counter is
// also logged by the connection's async error handler once per slow-consumer episode.
func (s *StatsSubscriber) Dropped() int {
	s.mu.Lock()
	sub := s.sub
	s.mu.Unlock()
	if sub == nil {
		return 0
	}
	dropped, err := sub.Dropped()
	if err != nil {
		return 0
	}
	return dropped
}

// handle is the whole per-sample path (L1-M1-B02 §6.4, L1-M1-B03 §6.3): parse, decode, match,
// registry, then hand to the host's lane (spec L1-M2-B10 D3). It runs on the subscription's
// nats.go goroutine and never blocks, so a rejection never occupies a lane and one host's slow
// publish never delays another host's admission.
func (s *StatsSubscriber) handle(ctx context.Context, set *lanes.Set, m *nats.Msg) {
	// The subject is the authority (L1 invariant 8), read only through the parser (invariant 4).
	// Every rejection is counted and dropped: no reply, no retry, the handler never called.
	src, err := admission.Parse(m.Subject, subjects.KindStats)
	if err != nil {
		s.cfg.Rejections.Reject(src, admission.ReasonInvalidSubject, err)
		return
	}
	var sample messagingv1.ContainerStats // one per message, owned by its lane job
	if err := proto.Unmarshal(m.Data, &sample); err != nil {
		// D10 — undecodable is terminal: there is no ack to withhold and no redelivery to ask
		// for. One line, no publish, and the next sample is unaffected.
		s.log.Warn("stats sample undecodable, dropped", logging.HostID(src.HostID), slog.Any("error", err))
		return
	}
	if reason, err := admission.Match(src, sample.GetHostId(), sample.GetContainerId()); err != nil {
		s.cfg.Rejections.Reject(src, reason, err)
		return
	}
	switch reason, err := admission.CheckRegistered(ctx, s.cfg.Membership, src); {
	case reason != "":
		s.cfg.Rejections.Reject(src, reason, err) // dropped (D1)
		return
	case err != nil:
		s.log.Warn("stats sample host registry check failed, dropped", logging.HostID(src.HostID), slog.Any("error", err))
		return // uncounted (D4)
	}
	lane, err := set.Submit(src.HostID, func() {
		if ctx.Err() != nil {
			return // Stop has begun: discarded, unpublished and uncounted (B10 D9)
		}
		if err := s.cfg.Handler(ctx, src, &sample); err != nil {
			s.log.Warn("stats sample not published, dropped",
				logging.HostID(src.HostID), logging.ContainerID(src.ContainerID), slog.Any("error", err))
		}
	})
	switch {
	case errors.Is(err, lanes.ErrFull):
		// Drop-newest: no retry, no requeue, counted against the host that lost it (B10 D6–D8).
		s.cfg.Rejections.Reject(src, admission.ReasonStatsShed, fmt.Errorf("%w (lane %d)", err, lane))
	case errors.Is(err, lanes.ErrClosed):
		// Stop closed the lanes: uncounted (B10 D9).
	}
}
