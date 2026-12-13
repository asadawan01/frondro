package centrifugo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/packages/logging"
)

// The host_status publisher (spec L1-M2-B06 D1–D4, D14). It owns one goroutine that drains the
// host status tracker's coalescing Feed and publishes one host_status envelope per drained
// transition to events:<host_id>. It lives here, not in internal/agents: agents must never
// import centrifugo, which imports jetstream, so the heartbeat path stays one hop from nothing
// durable (invariant 6, D4).
//
// Invariant 5 — the only backlog is the Feed itself, at most one pending transition per host, and
// each publish is one attempt bounded by HostStatusPublishTimeout. There is no retry queue: a
// failed publish is dropped, counted by the client and logged at most once per host per minute,
// and recovery is the host's next transition or the browser's REST reconcile (D2).
//
// Invariant 9 — one goroutine serves every host. A drain round holds at most one entry per host,
// and a failing or hung host costs at most one bounded attempt in it, so it cannot end the round
// or keep another host's envelope from publishing (D14).

// The host_status publish budget (D2, D3): one attempt of one second. There is no ack to sit
// inside, and a retry after a timeout could duplicate an envelope Centrifugo already accepted.
const (
	HostStatusPublishAttempts = 1
	HostStatusPublishTimeout  = time.Second
)

const (
	hostStatusLogWindow  = time.Minute // "once per host per minute, with counts" (L1_DESIGN.md §6.6)
	hostStatusLogMaxKeys = 1024        // beyond it new hosts share one key, as the agents limiter does
)

// HostTransitions is the consumer-side view of *agents.Feed.
type HostTransitions interface {
	Ready() <-chan struct{}
	Drain() []agents.Transition
}

// AgentRecords is the consumer-side view of *agents.Registry.
type AgentRecords interface {
	Get(hostID string) (agents.Liveness, bool)
}

// HostStatusPublisherConfig configures NewHostStatusPublisher.
type HostStatusPublisherConfig struct {
	Client  *Client          // required; PublishAttempts must be HostStatusPublishAttempts (D3)
	Feed    HostTransitions  // required
	Records AgentRecords     // required
	Logger  *slog.Logger     // nil discards
	Now     func() time.Time // nil → time.Now; the failure-line limiter's clock only
}

// HostStatusPublisher publishes host_status envelopes. Start and Stop are safe for concurrent use.
type HostStatusPublisher struct {
	client  *Client
	feed    HostTransitions
	records AgentRecords
	log     *slog.Logger
	now     func() time.Time

	life    sync.Mutex // Start and Stop only
	started bool
	stopped bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewHostStatusPublisher validates cfg. It starts no goroutine and performs no I/O. A nil
// collaborator is refused rather than rendered as a healthy-looking unknown (D13), and so is a
// client on any budget but one attempt, so the ack-bounded log client cannot be wired in (D3).
func NewHostStatusPublisher(cfg HostStatusPublisherConfig) (*HostStatusPublisher, error) {
	switch {
	case cfg.Client == nil:
		return nil, errors.New("centrifugo: host status publisher needs a client")
	case cfg.Feed == nil:
		return nil, errors.New("centrifugo: host status publisher needs a transition feed")
	case cfg.Records == nil:
		return nil, errors.New("centrifugo: host status publisher needs the agent records")
	case cfg.Client.PublishAttempts != HostStatusPublishAttempts:
		return nil, fmt.Errorf("centrifugo: host status publisher needs a client of %d publish attempt, got %d",
			HostStatusPublishAttempts, cfg.Client.PublishAttempts)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &HostStatusPublisher{client: cfg.Client, feed: cfg.Feed, records: cfg.Records, log: log, now: now}, nil
}

// Start launches the loop. It runs until Stop, not until ctx ends, so main's shutdown order
// decides when it stops. A second Start, or a Start after Stop, errors.
func (p *HostStatusPublisher) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.life.Lock()
	defer p.life.Unlock()
	switch {
	case p.stopped:
		return errors.New("centrifugo: host status publisher already stopped")
	case p.started:
		return errors.New("centrifugo: host status publisher already started")
	}
	base, cancel := context.WithCancel(context.WithoutCancel(ctx))
	p.started, p.cancel = true, cancel
	p.wg.Add(1)
	go p.run(base)
	p.log.Info("host status publisher started")
	return nil
}

// Stop cancels any in-flight publish, publishes nothing still pending, and waits for the loop. It
// is idempotent and bounded by ctx.
func (p *HostStatusPublisher) Stop(ctx context.Context) error {
	p.life.Lock()
	if p.stopped {
		p.life.Unlock()
		return nil
	}
	p.stopped = true
	cancel := p.cancel
	p.life.Unlock()
	if cancel == nil {
		return nil // never started
	}
	cancel()
	joined := make(chan struct{})
	go func() { p.wg.Wait(); close(joined) }()
	select {
	case <-joined:
		p.log.Info("host status publisher stopped")
		return nil
	case <-ctx.Done():
		return fmt.Errorf("centrifugo: host status publisher stop: %w", ctx.Err())
	}
}

// run is the owned goroutine. Ready's token is taken before Drain, so a push that lands after a
// drain re-arms it and the next pass picks it up; a spurious wake drains nothing and publishes
// nothing (D1).
func (p *HostStatusPublisher) run(base context.Context) {
	defer p.wg.Done()
	limiter := failureLimiter{} // goroutine-local: no lock, and no line is ever logged under one
	for {
		select {
		case <-base.Done():
			return
		case <-p.feed.Ready():
			for _, tr := range p.feed.Drain() { // sorted by HostID, at most one per host
				if base.Err() != nil {
					return
				}
				p.publish(base, tr, limiter)
			}
		}
	}
}

// publish makes the one attempt for tr. The channel and hostId come from the tracker's host id,
// never from the record (invariant 8, D8). Log lines carry ids and enums only.
func (p *HostStatusPublisher) publish(ctx context.Context, tr agents.Transition, limiter failureLimiter) {
	if tr.HostID == "" { // unreachable through the tracker; never land a payload in a malformed channel
		p.log.Warn("host status not publishable, dropped", logging.HostID(tr.HostID), slog.String("status", string(tr.To.Status)))
		return
	}
	rec, seen := p.records.Get(tr.HostID)
	err := p.client.Publish(ctx, EventsChannel(tr.HostID), HostStatusEnvelope(tr.HostID, tr.To, rec, seen))
	if err == nil || ctx.Err() != nil {
		return
	}
	if emit, n := limiter.allow(tr.HostID, p.now()); emit {
		p.log.Warn("host status publish failed", logging.HostID(tr.HostID), slog.String("status", string(tr.To.Status)),
			slog.Uint64("failures", n), slog.Any("error", err))
	}
}

// failureLimiter is the per-host once-a-minute gate for the failure line. Beyond
// hostStatusLogMaxKeys hosts, a new host counts under the shared key "", so it stays bounded
// (invariant 5).
type failureLimiter map[string]*failureCount

type failureCount struct {
	since uint64    // failures since the previous line, inclusive
	last  time.Time // zero until the first line
}

// allow counts one failure for host and reports whether to log it now, with the count since the
// previous line.
func (l failureLimiter) allow(host string, now time.Time) (bool, uint64) {
	c, ok := l[host]
	if !ok && len(l) >= hostStatusLogMaxKeys {
		host = ""
		c, ok = l[host]
	}
	if !ok {
		c = &failureCount{}
		l[host] = c
	}
	c.since++
	if !c.last.IsZero() && now.Sub(c.last) < hostStatusLogWindow {
		return false, 0
	}
	n := c.since
	c.since, c.last = 0, now
	return true, n
}
