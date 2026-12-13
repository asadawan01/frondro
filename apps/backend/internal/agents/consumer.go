package agents

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Pending limits of the heartbeat subscription (invariant 5, D5). Unexported: a bound, not
// configuration. nats.go counts the message whose callback is running, so 256 admits one in
// flight and 255 queued; honest traffic is about 2 msg/s at the 20-host target, and the O(1)
// handler drains a reconnect burst in microseconds. A single message larger than the byte
// bound is always shed; a real heartbeat is about 100 B.
const (
	heartbeatPendingMsgs  = 256
	heartbeatPendingBytes = 256 << 10
)

// Log limiter bounds (D12): once per (host, kind) per window, at most limiterMaxKeys keys.
const (
	limiterWindow  = time.Minute
	limiterMaxKeys = 1024
)

// Config configures NewConsumer. There is no subject, queue group or bound field: the subject
// is subjects.AgentHeartbeatAll, there is no queue group (every replica sees every host), and
// the bound is a constant.
type Config struct {
	Conn       *nats.Conn            // required (D1): main passes natsclient's client.Conn()
	Registry   *Registry             // required
	Rejections *admission.Rejections // required: the process's one shared counter
	Membership admission.Membership  // required: the host registry
	Logger     *slog.Logger          // nil → discard
	Now        func() time.Time      // nil → time.Now; the receive-time seam (D7)

	// OnAccepted (nil → none) is called once per accepted heartbeat, with the subject's host, on
	// the subscription goroutine, after observe and outside the registry lock. It must be O(1)
	// and never block (invariant 9); main passes the host status Tracker's Observe (spec
	// L1-M2-B05 §6.3, D13).
	OnAccepted func(hostID string)
}

// Consumer owns the backend's one plain Core NATS subscription on subjects.AgentHeartbeatAll
// and is the registry's only writer. Construct it with NewConsumer, Start it once, Stop it
// once. It starts no goroutine: handle runs serially on the subscription's nats.go goroutine,
// and so does OnAccepted. The package's one goroutine is the status Tracker's (status.go).
type Consumer struct {
	cfg     Config
	log     *slog.Logger
	now     func() time.Time
	limiter *logLimiter // touched only by handle, on the subscription goroutine: no lock

	mu     sync.Mutex
	sub    *nats.Subscription
	cancel context.CancelFunc
}

// NewConsumer validates cfg. It performs no I/O and opens no subscription.
func NewConsumer(cfg Config) (*Consumer, error) {
	switch {
	case cfg.Conn == nil:
		return nil, errors.New("agents: heartbeat consumer needs a NATS connection")
	case cfg.Registry == nil:
		return nil, errors.New("agents: heartbeat consumer needs an agent registry")
	case cfg.Rejections == nil:
		return nil, errors.New("agents: heartbeat consumer needs a rejection counter")
	case cfg.Membership == nil:
		return nil, errors.New("agents: heartbeat consumer needs a host registry")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Consumer{cfg: cfg, log: log, now: now, limiter: newLogLimiter(limiterMaxKeys)}, nil
}

// Start opens the plain subscription and bounds it (D5). ctx is the root of every handler
// invocation, derived with context.WithoutCancel so a cancelled signal context does not cut a
// handler short; Stop ends it. A subscribe the credentials do not allow fails asynchronously on
// the connection's error handler, not here.
func (c *Consumer) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sub != nil {
		return errors.New("agents: heartbeat consumer already started")
	}
	base, cancel := context.WithCancel(context.WithoutCancel(ctx))

	sub, err := c.cfg.Conn.Subscribe(subjects.AgentHeartbeatAll, func(m *nats.Msg) { c.handle(base, m) })
	if err != nil {
		cancel()
		return fmt.Errorf("agents: subscribe %s: %w", subjects.AgentHeartbeatAll, err)
	}
	if err := sub.SetPendingLimits(heartbeatPendingMsgs, heartbeatPendingBytes); err != nil {
		_ = sub.Unsubscribe()
		cancel()
		return fmt.Errorf("agents: pending limits %s: %w", subjects.AgentHeartbeatAll, err)
	}
	c.sub, c.cancel = sub, cancel

	c.log.Info("heartbeat subscription started", slog.String("subject", subjects.AgentHeartbeatAll),
		slog.Int("pending_msgs", heartbeatPendingMsgs), slog.Int("pending_bytes", heartbeatPendingBytes))
	return nil
}

// Stop drains the subscription so a heartbeat already in the handler finishes, then ends the
// handler context. It is bounded by ctx and idempotent: a second call is a no-op returning nil.
// The final shed count is logged once; the connection's error handler reports it live.
func (c *Consumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	sub, cancel := c.sub, c.cancel
	c.sub, c.cancel = nil, nil
	c.mu.Unlock()
	if sub == nil {
		return nil
	}
	defer cancel()

	dropped, _ := sub.Dropped() // before Drain: afterwards it errors
	closed := sub.StatusChanged(nats.SubscriptionClosed)
	var err error
	if derr := sub.Drain(); derr != nil {
		err = fmt.Errorf("agents: heartbeat drain: %w", derr)
	} else {
		select {
		case <-closed:
		case <-ctx.Done():
			err = fmt.Errorf("agents: heartbeat subscription did not drain: %w", ctx.Err())
		}
	}
	c.log.Info("heartbeat subscription stopped", slog.Int("dropped", dropped))
	return err
}

// Dropped is the number of heartbeats nats.go shed on this subscription because the pending
// buffer was full (D4). It is 0 before Start and after Stop. There is no /metrics family for
// it: the L1 metric set is closed (L1_SCOPE.md §3.7).
func (c *Consumer) Dropped() int {
	c.mu.Lock()
	sub := c.sub
	c.mu.Unlock()
	if sub == nil {
		return 0
	}
	dropped, err := sub.Dropped()
	if err != nil {
		return 0
	}
	return dropped
}

// handle is the whole per-heartbeat path, in the binding D-94 order: parse, decode, match,
// registry, record. A rejected, undecodable or registry-failed heartbeat never reaches the
// registry, and every count is keyed by the subject's host, never the payload's.
func (c *Consumer) handle(ctx context.Context, m *nats.Msg) {
	recv := c.now() // D7: first line, so queueing inside the handler never ages the receive time
	src, err := admission.Parse(m.Subject, subjects.KindHeartbeat)
	if err != nil {
		c.cfg.Rejections.Reject(src, admission.ReasonInvalidSubject, err) // under Unattributed
		return
	}
	var hb messagingv1.AgentHeartbeat
	if err := proto.Unmarshal(m.Data, &hb); err != nil {
		c.warnLimited(ctx, src.HostID, limitUndecodable, recv, err) // D12: uncounted (X05 H2)
		return
	}
	if reason, err := admission.Match(src, hb.GetHostId(), ""); err != nil {
		c.cfg.Rejections.Reject(src, reason, err)
		return
	}
	switch reason, err := admission.CheckRegistered(ctx, c.cfg.Membership, src); {
	case reason != "":
		c.cfg.Rejections.Reject(src, reason, err) // unregistered_host
		return
	case err != nil:
		c.warnLimited(ctx, src.HostID, limitRegistryError, recv, err) // D12: uncounted (B03 D4)
		return
	}
	obs := c.cfg.Registry.observe(src.HostID, &hb, recv)
	if c.cfg.OnAccepted != nil {
		c.cfg.OnAccepted(src.HostID) // after the record is updated, outside its lock (L1-M2-B05 D13)
	}
	c.logLiveness(ctx, obs, recv) // D11: after the registry lock is released
}

// logLiveness writes the two liveness lines (D11). Every value comes from the clamped record.
// There is no line per heartbeat.
func (c *Consumer) logLiveness(ctx context.Context, obs observation, now time.Time) {
	rec := obs.rec
	switch {
	case obs.first:
		attrs := []slog.Attr{
			logging.HostID(rec.HostID), logging.AgentID(rec.AgentID), logging.AgentSessionID(rec.SessionID),
			slog.String("agent_version", rec.AgentVersion), slog.String("docker_connectivity", rec.Docker.String()),
		}
		if rec.ClockOffsetKnown {
			attrs = append(attrs, slog.Int64("clock_offset_ms", rec.ClockOffset.Milliseconds()))
		}
		c.log.LogAttrs(ctx, slog.LevelInfo, "agent heartbeat first seen", attrs...)
	case obs.sessionChanged:
		emit, n, _ := c.limiter.allow(rec.HostID, limitSessionChange, now)
		if !emit {
			return
		}
		c.log.LogAttrs(ctx, slog.LevelInfo, "agent session changed",
			logging.HostID(rec.HostID), logging.AgentID(rec.AgentID), logging.AgentSessionID(rec.SessionID),
			slog.String("previous_agent_session_id", obs.prevSession), slog.String("agent_version", rec.AgentVersion),
			slog.Uint64("session_changes", n))
	}
}

// warnLimited logs an uncounted drop at most once per host per window, with the number of
// drops since the previous line, inclusive (D12).
func (c *Consumer) warnLimited(ctx context.Context, hostID string, kind limitKind, now time.Time, err error) {
	emit, n, key := c.limiter.allow(hostID, kind, now)
	if !emit {
		return
	}
	if key != hostID {
		err = fmt.Errorf("%w (host %s beyond the %d-key log limiter bound)", err, hostID, limiterMaxKeys)
	}
	switch kind {
	case limitUndecodable:
		c.log.LogAttrs(ctx, slog.LevelWarn, "heartbeat undecodable, dropped",
			logging.HostID(key), slog.Uint64("undecodable", n), slog.Any("error", err))
	case limitRegistryError:
		c.log.LogAttrs(ctx, slog.LevelWarn, "heartbeat host registry check failed, dropped",
			logging.HostID(key), slog.Uint64("registry_errors", n), slog.Any("error", err))
	}
}

// limitKind is what a log limiter key counts.
type limitKind uint8

const (
	limitUndecodable limitKind = iota
	limitRegistryError
	limitSessionChange
	limitStatusChange // the tracker's own limiter: "host status changed" (spec L1-M2-B05 D15)
	limitHostList     // the tracker's own limiter: a failed ListHostIDs, under admission.Unattributed
)

type limitKey struct {
	host string
	kind limitKind
}

type limitState struct {
	since uint64    // events since the previous line, inclusive
	last  time.Time // zero until the first line
}

// logLimiter is the per-(host, kind) once-per-window gate (D12). It is not safe for concurrent
// use; the consumer touches its own only on the subscription goroutine, and the tracker's own is
// guarded by Tracker.mu (spec L1-M2-B05 D15). Beyond maxKeys keys, a new
// host falls back to admission.Unattributed, so its state stays bounded (invariant 5).
type logLimiter struct {
	maxKeys int
	keys    map[limitKey]*limitState
}

func newLogLimiter(maxKeys int) *logLimiter {
	return &logLimiter{maxKeys: maxKeys, keys: map[limitKey]*limitState{}}
}

// allow counts one event and reports whether to log it now, the count since the previous
// line (inclusive), and the host the event was counted under.
func (l *logLimiter) allow(host string, kind limitKind, now time.Time) (bool, uint64, string) {
	k := limitKey{host, kind}
	st, ok := l.keys[k]
	if !ok && host != admission.Unattributed && len(l.keys) >= l.maxKeys {
		k.host = admission.Unattributed
		st, ok = l.keys[k]
	}
	if !ok {
		st = &limitState{}
		l.keys[k] = st
	}
	st.since++
	if !st.last.IsZero() && now.Sub(st.last) < limiterWindow {
		return false, 0, k.host
	}
	n := st.since
	st.since, st.last = 0, now
	return true, n, k.host
}
