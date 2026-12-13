package agents

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// Host status (L1_SCOPE.md §3.4.2; spec L1-M2-B05). The Tracker derives every registered host's
// status from the registry's newest record on a statusTick timer and on every accepted heartbeat
// (Observe, the consumer's OnAccepted hook), sets host_status and active_agent_heartbeats, and
// hands transitions to coalescing Feeds. It owns this package's one goroutine (D12).
//
// Lock order is Tracker.mu → Registry.mu → Feed.mu; observe never takes Tracker.mu, so the
// evaluation that runs last reads the newest record (D13). No log line is written under a lock.

const (
	statusTick  = time.Second // D10: offline lands ≤ OFFLINE_AFTER + 1 s after the last heartbeat; not configuration
	maxFeeds    = 4           // invariant 5: B06 and B07 need one each
	listTimeout = time.Second // the bound on each ListHostIDs call
)

// Status is a host's derived status (design §6.4).
type Status string

// The four statuses.
const (
	StatusUnknown  Status = "unknown"
	StatusOnline   Status = "online"
	StatusDegraded Status = "degraded"
	StatusOffline  Status = "offline"
)

// Statuses returns the four statuses in declaration order.
func Statuses() []Status {
	return []Status{StatusUnknown, StatusOnline, StatusDegraded, StatusOffline}
}

// Reason is one condition behind a degraded or offline status: a closed set (L1_SCOPE.md §3.2.3).
type Reason string

// The six reasons, in canonical order (D6).
const (
	ReasonHeartbeatLate     Reason = "heartbeat_late"
	ReasonHeartbeatExpired  Reason = "heartbeat_expired"
	ReasonDockerUnreachable Reason = "docker_unreachable"
	ReasonDuplicateAgent    Reason = "duplicate_agent"
	ReasonClockSkew         Reason = "clock_skew"
	ReasonPublishErrors     Reason = "publish_errors"
)

// Reasons returns the six reasons in canonical order (D6).
func Reasons() []Reason {
	return []Reason{ReasonHeartbeatLate, ReasonHeartbeatExpired, ReasonDockerUnreachable, ReasonDuplicateAgent,
		ReasonClockSkew, ReasonPublishErrors}
}

// State is one host's derived status. Reasons are in canonical order, nil for unknown and online.
type State struct {
	Status  Status
	Reasons []Reason
}

// Equal reports whether s and o have the same status and reasons: a change of either is a
// transition (D6).
func (s State) Equal(o State) bool { return s.Status == o.Status && slices.Equal(s.Reasons, o.Reasons) }

// Fresh reports a host seen within STALE_AFTER: neither unknown nor offline, and not late (D4).
func (s State) Fresh() bool {
	return (s.Status == StatusOnline || s.Status == StatusDegraded) && !slices.Contains(s.Reasons, ReasonHeartbeatLate)
}

// Thresholds are the three §5.1 durations Derive judges against.
type Thresholds struct{ StaleAfter, OfflineAfter, ClockSkewWarn time.Duration }

// Derive is the whole L1_SCOPE.md §3.4.2 table as a pure function of one record and the clock.
// seen=false (no record) is unknown at any age (D2). Age is now − ReceivedAt on the monotonic
// reading, clamped at 0 (D9).
func Derive(rec Liveness, seen bool, now time.Time, th Thresholds) State {
	if !seen {
		return State{Status: StatusUnknown}
	}
	age := max(now.Sub(rec.ReceivedAt), 0)
	if age >= th.OfflineAfter {
		return State{Status: StatusOffline, Reasons: []Reason{ReasonHeartbeatExpired}} // D6: nothing else
	}
	var rs []Reason
	if age >= th.StaleAfter {
		rs = append(rs, ReasonHeartbeatLate)
	}
	if rec.Docker != messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_CONNECTED { // D7: UNSPECIFIED included
		rs = append(rs, ReasonDockerUnreachable)
	}
	if duplicateAgent(rec.Sessions, now, th.OfflineAfter) {
		rs = append(rs, ReasonDuplicateAgent)
	}
	if rec.ClockOffsetKnown && (rec.ClockOffset > th.ClockSkewWarn || rec.ClockOffset < -th.ClockSkewWarn) { // D8
		rs = append(rs, ReasonClockSkew)
	}
	if publishErrorsRising(rec.Sessions, now, th.OfflineAfter) {
		rs = append(rs, ReasonPublishErrors)
	}
	if len(rs) == 0 {
		return State{Status: StatusOnline}
	}
	return State{Status: StatusDegraded, Reasons: rs}
}

// duplicateAgent is D3: two sessions both heard within the offline window whose receive windows
// overlap strictly. A restart's sessions are consecutive, so they never overlap; ≤ 4 sessions
// make the pair scan O(1).
func duplicateAgent(sessions []Session, now time.Time, window time.Duration) bool {
	for i, a := range sessions {
		if now.Sub(a.LastReceivedAt) >= window {
			continue
		}
		for _, b := range sessions[i+1:] {
			if now.Sub(b.LastReceivedAt) < window &&
				a.FirstReceivedAt.Before(b.LastReceivedAt) && b.FirstReceivedAt.Before(a.LastReceivedAt) {
				return true
			}
		}
	}
	return false
}

// publishErrorsRising is D5: some session's total rose less than one offline window ago.
func publishErrorsRising(sessions []Session, now time.Time, window time.Duration) bool {
	return slices.ContainsFunc(sessions, func(s Session) bool {
		return !s.PublishErrorsRoseAt.IsZero() && now.Sub(s.PublishErrorsRoseAt) < window
	})
}

// Transition is one change of a host's (status, reasons) pair.
type Transition struct {
	HostID   string
	From, To State
	At       time.Time // the tracker's clock when To was derived
}

// HostLister enumerates registered host ids; main's registryHosts satisfies it.
type HostLister interface {
	ListHostIDs(ctx context.Context) ([]string, error)
}

// TrackerConfig configures NewTracker.
type TrackerConfig struct {
	Registry              *Registry         // required
	Hosts                 HostLister        // required; re-read on every tick, so the host reload's swap reaches it (L1-M3-B14)
	Thresholds            Thresholds        // required: all > 0 and OfflineAfter > StaleAfter
	ActiveAgentHeartbeats *metrics.Gauge    // required
	HostStatus            *metrics.GaugeVec // required: {host_id, status}
	Logger                *slog.Logger      // nil → discard
	Now                   func() time.Time  // nil → time.Now
	Tick                  <-chan time.Time  // nil → a statusTick ticker the loop owns and stops
}

// Tracker holds every tracked host's derived status. Safe for concurrent use.
type Tracker struct {
	reg    *Registry
	hosts  HostLister
	th     Thresholds
	active *metrics.Gauge
	status *metrics.GaugeVec
	log    *slog.Logger
	now    func() time.Time
	tickIn <-chan time.Time

	mu      sync.Mutex
	states  map[string]State // bounded by registered hosts (invariant 5)
	feeds   []*Feed
	limiter *logLimiter // guarded by mu

	life     sync.Mutex // Start and Stop only
	started  bool
	stopped  bool
	cancel   context.CancelFunc
	stopTick func()
	wg       sync.WaitGroup
}

// NewTracker validates cfg. It starts no goroutine and performs no I/O.
func NewTracker(cfg TrackerConfig) (*Tracker, error) {
	th := cfg.Thresholds
	switch {
	case cfg.Registry == nil:
		return nil, errors.New("agents: host status tracker needs an agent registry")
	case cfg.Hosts == nil:
		return nil, errors.New("agents: host status tracker needs a host lister")
	case cfg.ActiveAgentHeartbeats == nil || cfg.HostStatus == nil:
		return nil, errors.New("agents: host status tracker needs the active_agent_heartbeats and host_status handles")
	case th.StaleAfter <= 0 || th.OfflineAfter <= 0 || th.ClockSkewWarn <= 0:
		return nil, fmt.Errorf("agents: host status thresholds must be positive, got %+v", th)
	case th.OfflineAfter <= th.StaleAfter:
		return nil, fmt.Errorf("agents: offline after %v is not above stale after %v", th.OfflineAfter, th.StaleAfter)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Tracker{reg: cfg.Registry, hosts: cfg.Hosts, th: th, active: cfg.ActiveAgentHeartbeats,
		status: cfg.HostStatus, log: log, now: now, tickIn: cfg.Tick,
		states: map[string]State{}, limiter: newLogLimiter(limiterMaxKeys)}, nil
}

// Start runs one pass synchronously, so every listed host has its four series before it
// returns, then launches the loop. The loop runs until Stop, not until ctx ends, so main's
// shutdown order decides when it stops. A second Start, or a Start after Stop, errors.
func (t *Tracker) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.life.Lock()
	defer t.life.Unlock()
	switch {
	case t.stopped:
		return errors.New("agents: host status tracker already stopped")
	case t.started:
		return errors.New("agents: host status tracker already started")
	}
	base, cancel := context.WithCancel(context.WithoutCancel(ctx))
	t.pass(base)
	tick := t.tickIn
	if tick == nil {
		ticker := time.NewTicker(statusTick)
		tick, t.stopTick = ticker.C, ticker.Stop
	}
	t.started, t.cancel = true, cancel
	t.wg.Add(1)
	go t.run(base, tick)
	t.log.Info("host status tracker started", slog.String("tick", statusTick.String()))
	return nil
}

// Stop ends the loop and waits for it. It is idempotent and bounded by ctx.
func (t *Tracker) Stop(ctx context.Context) error {
	t.life.Lock()
	if t.stopped {
		t.life.Unlock()
		return nil
	}
	t.stopped = true
	cancel, stopTick := t.cancel, t.stopTick
	t.life.Unlock()
	if cancel == nil {
		return nil // never started
	}
	cancel()
	if stopTick != nil {
		stopTick()
	}
	joined := make(chan struct{})
	go func() { t.wg.Wait(); close(joined) }()
	select {
	case <-joined:
		t.log.Info("host status tracker stopped")
		return nil
	case <-ctx.Done():
		return fmt.Errorf("agents: host status tracker stop: %w", ctx.Err())
	}
}

// run is the owned goroutine: one pass per tick, never overlapping.
func (t *Tracker) run(base context.Context, tick <-chan time.Time) {
	defer t.wg.Done()
	for {
		select {
		case <-tick:
			t.pass(base)
		case <-base.Done():
			return
		}
	}
}

// Observe is the consumer's OnAccepted hook: one O(1) evaluation of hostID that never blocks on
// a feed consumer (invariant 9).
func (t *Tracker) Observe(hostID string) { t.evaluate(hostID) }

// Status returns hostID's current state; an untracked host is unknown.
func (t *Tracker) Status(hostID string) State {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.states[hostID]
	if !ok {
		return State{Status: StatusUnknown}
	}
	return State{Status: s.Status, Reasons: slices.Clone(s.Reasons)}
}

// Subscribe returns a new Feed of every later transition. At most maxFeeds exist.
func (t *Tracker) Subscribe() (*Feed, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.feeds) >= maxFeeds {
		return nil, fmt.Errorf("agents: host status tracker has its %d feeds already", maxFeeds)
	}
	f := &Feed{pending: map[string]Transition{}, ready: make(chan struct{}, 1)}
	t.feeds = append(t.feeds, f)
	return f, nil
}

// pass lists the registered hosts and evaluates each under its own lock section, then drops
// tracked hosts the list no longer holds (D14) and deletes their four host_status series, so a
// removed host stops being exported and a re-added one starts again from unknown (spec L1-M3-B14
// D9). On a list error it re-evaluates the hosts already tracked and warns once a minute.
func (t *Tracker) pass(ctx context.Context) {
	lctx, cancel := context.WithTimeout(ctx, listTimeout)
	ids, err := t.hosts.ListHostIDs(lctx)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return // stopping
		}
		t.mu.Lock()
		emit, n, _ := t.limiter.allow(admission.Unattributed, limitHostList, t.now())
		ids = make([]string, 0, len(t.states))
		for id := range t.states {
			ids = append(ids, id)
		}
		t.mu.Unlock()
		if emit {
			t.log.LogAttrs(ctx, slog.LevelWarn, "host status: listing registered hosts failed, re-evaluating tracked hosts",
				slog.Uint64("list_errors", n), slog.Any("error", err))
		}
		for _, id := range ids {
			t.evaluate(id)
		}
		return
	}
	listed := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		listed[id] = struct{}{}
		t.evaluate(id)
	}
	t.mu.Lock()
	for id, s := range t.states {
		if _, ok := listed[id]; ok {
			continue
		}
		if s.Fresh() {
			t.active.Dec()
		}
		delete(t.states, id)
		delete(t.limiter.keys, limitKey{id, limitStatusChange})
		for _, st := range Statuses() { // the vector's lock nests under t.mu, as in evaluate
			t.status.Delete(id, string(st))
		}
	}
	t.mu.Unlock()
}

// evaluate re-derives hostID under t.mu, reading the registry and the clock under it (D13). A
// changed state moves the series and the gauge and reaches every feed; the D15 line is logged
// after unlock, at most once per host per minute.
func (t *Tracker) evaluate(hostID string) {
	t.mu.Lock()
	now := t.now()
	rec, seen := t.reg.Get(hostID)
	next := Derive(rec, seen, now, t.th)
	prev, tracked := t.states[hostID]
	if !tracked { // D14: all four series, current = 1
		prev = State{Status: StatusUnknown}
		for _, s := range Statuses() {
			t.status.With(hostID, string(s)).Set(0)
		}
		t.status.With(hostID, string(StatusUnknown)).Set(1)
		t.states[hostID] = prev
	}
	if next.Equal(prev) {
		t.mu.Unlock()
		return
	}
	t.states[hostID] = next
	if prev.Status != next.Status {
		t.status.With(hostID, string(prev.Status)).Set(0)
		t.status.With(hostID, string(next.Status)).Set(1)
	}
	switch {
	case next.Fresh() && !prev.Fresh():
		t.active.Inc()
	case prev.Fresh() && !next.Fresh():
		t.active.Dec()
	}
	tr := Transition{HostID: hostID, From: prev, To: next, At: now}
	for _, f := range t.feeds {
		f.push(tr)
	}
	emit, n, _ := t.limiter.allow(hostID, limitStatusChange, now)
	t.mu.Unlock()

	if emit {
		reasons := make([]string, 0, len(next.Reasons))
		for _, r := range next.Reasons {
			reasons = append(reasons, string(r))
		}
		t.log.Info("host status changed", logging.HostID(hostID), logging.AgentSessionID(rec.SessionID),
			slog.String("from", string(prev.Status)), slog.String("to", string(next.Status)),
			slog.Any("reasons", reasons), slog.Uint64("transitions", n))
	}
}

// Feed is one consumer's coalescing view of transitions (D13): at most one pending transition per
// host, so an undrained feed holds at most one entry per tracked host and a push never blocks.
// Safe for concurrent use.
type Feed struct {
	mu      sync.Mutex
	pending map[string]Transition
	ready   chan struct{} // cap 1
}

// Ready is signalled, without blocking the tracker, when a transition is pending.
func (f *Feed) Ready() <-chan struct{} { return f.ready }

// Drain returns the pending transitions, at most one per host, sorted by HostID, and clears them.
func (f *Feed) Drain() []Transition {
	f.mu.Lock()
	out := make([]Transition, 0, len(f.pending))
	for _, tr := range f.pending {
		out = append(out, tr)
	}
	clear(f.pending)
	f.mu.Unlock()
	slices.SortFunc(out, func(a, b Transition) int { return cmp.Compare(a.HostID, b.HostID) })
	return out
}

// push merges tr into the host's pending transition, keeping the oldest From and the newest To;
// a merge that nets to no change is dropped.
func (f *Feed) push(tr Transition) {
	f.mu.Lock()
	if p, ok := f.pending[tr.HostID]; ok {
		p.To, p.At = tr.To, tr.At
		if p.From.Equal(p.To) {
			delete(f.pending, tr.HostID)
		} else {
			f.pending[tr.HostID] = p
		}
	} else {
		f.pending[tr.HostID] = tr
	}
	signal := len(f.pending) > 0
	f.mu.Unlock()
	if signal {
		select {
		case f.ready <- struct{}{}:
		default:
		}
	}
}
