// Package demand is the backend half of the lease model (MVP_SCOPE.md §3.4, ARCHITECTURE.md
// §10, §28). It reference-counts live browser demand per (host_id, container_id, stream_type),
// sends exactly one idempotent Start* over Core NATS when a key first has demand, renews on a
// timer while demand exists, stops renewing when the count reaches zero, and expires an entry
// whose refresh stops — so a lost unsubscribe cannot pin an agent stream forever.
//
// Everything here is per-instance, in-memory state by design: ARCHITECTURE.md §28 rules out
// exact distributed counting as a prerequisite, and a restarted backend gets a fresh
// requester_id, so its old leases simply expire at the agent (spec MVP-M3-B09 D1).
//
// The package builds no subject: the six Control methods are the whole agent-facing surface,
// and every subject behind them is built by packages/subjects inside natsclient (D15,
// MVP_DESIGN.md §2 invariant 4). It reaches no JetStream: stream control is Core NATS
// request/reply only (invariant 6).
//
// The renewal loop is one dispatcher goroutine plus, per pass, at most FanoutConcurrency per-host
// workers that the pass joins before it returns, so no host's silence spends another host's
// renewal budget (L1_DESIGN.md §2 invariant 9; spec L1-M2-B08 D1, D10).
package demand

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// StreamType is which of the agent's two demand-driven streams a key names.
type StreamType string

const (
	StreamTypeLogs  StreamType = "logs"
	StreamTypeStats StreamType = "stats"
)

// DefaultFanoutConcurrency is the per-pass worker bound when Config.FanoutConcurrency is unset. It
// mirrors config.DefaultFanoutConcurrency; the range is config's to check (spec L1-M2-B08 D16).
const DefaultFanoutConcurrency = 8

var (
	// ErrInvalidKey wraps subjects.ErrInvalidHostID / ErrInvalidContainerID, or names an
	// unknown stream type. Nothing unvalidated reaches a subject constructor.
	ErrInvalidKey = errors.New("demand: invalid key")
	// ErrNoDemand is a Renew for a key this instance holds no demand for. It is the signal a
	// refresh caller uses to decide to Acquire again (spec D14, H2).
	ErrNoDemand = errors.New("demand: no demand for key")
	// ErrDemandFull is an Acquire for a new key with its host at MaxEntriesPerHost or the map at
	// MaxEntries; the wrapped message names which cap was hit. No RPC is issued (spec D12;
	// spec L1-M2-B11 D10).
	ErrDemandFull = errors.New("demand: entry limit reached")
	// ErrClosed is any call after Close.
	ErrClosed = errors.New("demand: manager closed")
)

// Key is one unit of demand. It is always built from validated parts: the caller parses the
// Centrifugo channel and this package never sees a raw channel string.
type Key struct {
	HostID      string
	ContainerID string
	StreamType  StreamType
}

// Validate reports whether both ids are subject-safe and the stream type is one of the two.
func (k Key) Validate() error {
	if err := subjects.ValidateHostID(k.HostID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidKey, err)
	}
	if err := subjects.ValidateContainerID(k.ContainerID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidKey, err)
	}
	if k.StreamType != StreamTypeLogs && k.StreamType != StreamTypeStats {
		return fmt.Errorf("%w: unknown stream_type %q", ErrInvalidKey, string(k.StreamType))
	}
	return nil
}

// LogAttrs is the key as the three structured fields every demand line carries.
func (k Key) LogAttrs() []any {
	return []any{logging.HostID(k.HostID), logging.ContainerID(k.ContainerID),
		slog.String("stream_type", string(k.StreamType))}
}

// Control is the agent-facing surface the manager needs; *natsclient.Requests satisfies it.
// No method takes a subject (D15) or a proto message.
type Control interface {
	StartLogStream(ctx context.Context, hostID, containerID string, lease time.Duration, opts natsclient.StreamOptions) (string, error)
	RenewLogStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error)
	StopLogStream(ctx context.Context, hostID, containerID string) error
	StartStatsStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error)
	RenewStatsStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error)
	StopStatsStream(ctx context.Context, hostID, containerID string) error
}

// Config configures New.
type Config struct {
	Control       Control                  // required
	RenewInterval time.Duration            // required > 0; STREAM_RENEW_INTERVAL
	LeaseDuration time.Duration            // required > 0; STREAM_LEASE_DEFAULT, sent as lease_seconds
	EntryTTL      time.Duration            // required > RenewInterval; BACKEND_DEMAND_ENTRY_TTL
	StartOptions  natsclient.StreamOptions // the log options every Start* carries
	// MaxEntries is the global cap on the map, one budget shared by every host; required ≥ 1
	// (BACKEND_DEMAND_MAX_ENTRIES). MaxEntriesPerHost caps one host's keys under it; required,
	// 1..MaxEntries (BACKEND_DEMAND_MAX_ENTRIES_PER_HOST). Ranges are config's (spec L1-M2-B11 D12).
	MaxEntries        int
	MaxEntriesPerHost int
	// FanoutConcurrency bounds the hosts renewed in parallel per pass; zero or less →
	// DefaultFanoutConcurrency (BACKEND_FANOUT_CONCURRENCY).
	FanoutConcurrency int
	Now               func() time.Time // nil → time.Now; the deterministic-test seam. Must be safe for concurrent use.
	Tick              <-chan time.Time // nil → time.NewTicker(RenewInterval).C; the test seam
	Logger            *slog.Logger     // nil → discard
}

// entryState is where one demand entry stands with the agent.
type entryState int

const (
	statePending entryState = iota // demand exists; the agent has not accepted a Start* yet
	stateStarted                   // the agent granted a lease; the loop renews it
)

type entry struct {
	refs       int
	state      entryState
	generation string
	expiresAt  time.Time
}

// Manager is the demand map, its dispatcher goroutine and the per-host workers each pass joins.
// Safe for concurrent use.
type Manager struct {
	control    Control
	renew      time.Duration
	lease      time.Duration
	ttl        time.Duration
	opts       natsclient.StreamOptions
	max        int // the global cap (MaxEntries)
	maxPerHost int // the per-host cap under it (MaxEntriesPerHost)
	fanout     int
	now        func() time.Time
	tickIn     <-chan time.Time
	log        *slog.Logger

	rot int // the pass counter host order rotates by; touched only by the run goroutine (D6)

	mu      sync.Mutex
	entries map[Key]*entry
	perHost map[string]int // live entries per HostID; exact, never holds a zero (spec L1-M2-B11 D10)
	closed  bool
	started bool

	cancel   context.CancelFunc
	stopTick func()
	wg       sync.WaitGroup
}

// New validates cfg and builds the manager. It starts nothing and touches no network.
func New(cfg Config) (*Manager, error) {
	switch {
	case cfg.Control == nil:
		return nil, errors.New("demand: nil control")
	case cfg.RenewInterval <= 0:
		return nil, errors.New("demand: renew interval must be positive")
	case cfg.LeaseDuration <= 0:
		return nil, errors.New("demand: lease duration must be positive")
	case cfg.EntryTTL <= 0:
		return nil, errors.New("demand: entry ttl must be positive")
	case cfg.EntryTTL <= cfg.RenewInterval:
		// An entry that expires within one tick could never be renewed in time.
		return nil, errors.New("demand: entry ttl must exceed the renew interval")
	case cfg.MaxEntries < 1:
		return nil, errors.New("demand: max entries must be positive")
	case cfg.MaxEntriesPerHost < 1 || cfg.MaxEntriesPerHost > cfg.MaxEntries:
		return nil, errors.New("demand: max entries per host must be from 1 to max entries")
	}
	m := &Manager{
		control: cfg.Control, renew: cfg.RenewInterval, lease: cfg.LeaseDuration, ttl: cfg.EntryTTL,
		opts: cfg.StartOptions, max: cfg.MaxEntries, maxPerHost: cfg.MaxEntriesPerHost, fanout: cfg.FanoutConcurrency,
		now: cfg.Now, tickIn: cfg.Tick, log: cfg.Logger, entries: make(map[Key]*entry), perHost: make(map[string]int),
	}
	if m.fanout <= 0 {
		m.fanout = DefaultFanoutConcurrency
	}
	if m.now == nil {
		m.now = time.Now
	}
	if m.log == nil {
		m.log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return m, nil
}

// Acquire adds one reference to k's demand. The first reference creates the entry and sends
// exactly one Start* inline, returning its error to the caller; every further acquire for the
// same key increments the count, refreshes the TTL and sends nothing at all (D10). A first
// Start* that fails leaves the entry pending — recovery is the loop's job, not the next
// acquirer's — so a caller that refuses the subscription on that error must Release (H1).
func (m *Manager) Acquire(ctx context.Context, k Key) error {
	if err := k.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrClosed
	}
	expiresAt := m.now().Add(m.ttl)
	if e, ok := m.entries[k]; ok {
		e.refs++
		e.expiresAt = expiresAt
		m.mu.Unlock()
		return nil
	}
	// The host's own cap first, then the global one: both refuse with ErrDemandFull and no RPC,
	// and only the message says which (spec L1-M2-B11 D10).
	if m.perHost[k.HostID] >= m.maxPerHost {
		m.mu.Unlock()
		return fmt.Errorf("%w: %d entries for host", ErrDemandFull, m.maxPerHost)
	}
	if len(m.entries) >= m.max {
		m.mu.Unlock()
		return fmt.Errorf("%w: %d entries", ErrDemandFull, m.max)
	}
	m.entries[k] = &entry{refs: 1, state: statePending, expiresAt: expiresAt}
	m.perHost[k.HostID]++
	m.mu.Unlock()

	generation, err := m.start(ctx, k)
	if err != nil {
		return err // the entry stays pending; the next tick retries it
	}
	m.mark(k, stateStarted, generation)
	m.log.Info("demand started", append(k.LogAttrs(), logging.StreamGeneration(generation))...)
	return nil
}

// Renew refreshes k's TTL and nothing else. It performs no I/O, so it takes no context (D14);
// an unknown key answers ErrNoDemand, which tells the caller to Acquire instead.
func (m *Manager) Renew(k Key) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	e, ok := m.entries[k]
	if !ok {
		return ErrNoDemand
	}
	e.expiresAt = m.now().Add(m.ttl)
	return nil
}

// Release drops one reference. The last one removes the entry — which is what stops renewal —
// and sends a best-effort Stop* inline. The Stop* is a courtesy: lease expiry at the agent is
// the guarantee, so its loss is safe by design and its error is logged and discarded.
func (m *Manager) Release(ctx context.Context, k Key) {
	m.mu.Lock()
	e, ok := m.entries[k]
	if !ok || m.closed {
		m.mu.Unlock()
		return
	}
	e.refs--
	if e.refs > 0 {
		m.mu.Unlock()
		return
	}
	m.dropLocked(k)
	m.mu.Unlock()
	_ = m.bestEffortStop(ctx, k, "released") // logged inside; a courtesy, so nothing to do with it here
}

// dropLocked removes k's entry and its per-host count, deleting a count that reaches zero. It is
// the one removal path (Release and the pass's expiry), so perHost stays exact. Called with m.mu
// held.
func (m *Manager) dropLocked(k Key) {
	delete(m.entries, k)
	if n := m.perHost[k.HostID] - 1; n > 0 {
		m.perHost[k.HostID] = n
	} else {
		delete(m.perHost, k.HostID)
	}
}

// RetainHosts is the host reload's release (spec L1-M3-B14 D7): it drops every entry of every
// host for which keep is false, regardless of refs, through dropLocked so perHost stays exact, and
// returns how many entries it dropped. The O(hosts) scan of perHost comes first; the entries are
// scanned only when some host fails keep. No Stop* is sent: lease expiry at the agent is the
// guarantee (MVP-M3-B09 D14), and N inline RPCs would stall the reload. An in-flight Start* or
// renewal for a dropped key finds no entry when it lands (mark), and a later Release of it is a
// no-op. Safe alongside every other method; 0 once closed.
func (m *Manager) RetainHosts(keep func(hostID string) bool) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return 0
	}
	gone := map[string]struct{}{}
	for h := range m.perHost {
		if !keep(h) {
			gone[h] = struct{}{}
		}
	}
	if len(gone) == 0 {
		return 0
	}
	n := 0
	for k := range m.entries {
		if _, ok := gone[k.HostID]; ok {
			m.dropLocked(k)
			n++
		}
	}
	return n
}

// HostLen reports hostID's live entry count (perHost). A test and operator accessor, never a
// metric source (D-23).
func (m *Manager) HostLen(hostID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.perHost[hostID]
}

// start sends the Start* for k's stream type.
func (m *Manager) start(ctx context.Context, k Key) (string, error) {
	if k.StreamType == StreamTypeStats {
		return m.control.StartStatsStream(ctx, k.HostID, k.ContainerID, m.lease)
	}
	return m.control.StartLogStream(ctx, k.HostID, k.ContainerID, m.lease, m.opts)
}

// renewStream sends the Renew* for k's stream type, with the same lease the Start* asked for.
func (m *Manager) renewStream(ctx context.Context, k Key) (string, error) {
	if k.StreamType == StreamTypeStats {
		return m.control.RenewStatsStream(ctx, k.HostID, k.ContainerID, m.lease)
	}
	return m.control.RenewLogStream(ctx, k.HostID, k.ContainerID, m.lease)
}

// bestEffortStop sends the courtesy Stop* with m.mu released and logs the outcome. It returns the
// error only so the renewal pass can tell an unanswered host from an answer (spec L1-M2-B08 D3);
// nothing retries it. An accepted reply means the agent holds no lease for this requester, never
// that the stream closed.
func (m *Manager) bestEffortStop(ctx context.Context, k Key, reason string) error {
	attrs := append(k.LogAttrs(), slog.String("reason", reason))
	var err error
	if k.StreamType == StreamTypeStats {
		err = m.control.StopStatsStream(ctx, k.HostID, k.ContainerID)
	} else {
		err = m.control.StopLogStream(ctx, k.HostID, k.ContainerID)
	}
	if err != nil {
		m.log.Warn("demand stop not delivered", append(attrs, slog.Any("error", err))...)
		return err
	}
	m.log.Info("demand stopped", attrs...)
	return nil
}

// mark applies an RPC result under the lock. An entry a Release or a sweep removed while the
// RPC was in flight is simply absent: removal under the lock is the arbiter.
func (m *Manager) mark(k Key, state entryState, generation string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.entries[k]; ok {
		e.state, e.generation = state, generation
	}
}
