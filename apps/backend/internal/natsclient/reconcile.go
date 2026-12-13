package natsclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// This file is the backend's "reconcile rather than trust" sweep (ARCHITECTURE.md:1615, §5.4
// :640): lifecycle events are not the sole source of truth for current Docker state, so the
// inventory is refreshed through ListContainers on startup and on an interval.
//
// It lives in internal/natsclient and not in internal/jetstream because it is a Core NATS RPC
// caller — invariant 6, the transport split is never merged. The seam direction copies
// SampleHandler (MVP-M3-B12 D12): this package declares HostLister and OfflineHosts and main.go
// joins them to the host registry and the host status tracker, so natsclient still imports none
// of internal/hosts, internal/agents or internal/centrifugo.
//
// D8 — the sweep OBSERVES. It does not publish and it does not cache. The backend holds no
// container inventory (api/resources.go calls the agent live per REST request) and MVP-M4-W11
// owns browser-side reconciliation, which is where MVP ground truth lands. Publishing a
// synthetic snapshot would need an action outside the committed seven (D4) and the browser could
// not tell it from a real event; a backend cache is asked for by nothing in scope, and
// MVP_SCOPE.md:355/:359 cut the replica and storage cases one would serve. What it leaves behind
// is a log line per host per sweep — enough to see a missed event as a count that disagrees.
//
// Invariants 5 and 9 (spec L1-M2-B08 D1, D7) — one owned goroutine dispatches each sweep to at
// most Concurrency per-host workers, each only after it holds a slot of a sweep-local semaphore,
// and joins them before the sweep returns. Each host is bounded by its own HostTimeout, so a hung
// host costs its own slot and never another host's sweep; offline hosts are skipped; the start
// order rotates. The first sweep runs on that goroutine, so Start never blocks on an agent.

// The reconcile interval bounds, mirrored by config.Min/MaxEventsReconcileInterval and the
// BACKEND_EVENTS_RECONCILE_INTERVAL key (spec MVP-M3-B13 D12). Restated here so the constructor
// rejects a bad value even when it is not built from config.
const (
	MinReconcileInterval = 1 * time.Minute
	MaxReconcileInterval = 60 * time.Minute
)

// DefaultSweepTimeout is one sweep's dispatch budget: a host still waiting for a slot when it
// expires is skipped and counted as truncated, and resumes at the next tick, because the
// reconcile only observes. With each host bounded by HostTimeout (≤ 20s), a sweep lasts at most
// 30s + 20s, inside MinReconcileInterval, so sweeps never overlap (spec L1-M2-B08 D7).
const DefaultSweepTimeout = 30 * time.Second

// DefaultFanoutConcurrency is the per-sweep worker bound when ReconcileConfig.Concurrency is
// unset. It mirrors config.DefaultFanoutConcurrency; the range is config's to check (D16).
const DefaultFanoutConcurrency = 8

// Sentinel errors from NewReconciler. A zero collaborator is an error, not a default.
var (
	ErrNilReconcileDeps     = errors.New("natsclient: reconciler needs a request client, a host lister and a status source")
	ErrInvalidSweepInterval = errors.New("natsclient: reconcile interval must be a duration from 1m to 60m")
)

// HostLister enumerates the registered host ids one sweep visits. main.go satisfies it from
// hosts.Registry.List; this package does not import internal/hosts.
type HostLister interface {
	ListHostIDs(ctx context.Context) ([]string, error)
}

// ContainerLister is the one agent RPC a sweep makes; *Requests satisfies it.
type ContainerLister interface {
	ListContainers(ctx context.Context, hostID string) ([]*messagingv1.ContainerSummary, error)
}

var _ ContainerLister = (*Requests)(nil)

// OfflineHosts reports whether a host's derived status is offline. main.go adapts
// *agents.Tracker; this package does not import internal/agents (spec L1-M2-B08 D8).
type OfflineHosts interface {
	Offline(hostID string) bool
}

// ReconcileConfig configures NewReconciler. Requests, Hosts, Status and Interval are required.
type ReconcileConfig struct {
	Requests    ContainerLister  // required; the binary passes the raw *Requests (L1-M2-B07 D-100)
	Hosts       HostLister       // required
	Status      OfflineHosts     // required: an offline host is skipped, every other status is swept (D8)
	Interval    time.Duration    // required, 1m..60m (BACKEND_EVENTS_RECONCILE_INTERVAL)
	Concurrency int              // ≤ 0 → DefaultFanoutConcurrency (BACKEND_FANOUT_CONCURRENCY)
	HostTimeout time.Duration    // ≤ 0 → DefaultRequestTimeout; the binary passes BACKEND_NATS_REQUEST_TIMEOUT (D7)
	Logger      *slog.Logger     // nil → discard
	Tick        <-chan time.Time // nil → time.NewTicker(Interval).C; the test seam (demand.Config's)
}

// Reconciler refreshes the container inventory of every registered host. Construct it with
// NewReconciler, Start it once, Stop it once.
type Reconciler struct {
	cfg         ReconcileConfig
	log         *slog.Logger
	n           int
	hostTimeout time.Duration
	rot         int // the sweep counter host order rotates by; touched only by run (D6)

	mu       sync.Mutex
	cancel   context.CancelFunc
	stopTick func()
	wg       sync.WaitGroup
}

// NewReconciler validates the configuration. It performs no I/O and starts nothing.
func NewReconciler(cfg ReconcileConfig) (*Reconciler, error) {
	if cfg.Requests == nil || cfg.Hosts == nil || cfg.Status == nil {
		return nil, ErrNilReconcileDeps
	}
	if cfg.Interval < MinReconcileInterval || cfg.Interval > MaxReconcileInterval {
		return nil, fmt.Errorf("%w: got %v", ErrInvalidSweepInterval, cfg.Interval)
	}
	r := &Reconciler{cfg: cfg, log: cfg.Logger, n: cfg.Concurrency, hostTimeout: cfg.HostTimeout}
	if r.log == nil {
		r.log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if r.n <= 0 {
		r.n = DefaultFanoutConcurrency
	}
	if r.hostTimeout <= 0 {
		r.hostTimeout = DefaultRequestTimeout
	}
	return r, nil
}

// Start launches the owned goroutine, which sweeps at once — the "on startup" sweep — and then
// on each tick, and returns without sweeping (spec L1-M2-B08 D9): the binary starts it after the
// HTTP listener binds, so no agent can delay startup. It never fails on a sweep error: the agent
// may be down (ARCHITECTURE.md §30) and an unreachable host is an observation, not a
// misconfiguration. It fails only on a cancelled ctx or a second call.
func (r *Reconciler) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cancel != nil {
		return errors.New("natsclient: reconciler already started")
	}
	// Derived with WithoutCancel for the same reason the stats subscription is: a cancelled
	// signal context must not abandon a sweep Stop is about to join.
	base, cancel := context.WithCancel(context.WithoutCancel(ctx))
	tick := r.cfg.Tick
	if tick == nil {
		ticker := time.NewTicker(r.cfg.Interval)
		tick, r.stopTick = ticker.C, ticker.Stop
	}
	r.cancel = cancel
	r.log.Info("inventory reconcile started", slog.String("interval", r.cfg.Interval.String()))
	r.wg.Add(1)
	go r.run(base, tick)
	return nil
}

// Stop cancels the run context — which aborts every in-flight RPC rather than waiting out a
// host's deadline — and joins the goroutine, which has joined its workers. It is idempotent: a
// second call, or a call before Start, is a no-op returning nil.
func (r *Reconciler) Stop(ctx context.Context) error {
	r.mu.Lock()
	cancel, stopTick := r.cancel, r.stopTick
	r.cancel, r.stopTick = nil, nil
	r.mu.Unlock()
	if cancel == nil {
		return nil
	}
	if stopTick != nil {
		stopTick()
	}
	cancel()

	done := make(chan struct{})
	go func() { r.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		return fmt.Errorf("natsclient: reconciler did not stop: %w", ctx.Err())
	}
	r.log.Info("inventory reconcile stopped")
	return nil
}

// run is the one goroutine this type owns: the startup sweep, then one tick, one sweep, no overlap.
func (r *Reconciler) run(ctx context.Context, tick <-chan time.Time) {
	defer r.wg.Done()
	r.sweep(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
			r.sweep(ctx)
		}
	}
}

// sweep asks every registered host that is not offline for its inventory, at most r.n at once,
// and logs what it found (spec L1-M2-B08 §6.1, §6.3). A per-host failure is logged at warn and
// costs only that host's slot: one unreachable agent must not hide the others.
func (r *Reconciler) sweep(base context.Context) {
	dctx, cancel := context.WithTimeout(base, DefaultSweepTimeout)
	defer cancel()

	hostIDs, err := r.cfg.Hosts.ListHostIDs(dctx)
	if err != nil {
		r.log.Warn("inventory reconcile could not list hosts", slog.Any("error", err))
		return
	}
	hosts := rotate(hostIDs, r.rot)
	r.rot++

	slots := make(chan struct{}, r.n)
	var wg sync.WaitGroup
	var reconciled, failed atomic.Int32
	skippedOffline, truncated := 0, 0
	for i, hostID := range hosts {
		if r.cfg.Status.Offline(hostID) {
			r.log.Info("inventory reconcile skipped host", logging.HostID(hostID), slog.String("reason", "offline"))
			skippedOffline++
			continue
		}
		if dctx.Err() != nil || !acquire(dctx, slots) {
			truncated = len(hosts) - i
			if base.Err() == nil {
				r.log.Warn("inventory reconcile truncated", slog.Int("hosts", len(hosts)), slog.Int("skipped", truncated))
			}
			break
		}
		// The worker's context derives from base, never dctx: a late start still gets its full
		// HostTimeout, and the end of dispatch cancels no running host.
		wg.Go(func() {
			defer func() { <-slots }()
			r.sweepHost(base, hostID, &reconciled, &failed)
		})
	}
	wg.Wait()
	if base.Err() != nil {
		return
	}
	r.log.Info("inventory sweep finished", slog.Int("hosts", len(hosts)), slog.Int("reconciled", int(reconciled.Load())),
		slog.Int("failed", int(failed.Load())), slog.Int("skipped_offline", skippedOffline), slog.Int("truncated", truncated))
}

// sweepHost is one host's share of a sweep, bounded by its own HostTimeout. Nothing is logged for
// a call Stop cancelled: that is not a host fault.
func (r *Reconciler) sweepHost(base context.Context, hostID string, reconciled, failed *atomic.Int32) {
	ctx, cancel := context.WithTimeout(base, r.hostTimeout)
	defer cancel()
	containers, err := r.cfg.Requests.ListContainers(ctx, hostID)
	if err != nil {
		if base.Err() != nil {
			return
		}
		failed.Add(1)
		r.log.Warn("inventory reconcile failed for host", logging.HostID(hostID), slog.Any("error", err))
		return
	}
	reconciled.Add(1)
	// Ids and ints only (MVP_DESIGN.md §6.6). The count is what a missed lifecycle event
	// shows up as; nothing consumes it inside the MVP (D8, R3).
	r.log.Info("inventory reconciled", logging.HostID(hostID), slog.Int("container_count", len(containers)))
}

// acquire takes a slot, or reports false once the dispatch budget is spent.
func acquire(dctx context.Context, slots chan struct{}) bool {
	select {
	case slots <- struct{}{}:
		return true
	case <-dctx.Done():
		return false
	}
}

// rotate returns a copy of ids rotated left by n, so the host first in line changes every sweep.
// It never mutates ids: a lister may return the same slice every call (spec §7 gotcha 5).
func rotate(ids []string, n int) []string {
	out := make([]string, 0, len(ids))
	if len(ids) == 0 {
		return out
	}
	n %= len(ids)
	if n < 0 {
		n += len(ids)
	}
	return append(append(out, ids[n:]...), ids[:n]...)
}
