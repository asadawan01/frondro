package demand

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/packages/logging"
)

// Start launches the manager's dispatcher goroutine under ctx and returns. Each pass it starts at
// most FanoutConcurrency per-host workers and joins them before it returns, so nothing this
// package starts outlives a pass, and there is no goroutine per key or per RPC (spec L1-M2-B08
// D1, D10, amending MVP D-55's "one goroutine"). Calling it twice, or after Close, is an error.
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	if m.started {
		return errors.New("demand: already started")
	}
	tick := m.tickIn
	if tick == nil {
		ticker := time.NewTicker(m.renew)
		tick, m.stopTick = ticker.C, ticker.Stop
	}
	base, cancel := context.WithCancel(ctx)
	m.started, m.cancel = true, cancel
	m.wg.Add(1)
	go m.run(base, tick)
	return nil
}

// Close stops renewing, joins the dispatcher (which has joined its workers) and returns. It sends
// no Stop* for the entries that survive: lease expiry at the agent is the guarantee, and fanning
// out N bounded RPCs while the NATS connection is draining would fight the shutdown order (D14).
// Cancelling the base context aborts every in-flight RPC, so the join is prompt rather than
// waiting out a per-host deadline. Close is idempotent; ctx bounds the join.
func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	cancel, stopTick := m.cancel, m.stopTick
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if stopTick != nil {
		stopTick()
	}
	joined := make(chan struct{})
	go func() { m.wg.Wait(); close(joined) }()
	select {
	case <-joined:
		m.log.Info("demand manager closed")
		return nil
	case <-ctx.Done():
		return fmt.Errorf("demand: close: %w", ctx.Err())
	}
}

// run is the dispatcher: one tick, one pass, no overlap. time.Ticker drops a tick rather than
// queueing it, so a slow pass never produces a catch-up burst.
func (m *Manager) run(base context.Context, tick <-chan time.Time) {
	defer m.wg.Done()
	for {
		select {
		case <-tick:
			m.pass(base)
		case <-base.Done():
			return
		}
	}
}

// live is one entry the pass renews; hostWork is one host's share of a pass.
type live struct {
	key   Key
	state entryState
}

type hostWork struct {
	due     []live
	expired []Key
}

// pass is one tick (spec L1-M2-B08 §6.1, §6.2). It snapshots the map under m.mu, grouped by host,
// then starts one worker per host, each only after it holds a slot of a pass-local semaphore, and
// joins them all. Dispatch is bounded by R/2 and each worker by its own R/2 from its start, so a
// pass never outlives one renew interval (MVP D11 kept, D2). A host not dispatched within the
// budget is skipped and logged, never queued: rotation moves it forward next pass, and two
// renewals fit in one lease.
func (m *Manager) pass(base context.Context) {
	dctx, cancel := context.WithTimeout(base, m.renew/2)
	defer cancel()

	now := m.now()
	work := map[string]*hostWork{}
	var expired []Key
	m.mu.Lock()
	for k, e := range m.entries {
		w := work[k.HostID]
		if w == nil {
			w = &hostWork{}
			work[k.HostID] = w
		}
		// An entry whose refresh stopped is released here with no explicit Release call: it
		// leaves the map, which is what stops renewal, and its host's worker sends the courtesy
		// Stop* after that host's renewals.
		if !e.expiresAt.After(now) {
			m.dropLocked(k)
			w.expired = append(w.expired, k)
			expired = append(expired, k)
			continue
		}
		// Map order within a host varies per pass, so a cut-short host starves no key
		// systematically.
		w.due = append(w.due, live{key: k, state: e.state})
	}
	m.mu.Unlock()
	for _, k := range expired {
		m.log.Info("demand entry expired", k.LogAttrs()...)
	}

	ids := make([]string, 0, len(work))
	for h := range work {
		ids = append(ids, h)
	}
	slices.Sort(ids)
	hosts := rotate(ids, m.rot)
	m.rot++

	slots := make(chan struct{}, m.fanout)
	var wg sync.WaitGroup
	for i, h := range hosts {
		if dctx.Err() != nil || !acquire(dctx, slots) {
			if base.Err() == nil {
				skipped := 0
				for _, s := range hosts[i:] {
					skipped += len(work[s].due)
				}
				m.log.Warn("demand tick budget exhausted", slog.Int("hosts", len(hosts)),
					slog.Int("skipped_hosts", len(hosts)-i), slog.Int("skipped", skipped))
			}
			break
		}
		w := work[h]
		// The worker's context derives from base, never dctx: a late start still gets its full
		// deadline, and the end of dispatch cancels no running host.
		wg.Go(func() {
			defer func() { <-slots }()
			m.hostPass(base, h, w)
		})
	}
	wg.Wait()
}

// hostPass is one host's share of a pass, under its own R/2 deadline (D2, D3). Renewals go first,
// then the expired entries' Stop*s, so a stop never delays a renewal. The first unanswered failure
// or the deadline ends the host's pass: its remaining renewals are skipped and its stops dropped,
// never queued or retried. An agent reply, DOCKER_UNAVAILABLE included, is an answer.
func (m *Manager) hostPass(base context.Context, hostID string, w *hostWork) {
	ctx, cancel := context.WithTimeout(base, m.renew/2)
	defer cancel()
	for i, e := range w.due {
		if ctx.Err() != nil {
			m.cut(base, hostID, "deadline", len(w.due)-i, len(w.expired), len(w.due))
			return
		}
		if err := m.tickOne(ctx, e.key, e.state); ctx.Err() != nil || unanswered(err) {
			m.cut(base, hostID, reason(ctx), len(w.due)-i-1, len(w.expired), len(w.due))
			return
		}
	}
	for i, k := range w.expired {
		if ctx.Err() != nil {
			m.cut(base, hostID, "deadline", 0, len(w.expired)-i, len(w.due))
			return
		}
		if err := m.bestEffortStop(ctx, k, "entry expired"); ctx.Err() != nil || unanswered(err) {
			m.cut(base, hostID, reason(ctx), 0, len(w.expired)-i-1, len(w.due))
			return
		}
	}
}

// cut writes one line for a host's pass that ended with work left. The failure that caused it was
// already logged by tickOne or bestEffortStop. Nothing is written once base is done: a worker
// ended by Close is not a host fault (D12).
func (m *Manager) cut(base context.Context, hostID, why string, skipped, dropped, entries int) {
	if base.Err() != nil || skipped+dropped == 0 {
		return
	}
	m.log.Warn("demand host pass cut short", logging.HostID(hostID), slog.String("reason", why),
		slog.Int("skipped", skipped), slog.Int("stops_dropped", dropped), slog.Int("entries", entries))
}

func reason(ctx context.Context) string {
	if ctx.Err() != nil {
		return "deadline"
	}
	return "unanswered"
}

// unanswered is a transport failure: a timeout, no responder, or not connected. An agent reply,
// DOCKER_UNAVAILABLE included, is an answer, and context.Canceled is neither. It is a private twin
// of api/offline.go's unanswered (spec L1-M2-B07 D-100), restated because demand must not import
// api.
func unanswered(err error) bool {
	return errors.Is(err, natsclient.ErrHostUnavailable) && !errors.Is(err, natsclient.ErrDockerUnavailable)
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

// rotate returns a copy of ids rotated left by n, so the host first in line changes every pass.
// It never mutates ids (spec §7 gotcha 5).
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

// tickOne issues exactly one RPC for one entry — Start* while it is pending, else Renew* — with
// m.mu released, and applies the result back under the lock. A failure is logged and the entry
// is left alone: it is retried on the next tick, once per tick, and demand that still exists is
// never abandoned. It returns the RPC's error so hostPass can tell an unanswered host from an
// answer; ErrInvalidRequest is an answer.
func (m *Manager) tickOne(ctx context.Context, k Key, state entryState) error {
	if state == statePending {
		generation, err := m.start(ctx, k)
		if err != nil {
			m.log.Warn("demand start failed, retrying next tick", append(k.LogAttrs(), slog.Any("error", err))...)
			return err
		}
		m.mark(k, stateStarted, generation)
		m.log.Info("demand started", append(k.LogAttrs(), logging.StreamGeneration(generation))...)
		return nil
	}
	generation, err := m.renewStream(ctx, k)
	switch {
	case err == nil:
		m.mark(k, stateStarted, generation)
	case errors.Is(err, natsclient.ErrInvalidRequest):
		// The agent holds no lease for this requester. That is a signal to start again, not a
		// failure: the next tick sends Start*. The gap costs at most one renew interval, which
		// sits inside the agent's idle grace, so the Docker stream survives it.
		m.log.Info("demand lease lost, restarting next tick", k.LogAttrs()...)
		m.mark(k, statePending, "")
	default:
		m.log.Warn("demand renew failed, retrying next tick", append(k.LogAttrs(), slog.Any("error", err))...)
	}
	return err
}
