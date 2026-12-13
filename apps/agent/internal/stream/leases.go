package stream

import (
	"context"
	"errors"
	"time"

	"github.com/asadawan01/frondro/packages/logging"
)

// This file holds the lease policy: how long a requester's interest in a key lives, what
// happens when the last one goes away, and the single sweeper that makes both true without
// anybody asking. registry.go keeps the map, the lock and the entry points (spec D12).
//
// Two properties are load-bearing and neither is visible from a signature. Grace is a
// timestamp on the record, not a timer, so cancelling it is a field assignment under the lock
// and cannot race a fired timer (spec D5). And the sweeper obeys the two rules the registry
// was built on: it never calls OpenFunc (MVP-M3-A08 D11), and it collects doomed records
// under r.mu but runs every shutdown with the lock released (MVP-M3-A08 D13).

const (
	// The two defaults are byte-identical to .env.example:8 and :10 and to MVP_SCOPE.md §5
	// Q13 :391, so a stack that sets neither key behaves exactly as documented (spec D3).
	DefaultLeaseDuration = 45 * time.Second
	DefaultIdleGrace     = 30 * time.Second

	// LeaseNoExpiry is a lease that never lapses. Since MVP-M3-A10 retired the
	// AGENT_LOG_CONTAINER_ID bootstrap it has **no production call site at all**, and none is
	// constructible from the wire: control.proto's uint32 lease_seconds cannot express a
	// negative duration, and the RPC handlers clamp every positive value to a 30 s floor
	// (spec MVP-M3-A10 D7, D15). It survives as resolveLease's documented negative branch,
	// exercised only by this package's tests.
	LeaseNoExpiry = time.Duration(-1)

	// The sweep interval is derived, never configured: it has no operator-meaningful
	// semantics, only a bound on how late expiry and grace may fire (spec D2, D6).
	minSweepInterval = 100 * time.Millisecond
	maxSweepInterval = 2 * time.Second
)

// ErrNoActiveLease is returned by Renew when the requester holds no lease on the key —
// including after the source ended on its own and reaped the record (spec D4). The caller
// re-establishes demand with Start. MVP-M3-A10 maps it to an ErrorCode.
var ErrNoActiveLease = errors.New("stream: no active lease")

// lease is one requester's interest in a key. A zero expiresAt never expires (LeaseNoExpiry).
type lease struct{ expiresAt time.Time }

// expired reports whether the lease has lapsed by now. The zero expiresAt means "never
// expires", not "expired at the epoch", so IsZero is tested before any comparison (spec D11).
func (l lease) expired(now time.Time) bool {
	return !l.expiresAt.IsZero() && !l.expiresAt.After(now)
}

// resolveLease turns a per-call lease duration into the instant it lapses: negative never
// lapses, zero takes the configured default, positive is honoured as given. This is the one
// place D1's "zero means the configured default" lives; bounding a wire-supplied value is
// MVP-M3-A10's (spec R1).
func (r *Registry) resolveLease(d time.Duration) time.Time {
	switch {
	case d < 0:
		return time.Time{}
	case d == 0:
		return r.cfg.Now().Add(r.cfg.LeaseDefault)
	default:
		return r.cfg.Now().Add(d)
	}
}

// grantLocked records requesterID's lease on rec and cancels any idle grace in progress. It
// reports whether the lease is new rather than a refresh, so the caller knows whether to move
// leaseCount. Called with r.mu held.
//
// Start's lease parameter shadows the lease type, which is the other reason the record is
// built here rather than inline at the three call sites.
func (r *Registry) grantLocked(rec *source, requesterID string, d time.Duration) bool {
	if rec.requesters == nil {
		rec.requesters = map[string]lease{}
	}
	_, held := rec.requesters[requesterID]
	rec.requesters[requesterID] = lease{expiresAt: r.resolveLease(d)}
	rec.graceUntil = time.Time{}
	return !held
}

// armGraceLocked starts the idle grace period on a record whose last lease has just gone.
// Called with r.mu held, from the three sites where a record's requester set reaches zero:
// Stop, the sweep's expiry loop, and the publish path of an open whose only requester left
// while it was in flight. A missing site leaves a source open with no leases and no grace,
// which is to say forever (spec D5).
func (r *Registry) armGraceLocked(rec *source, now time.Time) {
	if rec.generation == "" {
		return
	}
	rec.graceUntil = now.Add(r.cfg.IdleGrace)
}

// sweep is one full pass: expire lapsed leases, arm the grace period on whatever just reached
// zero, and close whatever has sat in grace long enough. It is unexported and called both by
// the sweeper goroutine and directly by the tests, so every expiry assertion is deterministic
// and nothing has to sleep (spec D6).
//
// A pending record is skipped: its open is still in flight, it counts toward neither gauge,
// and its publish path owns the zero transition.
func (r *Registry) sweep() {
	now := r.cfg.Now()
	var doomed []*source

	r.mu.Lock()
	for key, rec := range r.sources {
		if rec.generation == "" {
			continue
		}
		for id, l := range rec.requesters {
			if l.expired(now) {
				delete(rec.requesters, id)
				r.leaseCount--
			}
		}
		switch {
		case len(rec.requesters) > 0:
			// Demand is present, so no grace can be in force — this is also what makes a
			// renewal that landed since the last pass cancel a close already pending.
			rec.graceUntil = time.Time{}
		case rec.graceUntil.IsZero():
			r.armGraceLocked(rec, now)
		case !rec.graceUntil.After(now):
			delete(r.sources, key)
			r.uncountLocked(rec)
			doomed = append(doomed, rec)
		}
	}
	// The record of self-ended log generations is time-bounded here too, with no lookup
	// needed and no timer of its own (spec MVP-M6-A15 D4).
	r.pruneEndedLocked(now)
	r.setGauges()
	r.mu.Unlock()

	// Out of the map under the lock, torn down with the lock released — MVP-M3-A08 D13,
	// unchanged. A record a Stop, a Close or the self-reap already removed is simply absent
	// from the loop above: removal under the lock is the arbiter.
	for _, rec := range doomed {
		r.shutdown(rec)
		r.log.Info("stream closed after idle grace",
			append(rec.key.LogAttrs(), logging.StreamGeneration(rec.generation))...)
	}
}

// runSweeper is the registry's one always-on goroutine. NewRegistry registers it on r.wg
// under r.base, so Close's existing cancelAll + wg.Wait joins it with no new shutdown code
// (spec D6; MVP_DESIGN.md §2 invariant 5).
func (r *Registry) runSweeper(ctx context.Context, every time.Duration) {
	defer r.wg.Done()
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.sweep()
		case <-ctx.Done():
			return
		}
	}
}

// sweepInterval is how often the sweeper re-evaluates: the configured value when a test sets
// one, else a quarter of the shorter of the two durations, clamped. Under the defaults that
// is 2 s, which bounds the overshoot at one interval on each of expiry and grace (spec D6,
// R2). Every decision the pass makes is computed from the injected clock, so this controls
// only when the pass runs, never what it concludes.
func sweepInterval(cfg RegistryConfig) time.Duration {
	if cfg.SweepInterval > 0 {
		return cfg.SweepInterval
	}
	shortest := cfg.LeaseDefault
	if cfg.IdleGrace < shortest {
		shortest = cfg.IdleGrace
	}
	switch every := shortest / 4; {
	case every < minSweepInterval:
		return minSweepInterval
	case every > maxSweepInterval:
		return maxSweepInterval
	default:
		return every
	}
}
