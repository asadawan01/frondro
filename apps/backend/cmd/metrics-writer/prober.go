package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/metrics"
)

// probeResult is one tier's Usage reading and when it started. A lane trusts it only for
// events before started: "a probe that started at or after t2 + W" (D2).
type probeResult struct {
	started   time.Time
	epoch     int64 // vm_app_start_timestamp: compared for equality only (gotcha 1)
	readOnly  bool
	dataBytes uint64 // Usage.DataBytes: the rollup budget's measure (spec L2-M1-B04 D3)
	err       error
}

func (r probeResult) ok() bool { return r.err == nil && !r.started.IsZero() }

type probeWaiter struct {
	after time.Time
	ch    chan probeResult // the lane's cap-1 channel
}

// prober is the process's one prober of a tier (spec §6.9; L2-M1-B03 §6.8: one per tier). A lane
// posts "a result that started at or after t" without blocking; the prober runs one Usage at a
// time and answers each waiter with the first result that qualifies. It takes no host input, so no
// host can slow it for another (invariant 9). The raw tier's keeps the restarted, too_old/too_new
// and auth-retry counters; the rollup tier's counts only its restarts (rollup_errors{restarted}).
// Each keeps its tier's readiness view.
type prober struct {
	store    store
	retries  func() uint64 // the client's 401 retries, and the deleter's when there is one (spec L2-M1-B04 D12)
	tier     metricstore.Tier
	now      func() time.Time
	m        *metrics.MetricsWriter
	log      *slog.Logger
	interval time.Duration
	timeout  time.Duration
	logEvery time.Duration
	kick     chan struct{}

	mu      sync.Mutex
	last    probeResult // the newest result, failed or not
	waiters []probeWaiter

	// run-goroutine state
	epoch       int64
	small, big  uint64
	haveBase    bool
	authRetries uint64
	lastDropLog time.Time
}

func newProber(st store, tier metricstore.Tier, t tuning, now func() time.Time, m *metrics.MetricsWriter, log *slog.Logger) *prober {
	return &prober{store: st, retries: st.AuthRetries, tier: tier, now: now, m: m, log: log, interval: t.ProbeInterval, timeout: t.IOTimeout,
		logEvery: t.LogEvery, kick: make(chan struct{}, 1)}
}

// request asks for a result whose probe started at or after after, delivered on ch. It never
// blocks: a result that already qualifies is sent at once.
func (p *prober) request(after time.Time, ch chan probeResult) {
	p.mu.Lock()
	if !p.last.started.IsZero() && !p.last.started.Before(after) {
		r := p.last
		p.mu.Unlock()
		deliver(ch, r)
		return
	}
	p.waiters = append(p.waiters, probeWaiter{after: after, ch: ch})
	p.mu.Unlock()
	select {
	case p.kick <- struct{}{}:
	default:
	}
}

// latest is the newest result: the readiness view, and the epoch an import records when it
// succeeded (§6.6 rule 1; while the raw tier's /metrics fails, no lane imports, R12).
func (p *prober) latest() probeResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.last
}

// deliver replaces whatever is buffered on a cap-1 channel with r: the newest result wins.
func deliver(ch chan probeResult, r probeResult) {
	for {
		select {
		case ch <- r:
			return
		default:
		}
		select {
		case <-ch:
		default:
		}
	}
}

// run probes every interval, and at once whenever a waiter needs a newer result.
func (p *prober) run(ctx context.Context) {
	tick := time.NewTicker(p.interval)
	defer tick.Stop()
	for {
		p.probe(ctx)
		p.mu.Lock()
		pending := len(p.waiters) > 0
		p.mu.Unlock()
		if pending {
			select {
			case <-ctx.Done():
				return
			default:
				continue
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-p.kick:
		case <-tick.C:
		}
	}
}

func (p *prober) probe(ctx context.Context) {
	started := p.now()
	pctx, cancel := context.WithTimeout(ctx, p.timeout)
	u, err := p.store.Usage(pctx, p.tier)
	cancel()
	if ctx.Err() != nil {
		return
	}
	r := probeResult{started: started, epoch: u.StartUnix, readOnly: u.ReadOnly, dataBytes: u.DataBytes, err: err}
	switch {
	case err != nil:
		p.log.Debug("metric store probe failed", slog.String("tier", p.tier.String()), slog.Any("error", err))
	case p.tier == metricstore.Rollup:
		p.accountRollup(u)
	default:
		p.account(u)
	}
	if p.tier == metricstore.Raw {
		p.accountAuthRetries() // client-wide: the raw prober alone exports it (L2-M1-B03 D28)
	}
	p.mu.Lock()
	p.last = r
	var keep []probeWaiter
	var answer []chan probeResult
	for _, w := range p.waiters {
		if started.Before(w.after) {
			keep = append(keep, w)
		} else {
			answer = append(answer, w.ch)
		}
	}
	p.waiters = keep
	p.mu.Unlock()
	for _, ch := range answer {
		deliver(ch, r)
	}
}

// account keeps store_errors{restarted} and samples_dropped{too_old, too_new} (D13, §6.9): the raw
// tier is written only by the writer, so its ignored-row counters' increase is exactly the
// writer's loss. A restart or a counter below its baseline re-baselines without counting.
func (p *prober) account(u metricstore.Usage) {
	if p.epoch != 0 && u.StartUnix != p.epoch {
		p.m.StoreErrorsTotal.With(errRestarted).Inc()
		p.log.Warn("raw tier restarted", slog.Int64("previous_start", p.epoch), slog.Int64("start", u.StartUnix))
		p.haveBase = false
	}
	p.epoch = u.StartUnix
	if !p.haveBase {
		p.small, p.big, p.haveBase = u.IgnoredSmallTimestamp, u.IgnoredBigTimestamp, true
		return
	}
	var dropped uint64
	for _, c := range []struct {
		now    uint64
		base   *uint64
		reason string
	}{{u.IgnoredSmallTimestamp, &p.small, dropTooOld}, {u.IgnoredBigTimestamp, &p.big, dropTooNew}} {
		if c.now > *c.base {
			p.m.SamplesDroppedTotal.With(c.reason).Add(c.now - *c.base)
			dropped += c.now - *c.base
		}
		*c.base = c.now
	}
	if now := p.now(); dropped > 0 && (p.lastDropLog.IsZero() || now.Sub(p.lastDropLog) >= p.logEvery) {
		p.lastDropLog = now
		p.log.Error("raw tier ignored samples outside its retention window", slog.Uint64("samples", dropped))
	}
}

// accountRollup counts a rollup tier restart once (L2-M1-B03 §6.8). Its ignored-row counters are
// not read: rollup stamps lie between 1970 and now − the delay, inside 100y and -futureRetention.
func (p *prober) accountRollup(u metricstore.Usage) {
	if p.epoch != 0 && u.StartUnix != p.epoch {
		p.m.RollupErrorsTotal.With(errRestarted).Inc()
		p.log.Warn("rollup tier restarted", slog.Int64("previous_start", p.epoch), slog.Int64("start", u.StartUnix))
	}
	p.epoch = u.StartUnix
}

// accountAuthRetries exports the client's own count of 401s retried once (B01 D2), with the
// deleter's (L2-M1-B04 D12), by delta.
func (p *prober) accountAuthRetries() {
	if n := p.retries(); n > p.authRetries {
		p.m.StoreAuthRetriesTotal.Add(n - p.authRetries)
		p.authRetries = n
	}
}

// readiness maps the newest result to its tier's check: store or rollup (D19; L2-M1-B03 D12).
func (r probeResult) readiness(now time.Time, maxAge time.Duration) string {
	switch {
	case r.started.IsZero():
		return checkStarting
	case errors.Is(r.err, metricstore.ErrAuth):
		return checkAuth
	case r.err != nil:
		return checkUnavailable
	case now.Sub(r.started) > maxAge:
		return checkStale
	case r.readOnly:
		return checkReadOnly
	}
	return checkOK
}
