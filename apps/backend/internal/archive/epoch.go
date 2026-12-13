package archive

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/packages/metrics"
)

// probeResult is one store status reading and when it started. A lane trusts it only for events
// before started: "a probe that started after the 2xx" (D6).
type probeResult struct {
	started  time.Time
	epoch    int64 // vm_app_start_timestamp: compared for equality only (gotcha 2)
	readOnly bool
	err      error
}

func (r probeResult) ok() bool { return r.err == nil && !r.started.IsZero() }

type probeWaiter struct {
	after time.Time
	ch    chan probeResult // the lane's cap-1 channel
}

// prober is the process's one store prober (spec §6.4). A lane posts "a result that started at
// or after t" without blocking; the prober runs one Status at a time and answers each waiter with
// the first result that qualifies. It takes no host input, so no host can slow it for another
// (invariant 9). It also keeps the restart and dropped-rows counters and the readiness view.
type prober struct {
	store logstore.Prober
	now   func() time.Time
	m     *metrics.Archiver
	log   *slog.Logger
	kick  chan struct{}

	mu      sync.Mutex
	last    probeResult
	waiters []probeWaiter

	// run-goroutine state
	epoch       int64
	baseline    uint64
	haveBase    bool
	lastDropLog time.Time
}

func newProber(store logstore.Prober, now func() time.Time, m *metrics.Archiver, log *slog.Logger) *prober {
	return &prober{store: store, now: now, m: m, log: log, kick: make(chan struct{}, 1)}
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

// latest is the readiness view.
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

// run probes every probeInterval, and at once whenever a waiter needs a newer result.
func (p *prober) run(ctx context.Context) {
	tick := time.NewTicker(probeInterval)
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
	pctx, cancel := context.WithTimeout(ctx, ioTimeout)
	st, err := p.store.Status(pctx)
	cancel()
	if ctx.Err() != nil {
		return
	}
	r := probeResult{started: started, epoch: st.StartUnix, readOnly: st.ReadOnly, err: err}
	if err == nil {
		p.account(st)
	} else {
		p.log.Debug("store probe failed", slog.Any("error", err))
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

// account keeps archive_store_errors_total's restarted and dropped reasons (spec §6.4).
func (p *prober) account(st logstore.StoreStatus) {
	if p.epoch != 0 && st.StartUnix != p.epoch {
		p.m.StoreErrorsTotal.With("restarted").Inc()
		p.log.Warn("log store restarted", slog.Int64("previous_start", p.epoch), slog.Int64("start", st.StartUnix))
		p.haveBase = false
	}
	p.epoch = st.StartUnix
	if !p.haveBase || st.Dropped < p.baseline {
		p.baseline, p.haveBase = st.Dropped, true
		return
	}
	if d := st.Dropped - p.baseline; d > 0 {
		p.m.StoreErrorsTotal.With("dropped").Add(d)
		p.baseline = st.Dropped
		if now := p.now(); p.lastDropLog.IsZero() || now.Sub(p.lastDropLog) >= logEveryInterval {
			p.lastDropLog = now
			p.log.Error("log store dropped rows", slog.Uint64("dropped", d))
		}
	}
}
