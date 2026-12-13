package main

import (
	"log/slog"
	"sync"
	"time"

	"github.com/asadawan01/frondro/packages/metrics"
)

// budgetCand is one lane's report to the budget (spec L2-M1-B04 §6.6): its eligible removed,
// sampled container with the oldest removal, and whether it tracks any removed, sampled container
// at all, eligible or still waiting for its rollup.
type budgetCand struct {
	oldestNs int64 // the candidate's removed_unix_nano; 0 = none
	id       string
	tracked  bool
}

// budget is the rollup tier's budget across hosts (D4): the order is process-wide, the work stays
// on each host's lane. It holds one candidate per lane with a loaded document — at most MaxHosts,
// since lanes live for the run — and a lease: one budget pass at a time, then BudgetSettle before
// the next decision, which also needs a rollup probe that started after the settle (D10). Lanes
// call it without blocking and it does no I/O; whichever lane calls claim evaluates the gauge and
// the warning (D2).
type budget struct {
	max           uint64 // bytes; 0 = no budget
	settle, lease time.Duration
	m             *metrics.MetricsWriter
	log           *slog.Logger
	logEvery      time.Duration

	mu       sync.Mutex
	cands    map[string]budgetCand
	until    time.Time // no claim before it, and the probe must have started at or after it
	lastWarn time.Time
}

func newBudget(maxBytes uint64, t tuning, m *metrics.MetricsWriter, log *slog.Logger) *budget {
	return &budget{max: maxBytes, settle: t.BudgetSettle, lease: t.BudgetLease, m: m, log: log, logEvery: t.LogEvery,
		cands: map[string]budgetCand{}}
}

// report replaces host's candidate.
func (b *budget) report(host string, c budgetCand) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cands[host] = c
}

// claim is true when host may run the next budget pass, and takes the lease: the rollup tier's
// newest probe p shows DataBytes over the budget, no pass is in flight or settling, and host holds
// the oldest removal across every lane (ties by host_id). With no candidate anywhere and nothing
// waiting for its rollup, the tier is over budget with only running containers: the gauge is 1
// and a rate-limited Warn says so.
func (b *budget) claim(host string, now time.Time, p probeResult) bool {
	if b.max == 0 || !p.ok() {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.dataBytes <= b.max {
		b.m.RollupBudgetExceeded.Set(0)
		return false
	}
	if now.Before(b.until) || p.started.Before(b.until) {
		return false
	}
	minHost, tracked := "", false
	var oldest int64
	for h, c := range b.cands {
		tracked = tracked || c.tracked
		if c.oldestNs > 0 && (minHost == "" || c.oldestNs < oldest || (c.oldestNs == oldest && h < minHost)) {
			minHost, oldest = h, c.oldestNs
		}
	}
	if minHost == "" {
		if tracked { // removed containers still wait for their rollup: not "only running containers"
			b.m.RollupBudgetExceeded.Set(0)
			return false
		}
		b.m.RollupBudgetExceeded.Set(1)
		if b.lastWarn.IsZero() || now.Sub(b.lastWarn) >= b.logEvery {
			b.lastWarn = now
			b.log.Warn("rollup tier over its budget and no removed container is left to delete",
				slog.Uint64("data_bytes", p.dataBytes), slog.Uint64("budget_bytes", b.max))
		}
		return false
	}
	b.m.RollupBudgetExceeded.Set(0)
	if minHost != host {
		return false
	}
	b.until = now.Add(b.lease)
	return true
}

// done ends the lease: the next decision waits BudgetSettle, and a probe started after it.
func (b *budget) done(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.until = now.Add(b.settle)
}
