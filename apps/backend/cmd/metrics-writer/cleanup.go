package main

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/logging"
)

// The lane's cleanup half (spec L2-M1-B04 §6.3-§6.5). A removed container is deleted from both
// tiers once the rollup has finished the window holding its last sample (D5): by the retention
// (METRICS_REMOVED_RETENTION after its removal) or by the budget (the oldest removal across hosts
// while the rollup tier is over METRICS_ROLLUP_MAX_DISK, D4). A pass runs one store call per job on
// the lane's own I/O worker (D23) — a month discovery, a raw delete, a rollup delete per container,
// then one force merge per rollup month (D10; the raw tier is bounded by its retention) — and drops
// the container's record once both deletes succeeded (D7).

// cleanupScanStep is the discovery query's window and step: a UTC day, so no window spans two
// months (§6.5).
const cleanupScanStep = 24 * time.Hour

// cleanupScanPoints bounds the discovery query at the store's -search.maxPointsPerTimeseries.
const cleanupScanPoints = 30000

type cleanPhase uint8

const (
	phaseDiscover cleanPhase = iota
	phaseRaw
	phaseRollup
	phaseMerge // a result only: one month's merge
)

// cleanPass is one retention or budget pass in progress, loop-owned (§6.4).
type cleanPass struct {
	reason string                 // reasonRetention | reasonBudget
	ids    []string               // ≤ CleanupBatch (budget: exactly 1), oldest removal first, snapshotted
	next   int                    // ids[:next] finished: deleted, skipped or refused
	phase  cleanPhase             // of ids[next]
	seenNs int64                  // ids[next]'s last_seen when its discovery was issued (D7)
	months map[time.Time]struct{} // rollup UTC month starts to merge
	merge  []time.Time            // once next == len(ids): months left, ascending
}

func newCleanPass(reason string, ids []string) *cleanPass {
	return &cleanPass{reason: reason, ids: ids, months: map[time.Time]struct{}{}}
}

// advance finishes ids[next]; after the last one the pass's months are fixed, ascending.
func (p *cleanPass) advance() {
	p.next, p.phase = p.next+1, phaseDiscover
	if p.next == len(p.ids) {
		p.merge = slices.SortedFunc(maps.Keys(p.months), time.Time.Compare)
	}
}

func (p *cleanPass) finished() bool { return p.next >= len(p.ids) && len(p.merge) == 0 }

// eligible is D5: a removed container that was never sampled, or whose last window the host's
// rollup watermark has passed — so no rollup step will visit it again.
func (l *lane) eligible(r *record) bool {
	if r.GetRemovedUnixNano() <= 0 {
		return false
	}
	seen, w := r.GetLastSeenUnixNano(), l.doc.rollupWatermarkNs
	return seen == 0 || (w > 0 && w >= ceilR(seen, l.rNs()))
}

// due is D14: eligible and removed at least METRICS_REMOVED_RETENTION ago, by the agent's clock.
func (l *lane) due(r *record, now time.Time) bool {
	ret := l.w.cleanCfg.RemovedRetention
	return ret > 0 && l.eligible(r) && now.UnixNano()-r.GetRemovedUnixNano() >= int64(ret)
}

// budgetCandidate is the lane's report (§6.3): its eligible, sampled removed container with the
// oldest removal (ties by id), and whether it tracks any removed, sampled container.
func (l *lane) budgetCandidate() budgetCand {
	var c budgetCand
	for id, r := range l.doc.records {
		removed := r.GetRemovedUnixNano()
		if removed <= 0 || r.GetLastSeenUnixNano() <= 0 {
			continue
		}
		c.tracked = true
		if l.eligible(r) && (c.oldestNs == 0 || removed < c.oldestNs || (removed == c.oldestNs && id < c.id)) {
			c.oldestNs, c.id = removed, id
		}
	}
	return c
}

// cleanPlan runs after rollPlan and before publish: it refreshes the lane's budget candidate when
// the document changed, then starts a retention pass at the load and every CleanupEvery (D24), or
// else a budget pass when the budget hands this lane the lease. A due container that was never
// sampled holds no series: its record is dropped with no store call, uncounted (D16).
func (l *lane) cleanPlan(now time.Time) {
	cc := l.w.cleanCfg
	if !cc.enabled() || !l.doc.loaded || l.draining || l.w.abandoned.Load() || l.clean != nil {
		return
	}
	if cc.RollupMaxDisk > 0 && (!l.candOK || l.candGen != l.doc.gen) {
		c := l.budgetCandidate()
		l.w.budget.report(l.host, c)
		l.candID, l.candGen, l.candOK = c.id, l.doc.gen, true
	}
	if cc.RemovedRetention > 0 && (!now.Before(l.cleanAt) || l.cleanMore) {
		var due []*record
		for id, r := range l.doc.records {
			switch {
			case !l.due(r, now):
			case r.GetLastSeenUnixNano() == 0:
				l.doc.drop(id)
			default:
				due = append(due, r)
			}
		}
		slices.SortFunc(due, func(a, b *record) int {
			return cmp.Or(cmp.Compare(a.GetRemovedUnixNano(), b.GetRemovedUnixNano()), strings.Compare(a.GetContainerId(), b.GetContainerId()))
		})
		l.cleanMore = len(due) > l.w.t.CleanupBatch
		l.cleanAt = now.Add(l.w.t.CleanupEvery)
		if len(due) > 0 {
			ids := make([]string, 0, min(len(due), l.w.t.CleanupBatch))
			for _, r := range due[:min(len(due), l.w.t.CleanupBatch)] {
				ids = append(ids, r.GetContainerId())
			}
			l.clean = newCleanPass(reasonRetention, ids)
			return
		}
	}
	if cc.RollupMaxDisk > 0 && l.w.budget.claim(l.host, now, l.w.rprober.latest()) {
		l.clean = newCleanPass(reasonBudget, []string{l.candID})
	}
}

// cleanable re-checks ids[next] before its first call: still present, removed, eligible and
// sampled, and for retention still due (D24).
func (l *lane) cleanable(p *cleanPass, id string, now time.Time) bool {
	r := l.doc.records[id]
	if r == nil || r.GetLastSeenUnixNano() <= 0 || !l.eligible(r) {
		return false
	}
	return p.reason != reasonRetention || l.due(r, now)
}

// cleanNext issues the pass's next call (§6.4): the worker idle, both tiers' newest probes ok, and
// a cleanup slot taken without waiting — no slot means a later try, so no lane waits on another
// host's cleanup (D11, invariant 9).
func (l *lane) cleanNext(now time.Time) {
	p := l.clean
	if p == nil || l.ioBusy || l.draining || l.w.abandoned.Load() || now.Before(l.cleanRetryAt) {
		return
	}
	if !l.w.prober.latest().ok() || !l.w.rprober.latest().ok() {
		return
	}
	for p.next < len(p.ids) && p.phase == phaseDiscover && !l.cleanable(p, p.ids[p.next], now) {
		p.advance()
	}
	if p.finished() {
		l.endClean(now)
		return
	}
	select {
	case l.w.cleanSlots <- struct{}{}:
	default:
		return
	}
	l.lastIO = ioClean
	l.issue(l.cleanJob(p))
}

// cleanJob is the pass's next store call; it releases the cleanup slot its issuer took.
func (l *lane) cleanJob(p *cleanPass) func(context.Context) ioResult {
	del, release := l.w.d.Deleter, func() { <-l.w.cleanSlots }
	if p.next >= len(p.ids) {
		month := p.merge[0]
		return func(ctx context.Context) ioResult {
			defer release()
			return ioResult{kind: ioClean, phase: phaseMerge, err: del.ForceMerge(ctx, metricstore.Rollup, month)}
		}
	}
	scope := metricstore.Scope{HostID: l.host, ContainerID: p.ids[p.next]}
	switch p.phase {
	case phaseRaw, phaseRollup:
		tier, phase := metricstore.Raw, p.phase
		if phase == phaseRollup {
			tier = metricstore.Rollup
		}
		return func(ctx context.Context) ioResult {
			defer release()
			return ioResult{kind: ioClean, phase: phase, err: del.Delete(ctx, tier, scope)}
		}
	}
	p.seenNs = l.doc.records[scope.ContainerID].GetLastSeenUnixNano()
	lastEnd := ceilR(p.seenNs, l.rNs())
	st, caller, q := l.w.d.Store, "cleanup:"+l.host, discoveryQuery(scope, lastEnd)
	return func(ctx context.Context) ioResult {
		defer release()
		series, err := st.QueryRange(ctx, caller, metricstore.Rollup, q)
		if err != nil {
			return ioResult{kind: ioClean, phase: phaseDiscover, err: err}
		}
		return ioResult{kind: ioClean, phase: phaseDiscover, months: discoveredMonths(series, lastEnd)}
	}
}

// discoveryQuery is §6.5: last_over_time of the rollup CPU counter — present for every sampled
// container — over UTC days, ending at the first midnight at or after the container's last window
// and reaching back at most 30,000 days (about 82 years) or to the epoch.
func discoveryQuery(scope metricstore.Scope, lastEndNs int64) metricstore.RangeQuery {
	day := int64(cleanupScanStep / time.Second)
	end := (lastEndNs + int64(time.Second) - 1) / int64(time.Second)
	end = (end + day - 1) / day * day
	return metricstore.RangeQuery{Func: metricstore.LastOverTime, Name: rollupCPU, Scope: scope,
		Window: cleanupScanStep, Step: cleanupScanStep,
		Start: time.Unix(max(0, end-(cleanupScanPoints-1)*day), 0), End: time.Unix(end, 0)}
}

// discoveredMonths is every UTC month a returned day (t − 1d, t] touches — t − 1 ms's and t's —
// with the month of the last window, ascending and once each; months before 1970 have no partition.
func discoveredMonths(series []metricstore.Series, lastEndNs int64) []time.Time {
	set := map[time.Time]struct{}{monthStart(time.Unix(0, lastEndNs)): {}}
	for _, s := range series {
		for _, p := range s.Samples {
			t := time.UnixMilli(p.UnixMilli)
			set[monthStart(t.Add(-time.Millisecond))], set[monthStart(t)] = struct{}{}, struct{}{}
		}
	}
	maps.DeleteFunc(set, func(m time.Time, _ struct{}) bool { return m.Year() < 1970 })
	return slices.SortedFunc(maps.Keys(set), time.Time.Compare)
}

func monthStart(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// onClean applies one call's result (§6.4, D27). A refused discovery or delete skips that container
// for the pass and keeps its record; a refused merge drops that month. Any other failure holds the
// pass at that call and retries it with backoff; a budget pass keeps its lease meanwhile.
func (l *lane) onClean(ctx context.Context, r ioResult, now time.Time) {
	p := l.clean
	if p == nil {
		return
	}
	if r.err != nil {
		if ctx.Err() != nil || errors.Is(r.err, context.Canceled) {
			return
		}
		reason := cleanupReason(r.err)
		l.w.m.CleanupErrorsTotal.With(reason).Inc()
		switch {
		case reason == errRefused && r.phase == phaseMerge:
			p.merge = p.merge[1:]
			l.log.Error("rollup tier refused a cleanup merge; the month is skipped", slog.Any("error", r.err))
		case reason == errRefused:
			l.log.Error("cleanup refused for a container; it is kept and tried again next pass",
				logging.ContainerID(p.ids[p.next]), slog.String("reason", p.reason), slog.Any("error", r.err))
			p.advance()
		default:
			l.cleanRetryAt = now.Add(l.nextCleanBackoff())
			if l.lastCleanWarn.IsZero() || now.Sub(l.lastCleanWarn) >= l.w.t.LogEvery {
				l.lastCleanWarn = now
				l.log.Warn("cleanup store call failed; holding the pass and retrying", slog.String("reason", p.reason), slog.Any("error", r.err))
			}
			return
		}
		if p.finished() {
			l.endClean(now)
		}
		return
	}
	l.cleanBackoff = 0
	switch r.phase {
	case phaseDiscover:
		for _, m := range r.months {
			p.months[m] = struct{}{}
		}
		p.phase = phaseRaw
	case phaseRaw:
		p.phase = phaseRollup
	case phaseRollup:
		id := p.ids[p.next]
		rec := l.doc.records[id]
		removed := rec.GetRemovedUnixNano()
		l.w.m.CleanupDeletedTotal.With(l.host, p.reason).Inc()
		if rec != nil && rec.GetLastSeenUnixNano() == p.seenNs {
			l.doc.drop(id)
		}
		attrs := []any{logging.ContainerID(id), slog.Int64("removed_unix", removed/int64(time.Second)), slog.String("reason", p.reason)}
		if p.reason == reasonBudget {
			l.log.Info("removed container's series deleted from both tiers for the rollup budget", attrs...)
		} else {
			l.log.Debug("removed container's series deleted from both tiers", attrs...)
		}
		p.advance()
	case phaseMerge:
		p.merge = p.merge[1:]
	}
	if p.finished() {
		l.endClean(now)
	}
}

// endClean ends the pass; a budget pass hands the lease back to settle (D10).
func (l *lane) endClean(now time.Time) {
	p := l.clean
	l.clean = nil
	if p.reason == reasonBudget {
		l.w.budget.done(now)
	}
}

// cleanupReason is D27's map, in its order.
func cleanupReason(err error) string {
	switch {
	case errors.Is(err, metricstore.ErrBusy):
		return errBusy
	case errors.Is(err, metricstore.ErrQueryTimeout):
		return errTimeout
	case errors.Is(err, metricstore.ErrAuth):
		return errAuth
	case errors.Is(err, metricstore.ErrInvalidRequest):
		return errRefused
	}
	return errUnavailable
}

func (l *lane) nextCleanBackoff() time.Duration {
	if l.cleanBackoff == 0 {
		l.cleanBackoff = l.w.t.RetryBase
	} else {
		l.cleanBackoff = min(2*l.cleanBackoff, l.w.t.RetryCap)
	}
	return l.cleanBackoff
}

// cleanWakes adds cleanup's due times to nextWake. The budget needs none: nextWake is at most 1 s.
func (l *lane) cleanWakes(now time.Time, at func(time.Time)) {
	cc := l.w.cleanCfg
	if !cc.enabled() {
		return
	}
	at(l.cleanRetryAt)
	switch {
	case l.clean != nil:
		if !l.ioBusy { // waiting for a probe or a cleanup slot
			at(now.Add(l.w.t.ProbeInterval))
		}
	case cc.RemovedRetention > 0 && l.cleanMore:
		at(now.Add(time.Millisecond))
	case cc.RemovedRetention > 0:
		at(l.cleanAt)
	}
}
