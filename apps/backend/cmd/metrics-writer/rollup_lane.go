package main

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
)

// The lane's rollup half (spec L2-M1-B03 §6.3, §6.6). The loop plans one step at a time — whole
// windows (from, to] once to + METRICS_ROLLUP_DELAY has passed — runs its jobs on the lane's own
// I/O worker, and moves the host's rollup watermark only through its document, after the rollup
// tier holds the step durably (D7). Late samples are waited for before a step exports, and counted
// once it has (D19); a host behind the raw retention skips ahead, counted (D20).

// maxEmptySteps bounds the steps with nothing to visit that one rollPlan call advances (D24).
const maxEmptySteps = 1000

// rollStep is one step in progress (§6.6).
type rollStep struct {
	from, to int64     // ns; the windows (from, to]
	ids      []string  // the visit set: records seen after from, by id, snapshotted at creation
	next     int       // ids[:next] are done: written or refused
	epoch    int64     // the rollup tier's epoch at the step's first import; 0 before it
	imported bool      // a rollup import of this step returned 2xx
	t2       time.Time // the step's newest rollup-import 2xx
	done     bool      // every id visited; waits for durability when imported
}

// visEntry is an import of samples old enough for a due window, until export surely sees them.
type visEntry struct {
	oldestNs int64
	until    time.Time
}

func (l *lane) rNs() int64 { return int64(l.w.rc.Resolution) }

// horizon is the oldest window end a step may read: the raw retention edge plus the guard (D20).
func (l *lane) horizon(now time.Time) int64 {
	return ceilR(now.UnixNano()-int64(l.w.rc.RawRetention)+int64(l.w.t.RollupRetentionGuard), l.rNs())
}

// rollStart is the next step's from (§6.3, D8): the watermark once there is one; else the start
// frozen at the first step; else, for a fresh document, the window before the oldest sample applied
// this run; else, for a document with earlier ingest, the horizon. Both positioned starts are raised
// to the horizon and never counted. ok is false while there is nothing to start from.
func (l *lane) rollStart(now time.Time) (from int64, basis string, ok bool) {
	switch {
	case l.doc.rollupWatermarkNs > 0:
		return l.doc.rollupWatermarkNs, "", true
	case l.rollStartNs != 0:
		return l.rollStartNs, "", true
	case l.freshDoc && l.oldestApplied > 0:
		return max(ceilR(l.oldestApplied, l.rNs())-l.rNs(), l.horizon(now)), "first_sample", true
	case !l.freshDoc && l.doc.loaded:
		return l.horizon(now), "horizon", true
	}
	return 0, "", false
}

// rollCursor is what a late sample is measured against (D19-3): the step's end while one exists,
// else the effective watermark, else 0.
func (l *lane) rollCursor() int64 {
	switch {
	case l.roll != nil:
		return l.roll.to
	case l.doc.rollupWatermarkNs > 0:
		return l.doc.rollupWatermarkNs
	}
	return l.rollStartNs
}

// stepTo is the end of the step starting at from: n = max(1, RollupChunk / R) whole windows, the
// first ending at the smallest multiple of R above from (D24; a from off the grid clips the first
// window, D6).
func (l *lane) stepTo(from int64) int64 {
	r := l.rNs()
	return ceilR(from+1, r) + (max(1, int64(l.w.t.RollupChunk)/r)-1)*r
}

// rollPlan skips ahead past the raw retention (D20), then creates the next due step, advancing
// through steps with nothing to visit without I/O (D24). A step is created only while the guards
// hold: no late sample for its windows still on its way to the raw tier or not yet visible (G1,
// G2), and the lane is loaded, not draining and not backing off (G3).
func (l *lane) rollPlan(now time.Time) {
	l.rollMore = false
	l.lateVis = slices.DeleteFunc(l.lateVis, func(v visEntry) bool { return !now.Before(v.until) })
	if l.roll != nil || !l.doc.loaded || l.draining || l.w.abandoned.Load() || now.Before(l.rollRetryAt) {
		return
	}
	r, h := l.rNs(), l.horizon(now)
	if w := l.doc.rollupWatermarkNs; w > 0 && w < h {
		windows := (h - w + r - 1) / r
		l.w.m.RollupGapWindowsTotal.With(l.host).Add(uint64(windows)) //nolint:gosec // G115: h > w
		l.doc.advanceWatermark(h)
		l.log.Warn("rollup skipped ahead past the raw tier's retention", slog.Int64("windows", windows),
			slog.Int64("from_unix", w/int64(time.Second)), slog.Int64("to_unix", h/int64(time.Second)))
	}
	if l.doc.rollupWatermarkNs == 0 && l.rollStartNs != 0 && l.rollStartNs < h {
		l.rollStartNs = h // a positioned start is raised to the horizon, never counted (D8)
	}
	for range maxEmptySteps {
		from, basis, ok := l.rollStart(now)
		if !ok {
			return
		}
		to := l.stepTo(from)
		if now.UnixNano() < to+int64(l.w.rc.Delay) || !l.rollGuards(to) {
			return
		}
		if basis != "" {
			l.rollStartNs = from
			l.log.Info("rollup positioned", slog.Int64("start_unix", from/int64(time.Second)), slog.String("basis", basis))
		}
		var ids []string
		for _, id := range slices.Sorted(maps.Keys(l.doc.records)) {
			if l.doc.records[id].GetLastSeenUnixNano() > from {
				ids = append(ids, id)
			}
		}
		if len(ids) > 0 {
			l.roll = &rollStep{from: from, to: to, ids: ids}
			return
		}
		l.doc.advanceWatermark(to)
	}
	l.rollMore = true
}

// rollGuards are G1 and G2 for a step ending at to (D19-1): no item holding a sample at or before
// to is still on its way into the document — queued, importing, or imported and not yet applied, so
// its container is in the visit set — and no such import is younger than RollupVisibleWait.
func (l *lane) rollGuards(to int64) bool {
	for _, it := range l.items {
		if o := it.conv.oldestNs; o > 0 && o <= to && it.state < stApplied {
			return false
		}
	}
	for _, v := range l.lateVis {
		if v.oldestNs <= to {
			return false
		}
	}
	return true
}

// rollNext issues the step's next job (G4): the worker idle, both tiers' newest probes ok — the
// rollup tier's epoch rides the job — and a rollup slot taken without waiting; no slot means a
// later try, so no lane ever waits on another host's rollup (D10, invariant 9).
func (l *lane) rollNext(now time.Time) {
	s := l.roll
	if s == nil || s.done || l.ioBusy || l.draining || l.w.abandoned.Load() || now.Before(l.rollRetryAt) {
		return
	}
	rp := l.w.rprober.latest()
	if !l.w.prober.latest().ok() || !rp.ok() {
		return
	}
	select {
	case l.w.slots <- struct{}{}:
	default:
		return
	}
	ids := s.ids[s.next:min(s.next+l.w.t.RollupJobContainers, len(s.ids))]
	l.lastIO = ioRollup
	l.issue(l.rollupJob(s, ids, rp.epoch))
}

// onRollup takes a job's result (§6.6). A failed job is counted, backs off and is redone; a
// refused container is counted and skipped. A step whose imports span a rollup tier restart is
// written again from its first container. A finished step with nothing imported advances the
// watermark at once; one with imports waits for rollDurable.
func (l *lane) onRollup(ctx context.Context, r ioResult, now time.Time) {
	s := l.roll
	if s == nil {
		return
	}
	if r.err != nil {
		if ctx.Err() != nil || errors.Is(r.err, context.Canceled) {
			return
		}
		reason := errUnavailable
		switch {
		case errors.Is(r.err, metricstore.ErrBusy):
			reason = errBusy
		case errors.Is(r.err, metricstore.ErrQueryTimeout):
			reason = errTimeout
		case errors.Is(r.err, metricstore.ErrAuth):
			reason = errAuth
		}
		l.w.m.RollupErrorsTotal.With(reason).Inc()
		l.rollRetryAt = now.Add(l.nextRollBackoff())
		if l.lastRollWarn.IsZero() || now.Sub(l.lastRollWarn) >= l.w.t.LogEvery {
			l.lastRollWarn = now
			l.log.Warn("rollup step failed; holding the watermark and retrying", slog.Any("error", r.err))
		}
		return
	}
	if r.refused > 0 {
		l.w.m.RollupErrorsTotal.With(errRefused).Add(uint64(r.refused)) //nolint:gosec // G115: a count ≥ 0
	}
	s.next += r.n
	if r.imported {
		switch {
		case s.epoch == 0:
			s.epoch = r.epoch
		case r.epoch != s.epoch:
			s.next, s.imported, s.t2, s.epoch = 0, false, time.Time{}, 0
			l.log.Warn("rollup tier epoch changed, the step is written again")
			return
		}
		s.imported = true
		if r.end.After(s.t2) {
			s.t2 = r.end
		}
	}
	l.rollBackoff = 0
	if s.next < len(s.ids) {
		return
	}
	s.done = true
	l.log.Debug("rollup step written", slog.Int64("from_unix", s.from/int64(time.Second)), slog.Int64("to_unix", s.to/int64(time.Second)),
		slog.Int("containers", len(s.ids)))
	if !s.imported {
		l.doc.advanceWatermark(s.to)
		l.roll = nil
	}
}

// rollDurable is D7: once the step's last rollup import is W past its 2xx, it asks the rollup
// tier's prober for a result started at or after then. That probe showing the epoch the step
// recorded advances the watermark; another epoch means the tier restarted, and the step is written
// again from the watermark (the rewrite is identical and collapses to one point per window).
func (l *lane) rollDurable(now time.Time) {
	s := l.roll
	if s == nil || !s.done || !s.imported {
		return
	}
	due := s.t2.Add(l.w.t.DurableWait)
	if now.Before(due) {
		return
	}
	p := l.lastRollProbe
	if !p.ok() || p.started.Before(due) {
		l.wantRollProbe(due, now)
		return
	}
	l.roll = nil
	if p.epoch != s.epoch {
		l.log.Warn("rollup tier epoch changed, the step is written again", slog.Int64("probe_epoch", p.epoch))
		return
	}
	l.doc.advanceWatermark(s.to)
}

// wantRollProbe is wantProbe's twin on the rollup tier's prober.
func (l *lane) wantRollProbe(after, now time.Time) {
	if l.rollProbing || now.Before(l.rollProbeRetryAt) {
		return
	}
	if p := l.lastRollProbe; !p.ok() && !p.started.IsZero() && !p.started.Before(after) {
		after = p.started.Add(time.Nanosecond)
	}
	l.rollProbing = true
	l.w.rprober.request(after, l.rprobes)
}

func (l *lane) onRollProbe(r probeResult, now time.Time) {
	l.rollProbing = false
	if r.started.Before(l.lastRollProbe.started) {
		return
	}
	l.lastRollProbe = r
	if !r.ok() {
		l.rollProbeRetryAt = now.Add(l.w.t.ProbeInterval)
	}
}

func (l *lane) nextRollBackoff() time.Duration {
	if l.rollBackoff == 0 {
		l.rollBackoff = l.w.t.RetryBase
	} else {
		l.rollBackoff = min(2*l.rollBackoff, l.w.t.RetryCap)
	}
	return l.rollBackoff
}

// rollWakes adds the rollup's due times to nextWake.
func (l *lane) rollWakes(now time.Time, at func(time.Time)) {
	at(l.rollRetryAt)
	at(l.rollProbeRetryAt)
	for _, v := range l.lateVis {
		at(v.until)
	}
	switch s := l.roll; {
	case l.rollMore:
		at(now.Add(time.Millisecond))
	case s == nil:
		if from, _, ok := l.rollStart(now); ok {
			at(time.Unix(0, l.stepTo(from)).Add(l.w.rc.Delay))
		}
	case s.done && s.imported:
		at(s.t2.Add(l.w.t.DurableWait))
	case !l.ioBusy: // waiting for a probe or a rollup slot
		at(now.Add(l.w.t.ProbeInterval))
	}
}

// pointsAtOrBelow counts the points of series stamped at or before ms.
func pointsAtOrBelow(series []metricstore.Series, ms int64) uint64 {
	var n uint64
	for _, s := range series {
		for _, p := range s.Samples {
			if p.UnixMilli <= ms {
				n++
			}
		}
	}
	return n
}
