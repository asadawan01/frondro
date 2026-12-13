package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

type itemState uint8

// An item's states (spec §6.6): queued ──2xx──▶ held ──durable──▶ ready ──apply──▶ applied
// ──published──▶ settled. A batch with nothing to import, or one the store refused, is ready at once.
const (
	stQueued    itemState = iota // waits for its import, or its re-import after a restart
	stImporting                  // its one import is in flight
	stHeld                       // imported at t2 under epoch: waits for W and a probe started ≥ t2 + W
	stReady                      // durable (or nothing to import, or refused): applies once the document loads
	stApplied                    // in the document at gen: settles once a published document reaches gen
)

// item is one admitted delivery, kept until it is acked or terminated.
type item struct {
	msg          natsjs.Msg
	seq          uint64 // md.Sequence.Stream: a copy of it is recognised by it (D26)
	resolutionMs uint32
	conv         converted

	state   itemState
	t2      time.Time // the import's 2xx
	epoch   int64     // the raw tier's start time when the import was issued
	refused error     // ErrInvalidRequest: settles by Term, recording only its markers
	gen     uint64
	late    uint64 // points at or below the rollup cursor when its import was issued (L2-M1-B03 D19)
}

type ioKind uint8

const (
	ioLoad ioKind = iota
	ioImport
	ioPublish
	ioRollup // one job of a rollup step (L2-M1-B03 D10)
	ioClean  // one store call of a cleanup pass (L2-M1-B04 D23)
)

type ioResult struct {
	kind ioKind
	err  error
	st   *messagingv1.MetricsState
	it   *item
	gen  uint64
	end  time.Time // an import's 2xx; a rollup job's last rollup-import 2xx

	n        int   // ioRollup: containers visited (written or refused)
	refused  int   // ioRollup: containers refused (D25)
	imported bool  // ioRollup: at least one rollup import returned 2xx
	epoch    int64 // ioRollup: the rollup tier's epoch when the job was issued

	phase  cleanPhase  // ioClean: the call that ran
	months []time.Time // ioClean: a discovery's rollup months
}

// lane is one verified host's (§6.6, invariant 9): a loop that owns all of the host's state and
// never blocks on I/O, and an I/O worker that runs one job at a time — the document load, one
// import, one publish, one rollup job (L2-M1-B03 D10), one cleanup call (L2-M1-B04 D23). Nothing
// here is shared with another host's lane; the probers, the rollup and cleanup slot pools and the
// budget are shared, never waited on.
type lane struct {
	w    *writer
	host string
	src  subjects.Telemetry
	log  *slog.Logger

	mu   sync.Mutex
	in   []*item
	kick chan struct{}

	stop    chan struct{}
	done    chan struct{}
	jobs    chan func(context.Context) ioResult
	results chan ioResult
	probes  chan probeResult
	rprobes chan probeResult // the rollup tier's prober answers here

	// loop-owned
	items                         []*item // unsettled, in intake order
	doc                           *document
	ioBusy, probing, draining     bool
	lastProbe                     probeResult
	probeRetryAt, retryAt         time.Time
	docRetryAt, nextProgress      time.Time
	backoff                       time.Duration
	newestApplied                 int64
	lastImportWarn, lastStateWarn time.Time
	lastEvictWarn                 time.Time

	// loop-owned, the rollup's (rollup_lane.go; L2-M1-B03 §6.6)
	roll                          *rollStep
	rollStartNs                   int64      // the effective start, frozen while the document's watermark is 0 (D8)
	freshDoc                      bool       // the loaded document held nothing (D8a)
	oldestApplied                 int64      // the oldest sample of the items applied this run (D8a)
	lateVis                       []visEntry // imports of old samples export may not see yet (D19-1)
	lastIO                        ioKind     // import and rollup jobs alternate (D10)
	rollMore                      bool       // rollPlan stopped at its per-call bound with more due
	rollBackoff                   time.Duration
	rollRetryAt, rollProbeRetryAt time.Time
	lastRollProbe                 probeResult
	rollProbing                   bool
	lastRollWarn                  time.Time

	// loop-owned, cleanup's (cleanup.go; L2-M1-B04 §6.4)
	clean                       *cleanPass
	cleanAt                     time.Time // the next retention scan; zero = at the load
	cleanMore                   bool      // the last scan left more due than one pass takes
	cleanRetryAt, lastCleanWarn time.Time
	cleanBackoff                time.Duration
	candID                      string // the budget candidate reported at candGen
	candGen                     uint64
	candOK                      bool
}

func newLane(w *writer, host string) *lane {
	return &lane{
		w: w, host: host,
		src:  subjects.Telemetry{Kind: subjects.KindStats, HostID: host},
		log:  w.log.With(logging.HostID(host)),
		kick: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
		jobs: make(chan func(context.Context) ioResult, 1), results: make(chan ioResult, 1), probes: make(chan probeResult, 1),
		rprobes: make(chan probeResult, 1), doc: newDocument(host, w.t.MaxRecords),
	}
}

// push hands an admitted item to the lane. It never blocks: the server's ack-pending window
// bounds what can arrive (invariant 5).
func (l *lane) push(it *item) {
	l.mu.Lock()
	l.in = append(l.in, it)
	l.mu.Unlock()
	select {
	case l.kick <- struct{}{}:
	default:
	}
}

func (l *lane) ioLoop(ctx context.Context) {
	defer l.w.laneWG.Done()
	for job := range l.jobs {
		r := job(ctx)
		select {
		case l.results <- r:
		case <-ctx.Done():
			return
		}
	}
}

func (l *lane) run(ctx context.Context) {
	defer l.w.laneWG.Done()
	defer close(l.done)
	defer close(l.jobs)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	stop := l.stop
	l.nextProgress = l.w.now().Add(l.w.t.ProgressEvery)
	for {
		if ctx.Err() != nil {
			return
		}
		now := l.w.now()
		l.step(now)
		if l.draining && l.finished() {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(max(l.nextWake(now).Sub(now), time.Millisecond))
		select {
		case <-ctx.Done():
			return
		case <-l.kick:
		case r := <-l.results:
			l.ioBusy = false
			l.onIO(ctx, r, l.w.now())
		case r := <-l.probes:
			l.onProbe(r, l.w.now())
		case r := <-l.rprobes:
			l.onRollProbe(r, l.w.now())
		case <-timer.C:
		case <-stop:
			l.draining, stop = true, nil
		}
	}
}

// finished is a draining lane with nothing left that could settle: what remains is only queued,
// and redelivers to the next run (D27).
func (l *lane) finished() bool {
	if l.ioBusy {
		return false
	}
	for _, it := range l.items {
		if it.state != stQueued {
			return false
		}
	}
	return true
}

func (l *lane) step(now time.Time) {
	l.intake()
	if !l.doc.loaded && !l.ioBusy && !now.Before(l.docRetryAt) {
		l.issue(func(ctx context.Context) ioResult {
			st, err := loadDocument(ctx, l.w.d.Conn, l.host, l.w.t.IOTimeout)
			return ioResult{kind: ioLoad, st: st, err: err}
		})
	}
	l.durable(now)
	l.apply()
	l.settle()
	l.rollDurable(now) // before publish: an advanced watermark rides this step's publish, not the next job's end
	l.rollPlan(now)
	l.cleanPlan(now) // before publish: a dropped record rides this step's publish
	l.publish(now)
	switch l.lastIO { // import, rollup and cleanup jobs alternate, so no kind starves (L2-M1-B03 D10; L2-M1-B04 D23)
	case ioImport:
		l.rollNext(now)
		l.cleanNext(now)
		l.importNext(now)
	case ioRollup:
		l.importNext(now)
		l.cleanNext(now)
		l.rollNext(now)
	default:
		l.importNext(now)
		l.rollNext(now)
		l.cleanNext(now)
	}
	l.progress(now)
	if l.newestApplied > 0 {
		l.w.m.IngestLagSeconds.With(l.host).Set(int64(now.Sub(time.Unix(0, l.newestApplied)) / time.Second))
	}
	if w := l.doc.rollupWatermarkNs; w > 0 {
		l.w.m.RollupWatermarkLagSeconds.With(l.host).Set(int64(now.Sub(time.Unix(0, w)) / time.Second))
	}
}

func (l *lane) intake() {
	l.mu.Lock()
	in := l.in
	l.in = nil
	l.mu.Unlock()
	for _, it := range in {
		if len(it.conv.series) == 0 {
			it.state = stReady // nothing to import: only markers, or every series refused
		}
		l.items = append(l.items, it)
	}
}

func (l *lane) issue(job func(context.Context) ioResult) {
	l.ioBusy = true
	l.jobs <- job
}

// importNext imports the oldest queued item, one at a time, once the prober's newest result
// succeeded — its epoch is recorded on the item (§6.6 rule 1; R12) — and never while draining.
// While a rollup step's exports are incomplete, an item holding a sample in its windows waits
// (L2-M1-B03 D19-2); at issue, the item's points at or below the rollup cursor are its late
// count (D19-3), added at settle.
func (l *lane) importNext(now time.Time) {
	if l.ioBusy || l.draining || now.Before(l.retryAt) || l.w.abandoned.Load() {
		return
	}
	p := l.w.prober.latest()
	if !p.ok() {
		return
	}
	for _, it := range l.items {
		if it.state != stQueued {
			continue
		}
		if s := l.roll; s != nil && !s.done && it.conv.oldestNs > 0 && it.conv.oldestNs <= s.to {
			continue
		}
		it.late = 0
		if cursor := l.rollCursor(); it.conv.oldestNs > 0 && it.conv.oldestNs <= cursor {
			it.late = pointsAtOrBelow(it.conv.series, cursor/nanosPerMilli)
		}
		it.state, it.epoch = stImporting, p.epoch
		l.lastIO = ioImport
		series := it.conv.series
		l.issue(func(ctx context.Context) ioResult {
			err := l.w.d.Store.Import(ctx, metricstore.Raw, series)
			return ioResult{kind: ioImport, it: it, err: err, end: l.w.now()}
		})
		return
	}
}

// durable is D2: once the earliest held item is W past its 2xx, it asks for a probe that started
// at or after then. A held item becomes durable when such a probe shows the epoch the item
// recorded at its import; a probe that started after an item's 2xx and shows another epoch means
// the raw tier restarted since, and every held item is imported again (the 500 ms dedup makes the
// replay idempotent). A failed probe never makes anything durable.
func (l *lane) durable(now time.Time) {
	var due time.Time
	for _, it := range l.items {
		if d := it.t2.Add(l.w.t.DurableWait); it.state == stHeld && (due.IsZero() || d.Before(due)) {
			due = d
		}
	}
	if due.IsZero() || now.Before(due) {
		return
	}
	p := l.lastProbe
	if !p.ok() || p.started.Before(due) {
		l.wantProbe(due, now)
		return
	}
	restarted := false
	for _, it := range l.items {
		switch {
		case it.state != stHeld || p.started.Before(it.t2):
		case it.epoch != p.epoch:
			restarted = true
		case !p.started.Before(it.t2.Add(l.w.t.DurableWait)):
			it.state = stReady
		}
	}
	if !restarted {
		return
	}
	n := 0
	for _, it := range l.items {
		if it.state == stHeld {
			it.state, n = stQueued, n+1
		}
	}
	l.log.Warn("raw tier epoch changed, importing held batches again", slog.Int("batches", n), slog.Int64("probe_epoch", p.epoch))
}

// wantProbe asks the prober for a result started at or after after, unless one is outstanding or
// a failed one is backing off.
func (l *lane) wantProbe(after, now time.Time) {
	if l.probing || now.Before(l.probeRetryAt) {
		return
	}
	if p := l.lastProbe; !p.ok() && !p.started.IsZero() && !p.started.Before(after) {
		after = p.started.Add(time.Nanosecond)
	}
	l.probing = true
	l.w.prober.request(after, l.probes)
}

func (l *lane) onProbe(r probeResult, now time.Time) {
	l.probing = false
	if r.started.Before(l.lastProbe.started) {
		return
	}
	l.lastProbe = r
	if !r.ok() {
		l.probeRetryAt = now.Add(l.w.t.ProbeInterval)
	}
}

// apply records every ready item in the document once it is loaded (§6.6 rule 3). A refused
// item records only its removal markers.
func (l *lane) apply() {
	if !l.doc.loaded {
		return
	}
	for _, it := range l.items {
		if it.state != stReady {
			continue
		}
		parts, newest := it.conv.parts, it.conv.newestNs
		if it.refused != nil {
			parts, newest = markersOnly(parts), 0
		}
		if n, u := l.doc.apply(parts, newest, it.resolutionMs); n > 0 {
			l.w.m.StateRecordsEvictedTotal.With(l.host).Add(uint64(n)) //nolint:gosec // G115: a count ≥ 0
			if u > 0 {
				l.w.m.CleanupUntrackedTotal.With(l.host).Add(uint64(u)) //nolint:gosec // G115: a count ≥ 0
			}
			if now := l.w.now(); l.lastEvictWarn.IsZero() || now.Sub(l.lastEvictWarn) >= l.w.t.LogEvery {
				l.lastEvictWarn = now
				l.log.Warn("metrics state document at its record bound, records evicted", slog.Int("evicted", n), slog.Int("untracked", u))
			}
		}
		it.state, it.gen = stApplied, l.doc.gen
		l.newestApplied = max(l.newestApplied, newest)
		if o := it.conv.oldestNs; it.refused == nil && o > 0 && (l.oldestApplied == 0 || o < l.oldestApplied) {
			l.oldestApplied = o
		}
	}
}

func markersOnly(parts []part) []part {
	out := make([]part, 0, len(parts))
	for _, p := range parts {
		if p.removedNs > 0 {
			out = append(out, part{containerID: p.containerID, removedNs: p.removedNs})
		}
	}
	return out
}

// settle acks (or, for a refused item, terminates) every applied item a published document
// covers (D3), and counts what it wrote once, here (D26).
func (l *lane) settle() {
	if l.w.abandoned.Load() {
		return
	}
	keep := l.items[:0]
	for _, it := range l.items {
		if it.state != stApplied || l.doc.publishedGen < it.gen {
			keep = append(keep, it)
			continue
		}
		if it.refused != nil {
			l.w.rej.Reject(l.src, ReasonStoreRefused, it.refused)
			if err := it.msg.Term(); err != nil {
				l.log.Debug("metrics term failed", slog.Uint64("stream_seq", it.seq), slog.Any("error", err))
			}
		} else {
			if err := it.msg.Ack(); err != nil {
				l.log.Debug("metrics ack failed; the batch redelivers and imports again", slog.Uint64("stream_seq", it.seq), slog.Any("error", err))
			}
			l.w.m.BatchesWrittenTotal.With(l.host).Inc()
			l.w.m.SamplesWrittenTotal.With(l.host).Add(uint64(it.conv.points)) //nolint:gosec // G115: a count ≥ 0
			if it.late > 0 {
				l.w.m.RollupLateSamplesTotal.With(l.host).Add(it.late)
			}
		}
		l.w.release(it.seq)
	}
	clear(l.items[len(keep):])
	l.items = keep
}

// publish replaces the host's document at most once per StateInterval while it is ahead of the
// published one (D3; P01 R5).
func (l *lane) publish(now time.Time) {
	d := l.doc
	if !d.loaded || d.gen <= d.publishedGen || l.ioBusy || l.w.abandoned.Load() ||
		(!d.lastPub.IsZero() && now.Sub(d.lastPub) < l.w.t.StateInterval) {
		return
	}
	data, err := d.encode(now)
	if err != nil {
		l.log.Error("metrics state document did not encode", slog.Any("error", err))
		return
	}
	gen := d.gen
	d.lastPub = now
	l.issue(func(ctx context.Context) ioResult {
		return ioResult{kind: ioPublish, gen: gen, err: publishDocument(ctx, l.w.js, l.host, data, l.w.t.IOTimeout)}
	})
}

func (l *lane) onIO(ctx context.Context, r ioResult, now time.Time) {
	if ctx.Err() != nil {
		return
	}
	switch r.kind {
	case ioLoad:
		l.onLoad(r, now)
	case ioImport:
		l.onImport(ctx, r, now)
	case ioRollup:
		l.onRollup(ctx, r, now)
	case ioClean:
		l.onClean(ctx, r, now)
	case ioPublish:
		if r.err != nil {
			l.w.m.StoreErrorsTotal.With(errState).Inc()
			if l.lastStateWarn.IsZero() || now.Sub(l.lastStateWarn) >= l.w.t.LogEvery {
				l.lastStateWarn = now
				l.log.Warn("metrics state publish failed; its acks wait for the next interval", slog.Any("error", r.err))
			}
			return
		}
		l.doc.publishedGen = max(l.doc.publishedGen, r.gen)
	}
}

func (l *lane) onLoad(r ioResult, now time.Time) {
	switch {
	case r.err == nil:
		l.doc.load(r.st)
		l.freshDoc = len(l.doc.records) == 0 && l.doc.newestSampleNs == 0 && l.doc.rollupWatermarkNs == 0
		l.backoff = 0
		l.log.Info("metrics state loaded", slog.Int("containers", len(l.doc.records)))
	case errors.Is(r.err, errBadDocument):
		l.doc.loaded = true
		l.w.m.StoreErrorsTotal.With(errState).Inc()
		l.log.Error("metrics state document unusable, starting empty", slog.Any("error", r.err))
	default:
		l.docRetryAt = now.Add(l.nextBackoff())
		l.log.Warn("metrics state read failed, retrying", slog.Any("error", r.err))
	}
}

// onImport is D23: a 2xx holds the item for D2; a refusal settles it by Term behind the publish
// gate; anything else holds it and retries with backoff, counted per attempt — ErrAuth included,
// which never stops the process.
func (l *lane) onImport(ctx context.Context, r ioResult, now time.Time) {
	it := r.it
	switch {
	case r.err == nil:
		it.state, it.t2 = stHeld, r.end
		l.backoff = 0
		// Old samples a step may soon export wait until export can see them (L2-M1-B03 D19-1, G2).
		if o := it.conv.oldestNs; o > 0 && o <= now.Add(l.w.t.RollupVisibleWait-l.w.rc.Delay).UnixNano() {
			l.lateVis = append(l.lateVis, visEntry{oldestNs: o, until: r.end.Add(l.w.t.RollupVisibleWait)})
		}
	case errors.Is(r.err, metricstore.ErrInvalidRequest):
		it.state, it.refused = stReady, r.err
		l.log.Error("raw tier refused a batch; it is terminated", slog.Uint64("stream_seq", it.seq), slog.Any("error", r.err))
	default:
		it.state = stQueued
		if ctx.Err() != nil || errors.Is(r.err, context.Canceled) {
			return
		}
		reason := errUnavailable
		if errors.Is(r.err, metricstore.ErrAuth) {
			reason = errAuth
		}
		l.w.m.StoreErrorsTotal.With(reason).Inc()
		l.retryAt = now.Add(l.nextBackoff())
		if l.lastImportWarn.IsZero() || now.Sub(l.lastImportWarn) >= l.w.t.LogEvery {
			l.lastImportWarn = now
			l.log.Warn("raw tier import failed; holding and retrying", slog.Uint64("stream_seq", it.seq), slog.Any("error", r.err))
		}
	}
}

func (l *lane) nextBackoff() time.Duration {
	if l.backoff == 0 {
		l.backoff = l.w.t.RetryBase
	} else {
		l.backoff = min(2*l.backoff, l.w.t.RetryCap)
	}
	return l.backoff
}

// progress sends InProgress for every unsettled item every ProgressEvery, so a store or document
// outage never lets AckWait lapse (§6.6 rule 7).
func (l *lane) progress(now time.Time) {
	if now.Before(l.nextProgress) {
		return
	}
	l.nextProgress = now.Add(l.w.t.ProgressEvery)
	if l.w.noProgress.Load() || l.w.abandoned.Load() {
		return
	}
	for _, it := range l.items {
		if err := it.msg.InProgress(); err != nil {
			l.log.Debug("metrics in-progress failed", slog.Uint64("stream_seq", it.seq), slog.Any("error", err))
		}
	}
}

// nextWake is the earliest time anything in the loop comes due, at most a second away (the lag
// gauge's cadence).
func (l *lane) nextWake(now time.Time) time.Time {
	wake := now.Add(time.Second)
	at := func(t time.Time) {
		if t.After(now) && t.Before(wake) {
			wake = t
		}
	}
	queued := false
	for _, it := range l.items {
		switch it.state {
		case stHeld:
			at(it.t2.Add(l.w.t.DurableWait))
		case stQueued:
			queued = true
		}
	}
	if queued {
		at(l.retryAt)
		at(now.Add(l.w.t.ProbeInterval)) // an import may wait for the prober's first success (R12)
	}
	at(l.nextProgress)
	if l.doc.gen > l.doc.publishedGen && !l.ioBusy { // also a watermark advanced after this step's publish
		next := l.doc.lastPub.Add(l.w.t.StateInterval)
		if !next.After(now) {
			next = now.Add(time.Millisecond)
		}
		at(next)
	}
	at(l.docRetryAt)
	at(l.probeRetryAt)
	l.rollWakes(now, at)
	l.cleanWakes(now, at)
	return wake
}
