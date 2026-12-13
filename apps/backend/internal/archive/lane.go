package archive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// item is one admitted delivery, retained until it is acked or terminated (spec §6.2).
type item struct {
	msg       natsjs.Msg
	seq       uint64 // md.Sequence.Stream: copies of it are recognised by it (F5)
	batch     *messagingv1.ArchiveLogBatch
	container string // the verified subject's
	gen       uint64 // the gap generation at dispatch (§6.6)
	at        time.Time

	// build state, reset when the item's group is un-built
	inGroup     bool
	next        int       // next entry to build
	lines, size int       // entries sent, and their data bytes
	dups        int       // entries at or below the mark
	floor       time.Time // the newest reconcile read this item's dropped rows rely on
}

func (it *item) marker() bool { return len(it.batch.GetEntries()) == 0 }

func (it *item) reset() {
	it.inGroup, it.next, it.lines, it.size, it.dups, it.floor = false, 0, 0, 0, 0, time.Time{}
}

// group is the rows of consecutive items, written in one Write (spec §6.2).
type group struct {
	items  []*item
	rows   []logstore.Row
	owner  []int            // owner[i]: index into items of rows[i]
	before map[markKey]mark // each touched mark before this group's build: a rebuild restores it
	bytes  int
	oldest time.Time
	w      time.Time // the 2xx (or, row-less, the newest floor); zero: ackable in FIFO turn
	epoch  int64
}

func newGroup() *group { return &group{before: map[markKey]mark{}} }

func (g *group) touch(k markKey, m *mark) {
	if _, ok := g.before[k]; !ok {
		g.before[k] = *m
	}
}

func (g *group) floor() time.Time {
	var f time.Time
	for _, it := range g.items {
		if it.floor.After(f) {
			f = it.floor
		}
	}
	return f
}

type ioKind int

const (
	ioDoc ioKind = iota
	ioSeed
	ioWrite
	ioPublish
)

type ioResult struct {
	kind   ioKind
	err    error
	doc    *messagingv1.ArchiveState
	mk     markKey
	key    logstore.Key
	ok     bool
	reseed bool
	stored map[lineKey]uint16
	recGen uint64 // a reconcile read is stale once another reconcile started
	end    time.Time
}

// lane is one host's (D3): a loop that owns all of the host's state and does no store or state
// I/O, and an I/O goroutine that serialises the host's Write, Newest, document get and document
// publish. Nothing here is shared with another host's lane (invariant 9).
type lane struct {
	a      *Archiver
	host   string
	caller string
	src    subjects.Telemetry
	log    *slog.Logger

	mu   sync.Mutex
	in   []*item
	kick chan struct{}

	stop    chan struct{}
	done    chan struct{}
	jobs    chan func(context.Context) ioResult
	results chan ioResult
	probes  chan probeResult

	// loop-owned
	queue    []*item
	seqs     map[uint64]*item
	building *group
	writing  *group
	held     []*group
	marks    *markStore
	doc      *document

	ioBusy, probing, draining bool
	lastProbe                 probeResult
	probeRetryAt              time.Time
	epoch                     int64
	epochSet                  bool
	pendingEpoch              *int64    // an epoch change seen while a write was in flight
	floorUntil                time.Time // reconcile reads not yet confirmed durable (floor + DurableWait)
	lastIO                    time.Time // end of the last write attempt
	backoff                   time.Duration
	retryAt, seedNotBefore    time.Time
	docRetryAt, trimWarnAt    time.Time
	nextProgress              time.Time
	horizon                   int64
	recGen                    uint64
}

func newLane(a *Archiver, host string) *lane {
	return &lane{
		a: a, host: host, caller: "archiver:" + host,
		src:  subjects.Telemetry{Kind: subjects.KindLogs, HostID: host},
		log:  a.log.With(logging.HostID(host)),
		kick: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
		jobs: make(chan func(context.Context) ioResult, 1), results: make(chan ioResult, 1), probes: make(chan probeResult, 1),
		seqs: map[uint64]*item{}, marks: newMarkStore(maxMarksPerHost), doc: newDocument(host, a.docBytes),
	}
}

// push hands an admitted item to the lane. It never blocks or fails: the server window bounds
// what can arrive, and a hand-off past 4 × the window is a bug, so the process fail-stops
// without acking (spec §6.2, §6.13).
func (l *lane) push(it *item) {
	l.mu.Lock()
	l.in = append(l.in, it)
	over := len(l.in) > 4*l.a.cfg.MaxAckPending
	l.mu.Unlock()
	if over {
		l.a.failStop(fmt.Errorf("archive: host %s's lane hand-off exceeds 4 × max_ack_pending", l.host))
		return
	}
	select {
	case l.kick <- struct{}{}:
	default:
	}
}

func (l *lane) ioLoop(ctx context.Context) {
	defer l.a.laneWG.Done()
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
	defer l.a.laneWG.Done()
	defer close(l.done)
	defer close(l.jobs)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	stop := l.stop
	l.nextProgress = l.a.now().Add(l.a.cfg.AckWait / 3)
	for {
		if ctx.Err() != nil {
			return
		}
		now := l.a.now()
		l.step(ctx, now)
		if l.draining && l.idle() {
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
			l.onIO(ctx, r, l.a.now())
		case r := <-l.probes:
			l.onProbe(r, l.a.now())
		case <-timer.C:
		case <-stop:
			l.draining, stop = true, nil
		}
	}
}

func (l *lane) idle() bool {
	l.mu.Lock()
	n := len(l.in)
	l.mu.Unlock()
	return n == 0 && len(l.queue) == 0 && l.building == nil && l.writing == nil && len(l.held) == 0 && !l.ioBusy &&
		(!l.doc.dirty || !l.doc.loaded)
}

func (l *lane) step(ctx context.Context, now time.Time) {
	l.intake(now)
	if !l.doc.loaded && !l.ioBusy && !now.Before(l.docRetryAt) {
		l.issue(func(ctx context.Context) ioResult {
			st, err := loadDocument(ctx, l.a.d.Conn, l.host)
			return ioResult{kind: ioDoc, doc: st, err: err}
		})
	}
	if l.pendingEpoch != nil && l.writing == nil {
		e := *l.pendingEpoch
		l.pendingEpoch = nil
		l.epochReconcile(now, e)
	}
	l.ackDue(ctx, now)
	l.build(now)
	l.flush(now)
	l.progress(now)
	l.publishState(now)
}

// intake moves pushed items into the queue. A copy of a sequence the lane already holds is
// dropped unsettled: the original settles it (D2(c), F5).
func (l *lane) intake(now time.Time) {
	l.mu.Lock()
	in := l.in
	l.in = nil
	l.mu.Unlock()
	for _, it := range in {
		if _, held := l.seqs[it.seq]; held {
			continue
		}
		it.at = now
		l.seqs[it.seq] = it
		l.marks.unacked[it.container]++
		l.queue = append(l.queue, it)
	}
}

func (l *lane) issue(job func(context.Context) ioResult) {
	l.ioBusy = true
	l.jobs <- job
}

// ---- building

// build moves queued items, in order, into the building group. An unseeded stream pauses the
// build at that entry until its Newest returns (D9).
func (l *lane) build(now time.Time) {
	for len(l.queue) > 0 {
		it := l.queue[0]
		if !it.inGroup {
			if l.building != nil && l.building.bytes >= l.a.cfg.FlushBytes {
				return // full: wait for its flush
			}
			if l.building == nil {
				l.building = newGroup()
			}
			g := l.building
			g.items = append(g.items, it)
			it.inGroup = true
			if g.oldest.IsZero() || it.at.Before(g.oldest) {
				g.oldest = it.at
			}
		}
		if !l.buildEntries(it, now) {
			return
		}
		l.queue = l.queue[1:]
	}
}

func (l *lane) buildEntries(it *item, now time.Time) bool {
	g := l.building
	idx := len(g.items) - 1
	es := it.batch.GetEntries()
	for it.next < len(es) {
		e := es[it.next]
		k := markKey{it.container, streamName(e.GetStream())}
		m, ok := l.marks.m[k]
		if !ok || m.needSeed {
			l.seed(k, ok, now)
			return false
		}
		g.touch(k, m)
		if it.gen > m.gen {
			// A gap row once per stream, before its next line; a mark that is itself a gap row
			// (a reseed after one was stored) is not marked again.
			if m.set && m.key.Ordinal() != gapOrdinal {
				l.addRow(g, idx, gapRow(l.host, it.container, k.stream, it.batch.GetContainer(), m.key.TimeUnixNano))
			}
			m.gen = it.gen
		}
		t, ord := e.GetTimestampUnixNano(), e.GetOrdinal()
		send, fromSub := m.decide(t, ord)
		if m.inStored(t, ord) {
			// Inside a reconciled range: send exactly the pieces the store lacks, which is none for a
			// whole stored line (the Writer emits nothing at FromSub ≥ its piece count).
			fromSub = m.stored[lineKey{t, ord}]
			send = true
		}
		if !send || fromSub > 0 {
			if m.floor.After(it.floor) {
				it.floor = m.floor
			}
		}
		switch {
		case send && fromSub > 0 && m.inStored(t, ord):
			row := entryRow(l.host, it.container, it.batch.GetContainer(), e)
			row.FromSub = fromSub
			l.addRow(g, idx, row)
			it.dups++
		case send:
			row := entryRow(l.host, it.container, it.batch.GetContainer(), e)
			row.FromSub = fromSub
			l.addRow(g, idx, row)
			it.lines++
			it.size += len(e.GetData())
			if !m.set || !pairLess(t, ord, m.key.TimeUnixNano, m.key.Ordinal()) {
				m.advance(k.stream, t, ord, now)
			}
		default:
			it.dups++
		}
		it.next++
	}
	return true
}

func (l *lane) addRow(g *group, owner int, r logstore.Row) {
	g.rows = append(g.rows, r)
	g.owner = append(g.owner, owner)
	g.bytes += len(r.Message)
}

// seed reads one stream's newest stored key. A first sight needs nothing more; a reconcile's
// re-read waits for visibility and a probe that started after the last write attempt, and its
// answer is a floor: those rows may be a failed attempt's, not yet durable (D6, D9).
func (l *lane) seed(k markKey, reseed bool, now time.Time) {
	if l.ioBusy || now.Before(l.retryAt) {
		return
	}
	if reseed {
		if now.Before(l.seedNotBefore) {
			return
		}
		if _, ok := l.barrier(now); !ok {
			return
		}
	}
	scope, rec := logstore.Scope{HostID: l.host, ContainerID: k.container}, l.recGen
	var lo logstore.Key
	haveLo := false
	if m := l.marks.m[k]; reseed && m != nil && m.haveLo {
		lo, haveLo = m.lo, true
	}
	l.issue(func(ctx context.Context) ioResult {
		key, found, err := l.a.d.Reader.Newest(ctx, l.caller, scope, k.stream)
		r := ioResult{kind: ioSeed, mk: k, key: key, ok: found, err: err, reseed: reseed, recGen: rec}
		if err == nil && found && haveLo && !pairLess(key.TimeUnixNano, key.Ordinal(), lo.TimeUnixNano, lo.Ordinal()) {
			r.stored, r.err = storedLines(ctx, l.a.d.Reader, l.caller, scope, k.stream, lo, key)
		}
		r.end = l.a.now()
		return r
	})
}

// ---- writing and the epoch barrier

// uncommitted is anything the lane still trusts the store to hold under l.epoch.
func (l *lane) uncommitted() bool {
	return len(l.held) > 0 || l.writing != nil || !l.floorUntil.IsZero()
}

// barrier returns the store epoch from a probe that started after the last write attempt, so a
// restart since is seen before more I/O (D6). A changed epoch with anything uncommitted starts a
// reconcile and reports false.
func (l *lane) barrier(now time.Time) (int64, bool) {
	p := l.lastProbe
	if !p.ok() || p.started.Before(l.lastIO) {
		l.wantProbe(l.lastIO, now)
		return 0, false
	}
	if l.epochSet && p.epoch != l.epoch && l.uncommitted() {
		l.epochChanged(now, p.epoch)
		return 0, false
	}
	l.epoch, l.epochSet = p.epoch, true
	return p.epoch, true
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
	l.a.prober.request(after, l.probes)
}

func (l *lane) onProbe(r probeResult, now time.Time) {
	l.probing = false
	if r.started.Before(l.lastProbe.started) {
		return
	}
	l.lastProbe = r
	if !r.ok() {
		l.probeRetryAt = now.Add(probeRetryDelay)
		return
	}
	// Every reconcile read is durable once a probe from floor + DurableWait shows the same epoch.
	if !l.floorUntil.IsZero() && l.epochSet && r.epoch == l.epoch && !r.started.Before(l.floorUntil) {
		l.floorUntil = time.Time{}
		for _, m := range l.marks.m {
			m.floor = time.Time{}
		}
	}
}

// flush writes the building group once it is full or its oldest item has waited
// FlushInterval, and only when nothing is writing (spec §6.2 step 3).
func (l *lane) flush(now time.Time) {
	g := l.building
	if g == nil || l.writing != nil || l.ioBusy || now.Before(l.retryAt) {
		return
	}
	if len(l.queue) > 0 && l.queue[0].inGroup {
		return // its last item is still building
	}
	if !l.draining && g.bytes < l.a.cfg.FlushBytes && now.Sub(g.oldest) < l.a.cfg.FlushInterval {
		return
	}
	if len(g.rows) == 0 {
		// Nothing to write: acked in FIFO turn, after the durable wait of any reconcile read it
		// relies on.
		if f := g.floor(); !f.IsZero() {
			g.w, g.epoch = f, l.epoch
		}
		l.held, l.building = append(l.held, g), nil
		return
	}
	e, ok := l.barrier(now)
	if !ok {
		return
	}
	g.epoch = e
	l.writing, l.building = g, nil
	rows := g.rows
	l.issue(func(ctx context.Context) ioResult {
		err := l.a.d.Writer.Write(ctx, rows)
		return ioResult{kind: ioWrite, err: err, end: l.a.now()}
	})
}

func (l *lane) onIO(ctx context.Context, r ioResult, now time.Time) {
	if ctx.Err() != nil {
		return
	}
	switch r.kind {
	case ioDoc:
		l.onDoc(r, now)
	case ioSeed:
		l.onSeed(r, now)
	case ioWrite:
		l.onWrite(r, now)
	case ioPublish:
		if r.err != nil {
			l.doc.dirty = true
			l.a.m.StoreErrorsTotal.With("state").Inc()
			l.log.Warn("archive state publish failed, kept for the next interval", slog.Any("error", r.err))
		}
	}
}

func (l *lane) onDoc(r ioResult, now time.Time) {
	switch {
	case r.err == nil:
		l.doc.merge(r.doc)
		l.log.Info("archive state loaded", slog.Int("containers", len(l.doc.recs)))
	case errors.Is(r.err, errBadDocument):
		l.doc.loaded = true
		l.log.Error("archive state document unusable, starting empty", slog.Any("error", r.err))
	default:
		l.docRetryAt = now.Add(l.nextBackoff())
		l.log.Warn("archive state read failed, retrying", slog.Any("error", r.err))
	}
}

func (l *lane) onSeed(r ioResult, now time.Time) {
	if r.err != nil {
		l.storeError(r.err)
		l.retryAt = now.Add(l.nextBackoff())
		l.log.Debug("newest read failed, retrying", logging.ContainerID(r.mk.container), slog.Any("error", r.err))
		return
	}
	l.backoff = 0
	if !r.reseed {
		l.marks.seeded(r.mk, r.key, r.ok, l.a.gen.Load(), now)
		return
	}
	m, ok := l.marks.m[r.mk]
	if !ok || r.recGen != l.recGen || !m.needSeed {
		return // read before a later reconcile: it may predate a restart, so it is read again
	}
	l.log.Debug("archive mark re-read", logging.ContainerID(r.mk.container), slog.String("stream", r.mk.stream),
		slog.Bool("found", r.ok), slog.Int64("t", r.key.TimeUnixNano), slog.Uint64("ord", r.key.Ord))
	m.set, m.key, m.needSeed, m.last, m.stored = r.ok, r.key, false, now, r.stored
	if m.stored == nil {
		m.haveLo = false
	}
	if r.ok {
		m.floor = r.end
		l.floorUntil = later(l.floorUntil, r.end.Add(l.a.cfg.DurableWait))
	}
}

func (l *lane) onWrite(r ioResult, now time.Time) {
	g := l.writing
	l.writing, l.lastIO = nil, r.end
	defer func() {
		if l.pendingEpoch != nil {
			e := *l.pendingEpoch
			l.pendingEpoch = nil
			l.epochReconcile(now, e)
		}
	}()
	var rowErr *logstore.RowError
	switch {
	case r.err == nil:
		g.w = later(r.end, g.floor())
		l.held = append(l.held, g)
		l.backoff = 0
	case errors.As(r.err, &rowErr) && rowErr.Index >= 0 && rowErr.Index < len(g.owner):
		// Deterministic: terminate the item that owns the row and rebuild the rest from the marks
		// as they stood before this group (§6.1 row_invalid). Nothing was sent.
		bad := g.items[g.owner[rowErr.Index]]
		l.unbuild([]*group{g, l.building}, false)
		l.dropItem(bad)
		for i, it := range l.queue {
			if it == bad {
				l.queue = append(l.queue[:i:i], l.queue[i+1:]...)
				break
			}
		}
		l.term(bad, admission.Reason(ReasonRowInvalid), r.err)
	default:
		l.storeError(r.err)
		l.retryAt = now.Add(l.nextBackoff())
		l.seedNotBefore = later(r.end.Add(visibilityDelay), l.retryAt)
		l.unbuild([]*group{g, l.building}, true)
		l.log.Warn("archive write failed, reconciling before the retry",
			slog.Int("rows", len(g.rows)), slog.Int("batches", len(g.items)), slog.Any("error", r.err))
	}
}

func (l *lane) storeError(err error) {
	switch {
	case errors.Is(err, logstore.ErrAuth):
		l.a.m.StoreErrorsTotal.With("auth").Inc()
	case errors.Is(err, logstore.ErrBusy), errors.Is(err, context.Canceled):
	default:
		l.a.m.StoreErrorsTotal.With("unavailable").Inc()
	}
}

func (l *lane) nextBackoff() time.Duration {
	if l.backoff == 0 {
		l.backoff = retryBase
	} else {
		l.backoff = min(2*l.backoff, retryCap)
	}
	return l.backoff
}

// unbuild returns groups' items, in order, to the front of the queue and restores each touched
// mark to its state before the earliest of them. For a reconcile every touched mark is re-read
// from the store before its next use, so rows the store already holds are never resent (D1, D6).
func (l *lane) unbuild(groups []*group, reconcile bool) {
	var items []*item
	seen := map[*item]bool{}
	for i := len(groups) - 1; i >= 0; i-- {
		g := groups[i]
		if g == nil {
			continue
		}
		for k, m := range g.before {
			mm := m
			l.marks.m[k] = &mm
		}
	}
	for _, g := range groups {
		if g == nil {
			continue
		}
		for k := range g.before {
			if reconcile {
				l.marks.m[k].needSeed = true
			}
		}
		for _, it := range g.items {
			if !seen[it] {
				seen[it] = true
				items = append(items, it)
			}
		}
	}
	for _, it := range l.queue {
		if !seen[it] {
			items = append(items, it)
		}
	}
	for _, it := range items {
		it.reset()
	}
	l.queue = items
	for _, g := range groups {
		if g != nil && g == l.building {
			l.building = nil
		}
	}
	if reconcile {
		l.markLows()
	}
}

// markLows records, for every stream about to be re-read, its lowest queued entry: the bottom of
// the range the reconcile reads exactly (spec R2).
func (l *lane) markLows() {
	for _, m := range l.marks.m {
		if m.needSeed {
			m.haveLo, m.stored = false, nil
		}
	}
	for _, it := range l.queue {
		for _, e := range it.batch.GetEntries() {
			m := l.marks.m[markKey{it.container, streamName(e.GetStream())}]
			if m == nil || !m.needSeed {
				continue
			}
			t, ord := e.GetTimestampUnixNano(), e.GetOrdinal()
			if !m.haveLo || pairLess(t, ord, m.lo.TimeUnixNano, m.lo.Ordinal()) {
				m.lo, m.haveLo = logstore.Key{TimeUnixNano: t, Stream: streamName(e.GetStream()), Ord: logstore.OrdOf(ord, 0)}, true
			}
		}
	}
}

// storedLines reads the stream's stored rows in [lo, hi] and returns, per line, how many pieces
// from sub 0 on the store holds. It is bounded by the unacked window that defined the range.
func storedLines(ctx context.Context, r logstore.Reader, caller string, scope logstore.Scope, stream string, lo, hi logstore.Key) (map[lineKey]uint16, error) {
	after := logstore.Key{TimeUnixNano: max(lo.TimeUnixNano-1, 0), Stream: "stdout", Ord: logstore.OrdMax}
	req := logstore.PageRequest{Caller: caller, Scope: scope, Filter: logstore.Filter{Stream: stream}, Limit: 1000,
		After: &logstore.Cursor{Key: after, ContainerID: scope.ContainerID}}
	set := map[lineKey]uint16{}
	for range maxReconcilePages {
		p, err := r.Page(ctx, req)
		if err != nil {
			return nil, err
		}
		for _, e := range p.Entries {
			if pairLess(hi.TimeUnixNano, hi.Ordinal(), e.Key.TimeUnixNano, e.Key.Ordinal()) {
				return set, nil
			}
			lk := lineKey{e.Key.TimeUnixNano, e.Key.Ordinal()}
			if e.Key.Sub() == set[lk] {
				set[lk]++
			}
		}
		if p.ReachedEnd || p.Newer == nil {
			return set, nil
		}
		req.After = p.Newer
	}
	return nil, fmt.Errorf("archive: the reconcile range exceeds %d pages", maxReconcilePages)
}

// epochChanged defers a reconcile until the write in flight returns.
func (l *lane) epochChanged(now time.Time, e int64) {
	if l.writing != nil {
		l.pendingEpoch = &e
		return
	}
	l.epochReconcile(now, e)
}

// epochReconcile is D6: the store restarted, so every held group and every unconfirmed reconcile
// read is suspect. They are rebuilt, in order, from the store's own newest keys after the
// visibility delay, before any later item.
func (l *lane) epochReconcile(now time.Time, e int64) {
	groups := append(append([]*group{}, l.held...), l.building)
	n := len(l.held)
	l.held = nil
	l.unbuild(groups, true)
	for _, m := range l.marks.m {
		if !m.floor.IsZero() {
			m.needSeed, m.floor = true, time.Time{}
		}
	}
	l.floorUntil = time.Time{}
	l.recGen++
	l.epoch, l.epochSet = e, true
	l.seedNotBefore = later(l.seedNotBefore, now.Add(visibilityDelay))
	l.log.Warn("log store epoch changed, reconciling unacked batches", slog.Int("held_groups", n), slog.Int("batches", len(l.queue)))
}

// ---- acking

// ackDue acks held groups in FIFO order once each is durable: its 2xx plus DurableWait, and a
// probe that started after that showing the epoch it was written under (D6, §6.4). A failed
// probe never permits an ack.
func (l *lane) ackDue(ctx context.Context, now time.Time) {
	for len(l.held) > 0 && l.doc.loaded {
		g := l.held[0]
		if !g.w.IsZero() {
			due := g.w.Add(l.a.cfg.DurableWait)
			if now.Before(due) {
				return
			}
			p := l.lastProbe
			if !p.ok() || p.started.Before(due) {
				l.wantProbe(due, now)
				return
			}
			if p.epoch != g.epoch {
				l.epochChanged(now, p.epoch)
				return
			}
		}
		if ctx.Err() != nil || l.a.abandoned.Load() {
			return
		}
		l.held = l.held[1:]
		for _, it := range g.items {
			l.ackItem(it)
		}
	}
}

func (l *lane) ackItem(it *item) {
	if err := it.msg.Ack(); err != nil {
		l.log.Debug("archive ack failed; the batch redelivers as a duplicate", slog.Uint64("stream_seq", it.seq), slog.Any("error", err))
	}
	l.dropItem(it)
	if it.marker() {
		if !l.doc.applyMarker(it.container, it.batch.GetRemovedUnixNano()) {
			l.a.rej.Reject(l.srcOf(it), admission.Reason(ReasonUnknownContainer),
				fmt.Errorf("archive: removal marker for container %s, which has no record", it.container))
		}
		l.marks.dropContainer(it.container)
		return
	}
	l.doc.applyBatch(it.container, it.batch)
	if it.lines > 0 {
		l.a.m.LinesWrittenTotal.With(l.host).Add(uint64(it.lines)) //nolint:gosec // G115: a count ≥ 0
		l.a.m.BytesWrittenTotal.With(l.host).Add(uint64(it.size))  //nolint:gosec // G115: a size ≥ 0
	}
	if it.dups > 0 {
		l.a.m.DuplicatesDroppedTotal.With(l.host).Add(uint64(it.dups)) //nolint:gosec // G115: a count ≥ 0
	}
	for _, e := range it.batch.GetEntries() {
		l.horizon = max(l.horizon, e.GetTimestampUnixNano())
	}
	l.a.m.HorizonTimestampSeconds.With(l.host).Set(l.horizon / int64(time.Second))
}

func (l *lane) dropItem(it *item) {
	delete(l.seqs, it.seq)
	if l.marks.unacked[it.container]--; l.marks.unacked[it.container] <= 0 {
		delete(l.marks.unacked, it.container)
	}
}

func (l *lane) srcOf(it *item) subjects.Telemetry {
	return subjects.Telemetry{Kind: subjects.KindLogs, HostID: l.host, ContainerID: it.container}
}

func (l *lane) term(it *item, reason admission.Reason, err error) {
	l.a.rej.Reject(l.srcOf(it), reason, err)
	if err := it.msg.Term(); err != nil {
		l.log.Debug("archive term failed", slog.Uint64("stream_seq", it.seq), slog.Any("error", err))
	}
}

// progress sends InProgress for every unsettled item every AckWait/3, so a store outage holds
// the window without a redelivery (D1, F1). A failure is a reconnect: the copy that follows is
// dropped at intake (F8).
func (l *lane) progress(now time.Time) {
	if now.Before(l.nextProgress) {
		return
	}
	l.nextProgress = now.Add(l.a.cfg.AckWait / 3)
	if l.a.noProgress.Load() || l.a.abandoned.Load() {
		return
	}
	for _, it := range l.seqs {
		if err := it.msg.InProgress(); err != nil {
			l.log.Debug("archive in-progress failed", slog.Uint64("stream_seq", it.seq), slog.Any("error", err))
		}
	}
}

// publishState replaces the host's document at most once per StateInterval while it is dirty.
func (l *lane) publishState(now time.Time) {
	d := l.doc
	if !d.dirty || !d.loaded || l.ioBusy || l.a.abandoned.Load() || (!d.lastPub.IsZero() && now.Sub(d.lastPub) < l.a.cfg.StateInterval) {
		return
	}
	data, trimmedRemoved, trimmedLive, err := d.encode(now)
	if trimmedRemoved+trimmedLive > 0 && (l.trimWarnAt.IsZero() || now.Sub(l.trimWarnAt) >= logEveryInterval) {
		l.trimWarnAt = now
		l.log.Warn("archive state document over its bound, records trimmed",
			slog.Int("removed_trimmed", trimmedRemoved), slog.Int("live_trimmed", trimmedLive), slog.Int("bytes", len(data)))
	}
	if err != nil {
		l.log.Error("archive state document did not encode", slog.Any("error", err))
		return
	}
	d.dirty, d.lastPub = false, now
	l.issue(func(ctx context.Context) ioResult {
		return ioResult{kind: ioPublish, err: publishDocument(ctx, l.a.js, l.host, data)}
	})
}

// nextWake is the earliest time anything in the loop comes due.
func (l *lane) nextWake(now time.Time) time.Time {
	wake := now.Add(time.Second)
	at := func(t time.Time) {
		if t.After(now) && t.Before(wake) {
			wake = t
		}
	}
	if g := l.building; g != nil {
		at(g.oldest.Add(l.a.cfg.FlushInterval))
	}
	if len(l.held) > 0 && !l.held[0].w.IsZero() {
		at(l.held[0].w.Add(l.a.cfg.DurableWait))
	}
	at(l.nextProgress)
	if l.doc.dirty {
		at(l.doc.lastPub.Add(l.a.cfg.StateInterval))
	}
	for _, t := range []time.Time{l.retryAt, l.seedNotBefore, l.docRetryAt, l.probeRetryAt} {
		at(t)
	}
	return wake
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
