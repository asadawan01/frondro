// Package archive is the agent's always-on log archive collector (L1_SCOPE.md §3.3.6, 🔶22; spec
// L1-M8-A07). It follows the stats sampler's pattern outside the stream registry: it reads every
// container's log from its resume cursors through internal/docker's archive reads and publishes
// it to OBS_ARCHIVE one synchronous PubAck at a time.
//
// Three properties are load-bearing and none is visible from a signature.
//
//   - Lossless by backpressure (invariant 5 as 🔶22 amends it). A refused or failed publish keeps
//     its batch and retries the same bytes under the same Nats-Msg-Id at 1 s doubling to 30 s;
//     meanwhile nothing reads the stream's bounded channel, so the Docker read stops. Docker's
//     log file is the buffer. The only losses are counted: a container destroyed before its log
//     was read, and a line stamped below an earlier one in the same read.
//   - Bounded: at most MaxContainers open reads, at most BackfillConcurrency drains at
//     BackfillRate bytes per second, one batch and a 4-entry channel per read (spec D12), and a
//     drained or waiting container is an id and two cursors.
//   - Cursors advance only on a PubAck, and are only in memory: a restart resumes from the
//     archiver's OBS_ARCHIVE_STATE, which holds what the store holds (spec D1). The agent keeps no
//     file.
//
// A destroyed container's archive ends with one removal marker on its own subject, after its last
// PubAck: an ArchiveLogBatch with no entries and removed_unix_nano set, queued under the mutex and
// published by the one sender goroutine (spec L1-M8-A08).
//
// Docker is reached only through internal/docker (invariant 1); NATS only through Transport — this
// package imports no natsclient (spec D16). Logs carry ids, counts and sizes only (L1_DESIGN.md
// §6.6).
package archive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

const (
	readBuffer          = 4                // ArchiveReadOptions.Buffer (spec D12)
	retryMin            = time.Second      // publish, reopen, state, events and list backoff,
	retryMax            = 30 * time.Second // doubling in between
	checkTimeout        = 10 * time.Second // one ListContainers
	eventsReplay        = 5 * time.Second  // the sampler's D2: covers the gap before the list
	reopenDelay         = time.Second      // a follow that ended at EOF while still marked running (D8, G5)
	countersLogInterval = time.Minute

	schemaVersion = 1

	maxContainers  = 512
	maxConcurrency = 16
	minRate        = 256 << 10
	maxRate        = 64 << 20

	maxPendingMarkers = 4096 // removal markers awaiting a PubAck, about 400 KiB (spec L1-M8-A08 D9)
)

// The Docker actions the collector acts on; every other action is ignored.
const (
	actionStart   = "start"
	actionDie     = "die"
	actionDestroy = "destroy"
)

// The archive_containers{state} values (L1_DESIGN.md §6.6, a closed set).
const (
	stateFollowing   = "following"
	stateBackfilling = "backfilling"
	stateDrained     = "drained"
	stateOverCap     = "over_cap"
)

// Engine is the part of docker.Engine the collector uses; docker.Engine and *docker.Fake satisfy it.
type Engine interface {
	ListContainers(ctx context.Context) (*messagingv1.ListContainersResponse, error)
	OpenEvents(ctx context.Context, opts docker.EventOptions) (*docker.EventStream, error)
	OpenArchiveLogs(ctx context.Context, opts docker.ArchiveReadOptions) (*docker.ArchiveStream, error)
	DrainArchiveLogs(ctx context.Context, opts docker.ArchiveReadOptions) (*docker.ArchiveStream, error)
}

// Transport is satisfied by *natsclient.ArchivePublisher (spec §6.3). Publish returns nil on any
// PubAck; every failure is the caller's to retry.
type Transport interface {
	Publish(ctx context.Context, b *messagingv1.ArchiveLogBatch, msgID string) error
	ReadState(ctx context.Context) (*messagingv1.ArchiveState, error)
}

// Config configures New. Every field but Logger is required.
type Config struct {
	HostID              string
	Engine              Engine
	Transport           Transport
	Metrics             *metrics.Agent
	MaxContainers       int           // 1..512; key 0 is the caller's branch and New rejects it
	BackfillConcurrency int           // 1..16
	BackfillRate        int           // bytes/s, 256 KiB..64 MiB
	BackfillMaxAge      time.Duration // ≥ 0; 0 = no floor
	Logger              *slog.Logger  // nil → discard
}

// ErrInvalidConfig is returned by New for a config it cannot run with.
var ErrInvalidConfig = errors.New("archive: invalid config")

var (
	errNotStartable = errors.New("archive: already started or closed")
	errForeignState = errors.New("archive: state document is not this host's")
)

// Counters is a snapshot. The four gauges are computed at call time; the rest are totals since New.
type Counters struct {
	Following, Backfilling, Drained, OverCap int

	LinesPublished, BytesPublished, PublishRetries, BackpressureSeconds,
	OutOfOrder, RemovedBehind uint64
	Skipped uint64 // the resume overlap A06 drops: logged, never a metric (spec D4)

	// Removal markers PubAcked, and dropped by the queue bound: logged, never metrics (A08 D9).
	Markers, MarkersDropped uint64
}

type phase int

const (
	phasePending     phase = iota // over_cap: waiting for a slot
	phaseBackfilling              // holds a slot; drains, then follows if running
	phaseFollowing                // holds a slot; follows
	phaseDrained                  // read to its end and stopped: no slot, no read
)

// entry is one tracked container. A pending or drained entry holds no goroutine and no read: it is
// an id, flags, two cursors and a time held by value, 72 bytes beside its map slot (spec AC5).
type entry struct {
	phase                        phase
	running, destroyed, hadState bool
	reading                      bool               // the worker holds an open ArchiveStream
	readAny                      bool               // a line of it was read since it was tracked
	lastClean                    bool               // the last read ended at a clean EOF, every entry acked
	cursors                      [2]cursor          // stdout, stderr: newest PubAcked keys; seeded from the record
	seq                          uint64             // pending order
	removedAt                    int64              // the destroy event's time; 0 until destroyed (A08 D6)
	cancel                       context.CancelFunc // the worker's; nil when none
}

// marker is one queued removal marker (spec L1-M8-A08 §6): an ArchiveLogBatch with no entries.
type marker struct {
	id string // full 64-hex container id
	at int64  // removed_unix_nano
}

// cursor is one stream's newest acknowledged key. It is a value, not a proto message, so a waiting
// or drained container costs no heap beyond its entry; a read converts it at open.
type cursor struct {
	ts  int64
	ord uint32
	set bool
}

func cursorFrom(c *messagingv1.ArchiveState_Cursor) cursor {
	if c == nil {
		return cursor{}
	}
	return cursor{ts: c.GetTimestampUnixNano(), ord: c.GetOrdinal(), set: true}
}

// state is the cursor as ArchiveReadOptions takes it: nil when the stream has none.
func (c cursor) state() *messagingv1.ArchiveState_Cursor {
	if !c.set {
		return nil
	}
	return &messagingv1.ArchiveState_Cursor{TimestampUnixNano: c.ts, Ordinal: c.ord}
}

// Collector is safe for concurrent use. One mutex guards all of its state, and nothing blocks while
// holding it: reads, publishes and waits run in the workers with the lock released.
type Collector struct {
	cfg     Config
	log     *slog.Logger
	limiter *rate.Limiter // the drains' byte rate, per host (spec D23)
	tokens  chan struct{} // the drains' concurrency

	mu        sync.Mutex
	entries   map[string]*entry
	seq       uint64
	totals    Counters // the totals; the gauges are computed in Counters
	bpNanos   int64    // backpressure, container-nanoseconds; the metric gets whole seconds
	markers   []marker // FIFO, at most maxPendingMarkers; the backing array is released when it empties
	started   bool
	closed    bool
	base      context.Context
	cancel    context.CancelFunc
	evs       *docker.EventStream
	wg        sync.WaitGroup // the control goroutine, the marker sender and every worker
	closeOnce sync.Once

	kick chan struct{} // cap 1: a marker was queued; sent without blocking, read only by sendMarkers
}

// New validates cfg and starts nothing.
func New(cfg Config) (*Collector, error) {
	switch {
	case strings.TrimSpace(cfg.HostID) == "":
		return nil, fmt.Errorf("%w: host id is empty", ErrInvalidConfig)
	case cfg.Engine == nil:
		return nil, fmt.Errorf("%w: no engine", ErrInvalidConfig)
	case cfg.Transport == nil:
		return nil, fmt.Errorf("%w: no transport", ErrInvalidConfig)
	case cfg.Metrics == nil:
		return nil, fmt.Errorf("%w: no metrics", ErrInvalidConfig)
	case cfg.MaxContainers < 1 || cfg.MaxContainers > maxContainers:
		return nil, fmt.Errorf("%w: max containers %d, want 1..%d", ErrInvalidConfig, cfg.MaxContainers, maxContainers)
	case cfg.BackfillConcurrency < 1 || cfg.BackfillConcurrency > maxConcurrency:
		return nil, fmt.Errorf("%w: backfill concurrency %d, want 1..%d", ErrInvalidConfig, cfg.BackfillConcurrency, maxConcurrency)
	case cfg.BackfillRate < minRate || cfg.BackfillRate > maxRate:
		return nil, fmt.Errorf("%w: backfill rate %d B/s, want %d..%d", ErrInvalidConfig, cfg.BackfillRate, minRate, maxRate)
	case cfg.BackfillMaxAge < 0:
		return nil, fmt.Errorf("%w: backfill max age %v is negative", ErrInvalidConfig, cfg.BackfillMaxAge)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	// Burst = the rate, which is at least MaxArchivePieceBytes, so WaitN never refuses a piece (N5).
	return &Collector{
		cfg:     cfg,
		log:     log,
		limiter: rate.NewLimiter(rate.Limit(cfg.BackfillRate), cfg.BackfillRate),
		tokens:  make(chan struct{}, cfg.BackfillConcurrency),
		entries: map[string]*entry{},
		kick:    make(chan struct{}, 1),
	}, nil
}

// Start spawns the control goroutine and the removal-marker sender and returns. It may be called
// once; ctx bounds everything the collector runs, and Close is the explicit shutdown path.
func (c *Collector) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.closed {
		return errNotStartable
	}
	c.started = true
	c.base, c.cancel = context.WithCancel(ctx)
	c.wg.Add(2)
	go c.control(c.base)
	go c.sendMarkers(c.base)
	return nil
}

// Close cancels every read and every pending publish, joins every goroutine and releases the
// events subscription. A batch or removal marker not yet acknowledged is abandoned, as a kill would
// abandon it: the next start re-reads the batch from state (spec D19) and re-derives the marker
// (A08 D7, D11). Idempotent and blocking.
func (c *Collector) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		cancel := c.cancel
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		c.wg.Wait()
		c.mu.Lock()
		evs := c.evs
		c.mu.Unlock()
		if evs != nil {
			_ = evs.Close()
		}
	})
	return nil
}

// Counters returns a snapshot (spec §6.4).
func (c *Collector) Counters() Counters {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.countersLocked()
}

func (c *Collector) countersLocked() Counters {
	out := c.totals
	for _, e := range c.entries {
		switch e.phase {
		case phasePending:
			out.OverCap++
		case phaseBackfilling:
			out.Backfilling++
		case phaseFollowing:
			out.Following++
		case phaseDrained:
			out.Drained++
		}
	}
	return out
}

// control is the one goroutine that owns startup and lifecycle: the state read, then events, then
// the list (D20, AC2), then events and the counters line. It never blocks inside a handler.
func (c *Collector) control(base context.Context) {
	defer c.wg.Done()
	records, ok := c.readState(base)
	if !ok {
		return
	}
	evs, ok := c.openEvents(base)
	if !ok {
		return
	}
	list, ok := c.list(base)
	if !ok {
		return
	}
	c.inventory(list, records, time.Now().UnixNano()) // when the agent saw the unlisted gone (A08 D6)

	report := time.NewTicker(countersLogInterval)
	defer report.Stop()
	var last Counters
	for {
		select {
		case <-base.Done():
			return
		case ev, ok := <-evs.Events():
			if !ok {
				return
			}
			c.apply(ev.GetAction(), ev.GetContainerId(), ev.GetTimestampUnixNano())
		case <-report.C:
			last = c.report(last)
		}
	}
}

// readState reads this host's OBS_ARCHIVE_STATE once, before any Docker read, retrying at 1 s
// doubling to 30 s until it gets a document or a 404 (spec D20). A document for another host or
// schema is an error and is retried.
func (c *Collector) readState(base context.Context) (map[string]*messagingv1.ArchiveState_ContainerRecord, bool) {
	delay := retryMin
	for attempt := 1; ; attempt++ {
		st, err := c.cfg.Transport.ReadState(base)
		if err == nil && st != nil && (st.GetHostId() != c.cfg.HostID || st.GetSchemaVersion() != schemaVersion) {
			err = fmt.Errorf("%w: host_id %s, schema_version %d", errForeignState, st.GetHostId(), st.GetSchemaVersion())
		}
		if err == nil {
			records := make(map[string]*messagingv1.ArchiveState_ContainerRecord, len(st.GetContainers()))
			for _, r := range st.GetContainers() {
				records[r.GetContainerId()] = r
			}
			c.log.Info("archive state read", slog.Int("containers", len(records)), slog.Int("attempts", attempt))
			return records, true
		}
		if base.Err() != nil {
			return nil, false
		}
		c.log.Warn("archive state read failed", slog.Int("attempt", attempt), slog.Any("error", err))
		if !sleep(base, delay) {
			return nil, false
		}
		delay = grow(delay)
	}
}

// openEvents opens the collector's own events subscription, replaying a few seconds so a start
// between it and the list is not lost; replayed events are idempotent (the sampler's D2).
func (c *Collector) openEvents(base context.Context) (*docker.EventStream, bool) {
	delay := retryMin
	for {
		evs, err := c.cfg.Engine.OpenEvents(base, docker.EventOptions{
			HostID: c.cfg.HostID, Since: docker.SinceToken(time.Now().Add(-eventsReplay)),
		})
		if err == nil {
			c.mu.Lock()
			c.evs = evs
			c.mu.Unlock()
			return evs, true
		}
		c.log.Warn("archive events subscription failed", slog.Any("error", err))
		if !sleep(base, delay) {
			return nil, false
		}
		delay = grow(delay)
	}
}

// list is the startup inventory, every container in every state, retried until it succeeds.
func (c *Collector) list(base context.Context) (*messagingv1.ListContainersResponse, bool) {
	delay := retryMin
	for {
		ctx, cancel := context.WithTimeout(base, checkTimeout)
		list, err := c.cfg.Engine.ListContainers(ctx)
		cancel()
		if err == nil {
			return list, true
		}
		c.log.Warn("archive container list failed", slog.Any("error", err))
		if !sleep(base, delay) {
			return nil, false
		}
		delay = grow(delay)
	}
}

// inventory creates an entry per listed container with its record's cursors, enqueues running ones
// before stopped ones, each in list order, and admits up to the cap (spec D9). A record for a
// container not listed gets no entry, read or count: the container is gone, so the record gets one
// removal marker at at, the time the list returned, unless its removed_unix_nano is already set
// (spec L1-M8-A08 D7, which supersedes the last sentence of A07 D9).
func (c *Collector) inventory(list *messagingv1.ListContainersResponse,
	records map[string]*messagingv1.ArchiveState_ContainerRecord, at int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	var running, stopped []*entry
	for _, s := range list.GetContainers() {
		id := s.GetContainerId()
		if _, dup := c.entries[id]; dup {
			continue
		}
		e := &entry{phase: phasePending, running: isRunning(s.GetState())}
		if r := records[id]; r != nil {
			e.hadState, e.cursors = true, [2]cursor{cursorFrom(r.GetStdout()), cursorFrom(r.GetStderr())}
		}
		c.entries[id] = e
		if e.running {
			running = append(running, e)
		} else {
			stopped = append(stopped, e)
		}
	}
	for _, e := range append(running, stopped...) {
		c.seq++
		e.seq = c.seq
	}
	marked := c.markGoneLocked(records, at)
	c.admitLocked()
	c.gaugesLocked()
	n := c.countersLocked()
	c.log.Info("archive collector started", slog.Int("containers", len(c.entries)),
		slog.Int("backfilling", n.Backfilling), slog.Int("over_cap", n.OverCap), slog.Int("removal_markers", marked))
}

// markGoneLocked queues one removal marker per record whose container is not listed and whose
// removed_unix_nano is 0, in id order, and returns how many it queued (A08 D7). A record's
// existence is D5's "has archived lines". An id Publish would refuse forever is skipped.
func (c *Collector) markGoneLocked(records map[string]*messagingv1.ArchiveState_ContainerRecord, at int64) int {
	var gone []string
	for id, r := range records {
		if c.entries[id] == nil && r.GetRemovedUnixNano() == 0 {
			gone = append(gone, id)
		}
	}
	sort.Strings(gone)
	queued := 0
	for _, id := range gone {
		if err := docker.ValidateContainerID(id); err != nil {
			c.log.Warn("archive state record skipped", slog.Any("error", err)) // the error never echoes the id
			continue
		}
		if c.enqueueLocked(marker{id: id, at: at}) {
			queued++
		}
	}
	return queued
}

// isRunning: a paused or restarting container keeps its log growing, so it is followed (spec §6.4).
func isRunning(st messagingv1.ContainerState) bool {
	return st == messagingv1.ContainerState_CONTAINER_STATE_RUNNING ||
		st == messagingv1.ContainerState_CONTAINER_STATE_PAUSED ||
		st == messagingv1.ContainerState_CONTAINER_STATE_RESTARTING
}

// apply is one event row of the spec §6.4 transition table; at is the event's
// timestamp_unix_nano, the removal marker's time on a destroy (A08 D6).
func (c *Collector) apply(action, id string, at int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	e := c.entries[id]
	switch action {
	case actionStart:
		c.startLocked(id, e)
	case actionDie:
		if e != nil {
			e.running = false // a following read ends at EOF by itself
		}
	case actionDestroy:
		if e == nil {
			return // never tracked, or already forgotten: a startup or notFound marker covers it (A08 D6)
		}
		switch e.phase {
		case phasePending:
			delete(c.entries, id)
			if e.hadState {
				c.removedBehindLocked(id)
			}
			c.markLocked(id, e, at)
		case phaseDrained:
			delete(c.entries, id)
			c.markLocked(id, e, at)
		default:
			// Decided when the read ends (D8): a read still delivering is let finish, and settle
			// sends the marker after its last PubAck.
			e.destroyed, e.removedAt = true, at
			if !e.reading && e.cancel != nil {
				e.cancel()
			}
		}
	default:
		return
	}
	c.admitLocked()
	c.gaugesLocked()
}

// startLocked: a drained or unknown container follows at once with no token, from its in-memory
// cursors or nil ones, when a slot is free (D8); else it waits. A start of an entry that holds a
// read only marks it running, so a replayed start opens nothing and a die-then-start before the
// old follow ended still reopens.
func (c *Collector) startLocked(id string, e *entry) {
	if e == nil {
		e = &entry{running: true}
		c.entries[id] = e
	} else {
		e.running = true
		if e.phase != phaseDrained {
			return
		}
	}
	if c.slotsLocked() < c.cfg.MaxContainers {
		e.phase = phaseFollowing
		c.spawnLocked(id, e, false)
		return
	}
	e.phase = phasePending
	c.seq++
	e.seq = c.seq
}

// slotsLocked counts the entries that hold or want a read: backfilling plus following (D9).
func (c *Collector) slotsLocked() int {
	n := 0
	for _, e := range c.entries {
		if e.phase == phaseBackfilling || e.phase == phaseFollowing {
			n++
		}
	}
	return n
}

// admitLocked fills free slots from the pending set, running first, then in arrival order (D9).
// It ends every transition, so a freed slot never stays empty while a container waits.
func (c *Collector) admitLocked() {
	if c.closed {
		return
	}
	free := c.cfg.MaxContainers - c.slotsLocked()
	if free <= 0 {
		return
	}
	var pending []string
	for id, e := range c.entries {
		if e.phase == phasePending {
			pending = append(pending, id)
		}
	}
	sort.Slice(pending, func(i, j int) bool {
		a, b := c.entries[pending[i]], c.entries[pending[j]]
		if a.running != b.running {
			return a.running
		}
		return a.seq < b.seq
	})
	for _, id := range pending[:min(free, len(pending))] {
		e := c.entries[id]
		e.phase = phaseBackfilling
		c.spawnLocked(id, e, true)
	}
}

func (c *Collector) spawnLocked(id string, e *entry, backfill bool) {
	ctx, cancel := context.WithCancel(c.base)
	e.cancel = cancel
	c.wg.Add(1)
	w := &worker{c: c, id: id, e: e, backfill: backfill}
	go w.run(ctx)
}

// forgetLocked drops a destroyed container. It counts as removed behind unless its last read
// ended at a clean EOF with every entry acknowledged (D8).
func (c *Collector) forgetLocked(id string, e *entry, behind bool) {
	if c.entries[id] == e {
		delete(c.entries, id)
	}
	if e.cancel != nil {
		e.cancel()
		e.cancel = nil
	}
	if behind {
		c.removedBehindLocked(id)
	}
}

func (c *Collector) removedBehindLocked(id string) {
	c.totals.RemovedBehind++
	c.cfg.Metrics.ArchiveContainerRemovedBehindTotal.Inc()
	c.log.Warn("archive container removed behind", logging.ContainerID(id))
}

// markLocked queues a forgotten container's removal marker at at, when it has archived lines: a
// state record, or a cursor a PubAck advanced (A08 D5). Every caller runs after the container's
// last PubAck, so the marker follows its last batch.
func (c *Collector) markLocked(id string, e *entry, at int64) {
	if e.hadState || e.cursors[0].set || e.cursors[1].set {
		c.enqueueLocked(marker{id: id, at: at})
	}
}

// enqueueLocked appends m for sendMarkers and kicks it without blocking. Over maxPendingMarkers the
// new marker is dropped and counted (invariant 5, A08 D9): the next start re-derives it from state.
// No-op once closed: Close abandons the queue (A08 D11).
func (c *Collector) enqueueLocked(m marker) bool {
	if c.closed {
		return false
	}
	if len(c.markers) >= maxPendingMarkers {
		c.totals.MarkersDropped++
		c.log.Warn("archive removal marker dropped", logging.ContainerID(m.id),
			slog.Int("queued", len(c.markers)), slog.Uint64("dropped_total", c.totals.MarkersDropped))
		return false
	}
	c.markers = append(c.markers, m)
	select {
	case c.kick <- struct{}{}:
	default: // a kick is already pending; sendMarkers re-checks the queue after every wake
	}
	return true
}

// sendMarkers is the one goroutine that publishes removal markers, oldest first, on base (A08 D8).
// A refused or failed publish retries the same bytes under the same Nats-Msg-Id at 1 s doubling to
// 30 s, counted only in PublishRetries; the head is popped on its PubAck.
func (c *Collector) sendMarkers(base context.Context) {
	defer c.wg.Done()
	for {
		c.mu.Lock()
		n := len(c.markers)
		var m marker
		if n > 0 {
			m = c.markers[0]
		}
		c.mu.Unlock()
		if n == 0 {
			select {
			case <-base.Done():
				return
			case <-c.kick:
				continue
			}
		}
		if !c.publishMarker(base, m) {
			return
		}
		c.mu.Lock()
		c.markers[0] = marker{}
		if c.markers = c.markers[1:]; len(c.markers) == 0 {
			c.markers = nil // release the backing array
		}
		c.totals.Markers++
		c.mu.Unlock()
	}
}

// publishMarker publishes m until a PubAck, or reports false when base ends first.
func (c *Collector) publishMarker(base context.Context, m marker) bool {
	out := &messagingv1.ArchiveLogBatch{
		SchemaVersion: schemaVersion, HostId: c.cfg.HostID, ContainerId: m.id, RemovedUnixNano: m.at,
	}
	id := msgID(out)
	delay := retryMin
	attempts := 0
	for {
		err := c.cfg.Transport.Publish(base, out, id)
		if err == nil {
			break
		}
		if base.Err() != nil {
			return false
		}
		attempts++
		if attempts == 1 {
			c.log.Warn("archive removal marker paused", logging.ContainerID(m.id), slog.Any("error", err))
		}
		if !sleep(base, delay) {
			return false
		}
		delay = grow(delay)
		c.addRetry()
	}
	c.log.Info("archive removal marker published", logging.ContainerID(m.id), slog.Int("retries", attempts))
	return true
}

// gaugesLocked sets the four archive_containers series from the entries.
func (c *Collector) gaugesLocked() {
	n := c.countersLocked()
	g := c.cfg.Metrics.ArchiveContainers
	g.With(stateFollowing).Set(int64(n.Following))
	g.With(stateBackfilling).Set(int64(n.Backfilling))
	g.With(stateDrained).Set(int64(n.Drained))
	g.With(stateOverCap).Set(int64(n.OverCap))
}

// report logs the counters once per countersLogInterval, only when something changed. Ids and
// counts only (L1_DESIGN.md §6.6).
func (c *Collector) report(last Counters) Counters {
	n := c.Counters()
	if n == last {
		return last
	}
	c.log.Info("archive collector",
		slog.Int("following", n.Following), slog.Int("backfilling", n.Backfilling),
		slog.Int("drained", n.Drained), slog.Int("over_cap", n.OverCap),
		slog.Uint64("lines_published_total", n.LinesPublished), slog.Uint64("bytes_published_total", n.BytesPublished),
		slog.Uint64("publish_retries_total", n.PublishRetries), slog.Uint64("backpressure_seconds_total", n.BackpressureSeconds),
		slog.Uint64("out_of_order_total", n.OutOfOrder), slog.Uint64("removed_behind_total", n.RemovedBehind),
		slog.Uint64("skipped_total", n.Skipped),
		slog.Uint64("removal_markers_total", n.Markers), slog.Uint64("removal_markers_dropped_total", n.MarkersDropped))
	return n
}

// floor is a nil-cursor stream's oldest line (spec D5): now − BackfillMaxAge, or 0 for no floor.
func (c *Collector) floor() int64 {
	if c.cfg.BackfillMaxAge <= 0 {
		return 0
	}
	return max(0, time.Now().Add(-c.cfg.BackfillMaxAge).UnixNano())
}

// sleep waits d, or reports false when ctx ends first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func grow(d time.Duration) time.Duration {
	if d *= 2; d > retryMax {
		return retryMax
	}
	return d
}
