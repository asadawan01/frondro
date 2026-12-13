// Package sampler is the agent's always-on stats sampler (L1_SCOPE.md §3.3.5, 🔶19; spec
// L1-M5-A04). It keeps one Docker stats stream per running container, up to MaxContainers, and a
// 5-minute, 600-sample window per sampled container in memory. A stopped container's window is
// kept until it ages out. A stats lease for a sampled container taps the sampler through the
// registry's OpenStats seam instead of opening a second Docker stream; every other lease gets
// today's on-demand opener, Config.Fallback.
//
// Three properties are load-bearing and none is visible from a signature.
//
//   - At most one Docker stats stream per container at every instant (ARCHITECTURE.md §54 #17,
//     spec D7): a container with a live fallback is never sampled, and a new sampling goroutine
//     first waits for its predecessor's reader to return.
//   - Every window is bounded by age, count and number of containers, and every skip and drop is
//     counted (L1_DESIGN.md §2 invariant 5). Age is the agent's clock, never the daemon's (D4).
//   - The window is volatile and never published whole: this package imports no natsclient; a tap
//     reaches only the registry's Core NATS stats sink, and an Observer (the durable metrics
//     publisher, spec L2-M1-A01) receives each admitted sample and each destroy, never the window
//     (invariant 6).
//
// Docker is reached only through internal/docker (invariant 1). Counters are in-process with a
// once-a-minute log line and no metric name, because L1_SCOPE.md §3.7 is closed (D5).
package sampler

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

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// Engine is the part of docker.Engine the sampler uses. docker.Engine and *docker.Fake satisfy it.
type Engine interface {
	ListContainers(ctx context.Context) (*messagingv1.ListContainersResponse, error)
	GetContainer(ctx context.Context, id string) (*messagingv1.ContainerDetail, error)
	OpenStats(ctx context.Context, opts docker.StatsOptions) (*docker.StatsStream, error)
	OpenEvents(ctx context.Context, opts docker.EventOptions) (*docker.EventStream, error)
}

// Observer receives what the sampler samples, for the durable metrics publisher (L2_SCOPE.md
// §3.3.3; spec L2-M1-A01 D1, D2). Every call is made with the sampler's lock held: an
// implementation returns promptly, never blocks, does no I/O and never calls the Sampler.
type Observer interface {
	// Sampled is every admitted sample, once, in admission order per container, after it joined
	// the window and the taps. m is the window's own pointer and is immutable (D22): read it,
	// never mutate it.
	Sampled(containerID string, m *messagingv1.ContainerStats)
	// Destroyed reports a container seen destroyed: every destroy event of the sampler's own
	// subscription, sampled or not, with Docker's event time and the event's name; and a sampled
	// container whose stream ended and whose inspect found it gone, with the agent's clock and no
	// name. It may repeat for one id.
	Destroyed(containerID, name string, atUnixNano int64)
}

// Config configures New. Every field but Logger and Observer is required.
type Config struct {
	HostID        string               // samples and taps carry it (invariant 8)
	Engine        Engine               // the only way to Docker
	MaxContainers int                  // 1..512; key 0 is the caller's branch and New rejects it
	Interval      time.Duration        // > 0; the same cadence as a fallback stream
	Fallback      stream.OpenStatsFunc // today's on-demand opener (spec D18)
	Logger        *slog.Logger         // nil → discard
	Observer      Observer             // nil → nothing is observed and the sampler is exactly as before (spec L2-M1-A01 D1)
}

// Window bounds: scope §3.3.5. Constants by intent; no operator key (events.go:41-44 precedent).
const (
	WindowMaxAge     = 5 * time.Minute
	WindowMaxSamples = 600
)

const (
	maxContainers       = 512
	sweepInterval       = 10 * time.Second // drops aged-out entries; reads trim regardless (D4)
	countersLogInterval = time.Minute      // D5; the D-108 cadence
	restartMin          = time.Second      // D15 backoff, doubling to restartMax
	restartMax          = 30 * time.Second
	checkTimeout        = 10 * time.Second // bound on one ListContainers or GetContainer call
	listRetryMax        = 30 * time.Second // initial-list backoff cap (1 s doubling)
	eventsReplay        = 5 * time.Second  // D2: covers the gap before the daemon registers the request
)

// The three Docker actions the sampler acts on (D14); every other action is ignored.
const (
	actionStart   = "start"
	actionDie     = "die"
	actionDestroy = "destroy"
)

// ErrInvalidConfig is returned by New for a config it cannot run with.
var ErrInvalidConfig = errors.New("sampler: invalid config")

var errNotStartable = errors.New("sampler: already started or closed")

// Counters is a snapshot. The first five are gauges computed at call time; the rest are totals
// since New. Every skip and drop the sampler makes is one of them (invariant 5).
type Counters struct {
	Sampled   int // entries running: one Docker stats stream each
	Stopped   int // entries not running, their windows ageing out
	Pending   int // running containers left unsampled by the cap or a live fallback
	Taps      int // live taps
	Fallbacks int // live fallback sources

	CapSkips        uint64 // containers put in pending because the cap was full with nothing to evict
	SampleRejects   uint64 // placeholder or out-of-order samples refused (D16)
	SampleDrops     uint64 // samples dropped by the 600 bound
	WindowEvictions uint64 // non-running windows dropped early to admit a running container
	TapSupersedes   uint64 // stale samples superseded in a tap's one-deep channel
	WindowAgeOuts   uint64 // non-running entries dropped after their window emptied by age
	StreamRestarts  uint64 // reopens after a stream ended while its container ran (D15)
}

type state int

const (
	stateRunning state = iota
	stateStopped
	stateDestroyed
)

// slot is one admitted sample with its agent arrival stamp (D4), which is never serialized.
// The sample is immutable after admission: the window, the taps and later readers share it (D22).
type slot struct {
	at time.Time
	s  *messagingv1.ContainerStats
}

type entry struct {
	state  state
	window []slot             // oldest first; len ≤ WindowMaxSamples
	taps   map[*tap]struct{}  // a tapped entry is pinned: never evicted or dropped (D8)
	cancel context.CancelFunc // running only: ends this container's sampling goroutine
	token  uint64             // per sampling goroutine; a stale goroutine's callbacks are no-ops
}

func newEntry() *entry { return &entry{state: stateRunning, taps: map[*tap]struct{}{}} }

// Sampler is safe for concurrent use. One mutex guards all of its state, and nothing blocks
// while holding it: opens and checks run in the sampling goroutines with the lock released.
type Sampler struct {
	cfg Config
	log *slog.Logger

	mu        sync.Mutex
	entries   map[string]*entry        // ≤ MaxContainers (invariant 5)
	pending   map[string]uint64        // running-but-unsampled id → insertion seq (D17)
	seq       uint64                   // last pending insertion
	fallbacks map[string]int           // live fallback sources per container (D7)
	inflight  map[string]chan struct{} // newest sampling goroutine's done per container; outlives the entry
	totals    Counters                 // the totals; the gauges are computed in Counters
	tokens    uint64
	started   bool
	closed    bool
	base      context.Context
	cancel    context.CancelFunc
	evs       *docker.EventStream

	wg        sync.WaitGroup // the control goroutine and every sampling goroutine
	closeOnce sync.Once
}

// New validates cfg and starts nothing.
func New(cfg Config) (*Sampler, error) {
	switch {
	case strings.TrimSpace(cfg.HostID) == "":
		return nil, fmt.Errorf("%w: host id is empty", ErrInvalidConfig)
	case cfg.Engine == nil:
		return nil, fmt.Errorf("%w: no engine", ErrInvalidConfig)
	case cfg.MaxContainers < 1 || cfg.MaxContainers > maxContainers:
		return nil, fmt.Errorf("%w: max containers %d, want 1..%d", ErrInvalidConfig, cfg.MaxContainers, maxContainers)
	case cfg.Interval <= 0:
		return nil, fmt.Errorf("%w: interval %v must be positive", ErrInvalidConfig, cfg.Interval)
	case cfg.Fallback == nil:
		return nil, fmt.Errorf("%w: no fallback opener", ErrInvalidConfig)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Sampler{
		cfg:       cfg,
		log:       log,
		entries:   map[string]*entry{},
		pending:   map[string]uint64{},
		fallbacks: map[string]int{},
		inflight:  map[string]chan struct{}{},
	}, nil
}

// Start opens the sampler's own events subscription and starts the control goroutine, which
// lists the running containers and then follows events (D2). It may be called once. ctx bounds
// everything the sampler runs; Close is the explicit shutdown path.
func (s *Sampler) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.started || s.closed {
		s.mu.Unlock()
		return errNotStartable
	}
	s.started = true
	s.base, s.cancel = context.WithCancel(ctx)
	base := s.base
	s.mu.Unlock()

	// Events first, then the list, replaying a few seconds so a start in between is not lost.
	// Replayed events are idempotent (§6.3). It never taps the forwarder's channel: that one
	// blocks for as long as NATS is down (D2).
	evs, err := s.cfg.Engine.OpenEvents(base, docker.EventOptions{
		HostID: s.cfg.HostID, Since: docker.SinceToken(time.Now().Add(-eventsReplay)),
	})
	if err != nil {
		s.cancel()
		return fmt.Errorf("sampler: open events: %w", err)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = evs.Close()
		return errNotStartable
	}
	s.evs = evs
	s.wg.Add(1)
	s.mu.Unlock()
	go s.control(base, evs)
	return nil
}

// Close ends every tap, cancels every stream and joins every goroutine. It is idempotent and
// blocking; every call returns only once the first has finished. The caller closes the
// registry first, so taps are detached by their owners before this runs (§6.5).
func (s *Sampler) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		cancel := s.cancel
		for _, e := range s.entries {
			for t := range e.taps {
				t.endLocked()
			}
			clear(e.taps)
		}
		s.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		s.wg.Wait()
		s.mu.Lock()
		evs := s.evs
		s.mu.Unlock()
		if evs != nil {
			_ = evs.Close()
		}
	})
	return nil
}

// Window returns a copy of containerID's window, oldest first and trimmed by age, or nil when the
// container is not sampled or its window is empty. The samples are shared and must not be
// mutated (D22). A nil *Sampler (STATS_WINDOW_MAX_CONTAINERS = 0) samples nothing, so it answers
// nil rather than panic when it reaches a caller inside an interface (spec L1-M5-A05 D6).
func (s *Sampler) Window(containerID string) []*messagingv1.ContainerStats {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[containerID]
	if e == nil {
		return nil
	}
	trimLocked(e, time.Now())
	if len(e.window) == 0 {
		return nil
	}
	out := make([]*messagingv1.ContainerStats, len(e.window))
	for i, sl := range e.window {
		out[i] = sl.s
	}
	return out
}

// Counters returns a snapshot of the counters (§6.4).
func (s *Sampler) Counters() Counters {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.totals
	for _, e := range s.entries {
		if e.state == stateRunning {
			c.Sampled++
		} else {
			c.Stopped++
		}
		c.Taps += len(e.taps)
	}
	c.Pending = len(s.pending)
	for _, n := range s.fallbacks {
		c.Fallbacks += n
	}
	return c
}

// control is the one goroutine that owns lifecycle: the initial list, then events, the sweep
// and the counters line. It never blocks inside a handler, because a full EventStream blocks
// its daemon reader (§7 gotchas): opens and checks happen in the sampling goroutines.
func (s *Sampler) control(base context.Context, evs *docker.EventStream) {
	defer s.wg.Done()
	if !s.listRunning(base) {
		return
	}
	sweep := time.NewTicker(sweepInterval)
	defer sweep.Stop()
	report := time.NewTicker(countersLogInterval)
	defer report.Stop()
	var last Counters
	for {
		select {
		case <-base.Done():
			return
		case e, ok := <-evs.Events():
			if !ok {
				return
			}
			s.apply(e)
		case <-sweep.C:
			s.sweep()
		case <-report.C:
			last = s.report(last)
		}
	}
}

// listRunning samples every RUNNING and PAUSED container (D14), retrying the list with a
// doubling backoff until it succeeds or base ends. Until it succeeds every lease falls back.
func (s *Sampler) listRunning(base context.Context) bool {
	delay := restartMin
	for {
		ctx, cancel := context.WithTimeout(base, checkTimeout)
		list, err := s.cfg.Engine.ListContainers(ctx)
		cancel()
		if err == nil {
			s.mu.Lock()
			for _, c := range list.GetContainers() {
				if sampleable(c.GetState()) {
					s.startLocked(c.GetContainerId())
				}
			}
			s.backfillLocked()
			s.mu.Unlock()
			return true
		}
		s.log.Debug("stats sampler list failed", slog.Any("error", err))
		if !sleep(base, delay) {
			return false
		}
		delay = grow(delay, listRetryMax)
	}
}

// sampleable: a paused container keeps its running task, so its stats stay valid (D14).
func sampleable(st messagingv1.ContainerState) bool {
	return st == messagingv1.ContainerState_CONTAINER_STATE_RUNNING ||
		st == messagingv1.ContainerState_CONTAINER_STATE_PAUSED
}

// apply is §6.3's event table. Every destroy is also reported to the Observer, sampled or not,
// with Docker's time and the event's name (spec L2-M1-A01 D2).
func (s *Sampler) apply(e *messagingv1.DockerEvent) {
	id := e.GetContainerId()
	s.mu.Lock()
	defer s.mu.Unlock()
	switch e.GetAction() {
	case actionStart:
		s.startLocked(id)
	case actionDie:
		s.dieLocked(id)
	case actionDestroy:
		s.destroyLocked(id)
		s.observeDestroyLocked(id, e.GetContainerName(), e.GetTimestampUnixNano())
	default:
		return
	}
	s.backfillLocked()
}

// startLocked is §6.3's start row. A repeated start for a running entry is a no-op, so a
// replayed event never opens a second stream.
func (s *Sampler) startLocked(id string) {
	if e := s.entries[id]; e != nil {
		switch e.state {
		case stateRunning:
			return
		case stateStopped:
			e.state = stateRunning // the window continues
			s.spawnLocked(id, e)
			return
		case stateDestroyed:
			delete(s.entries, id)
		}
	}
	if _, waiting := s.pending[id]; waiting {
		return
	}
	if s.fallbacks[id] > 0 { // D7: its fallback holds the container's one Docker stream
		s.enqueueLocked(id)
		return
	}
	if !s.admitLocked() {
		s.enqueueLocked(id)
		s.totals.CapSkips++
		return
	}
	e := newEntry()
	s.entries[id] = e
	s.spawnLocked(id, e)
}

// dieLocked closes the container's stream and keeps its window (D15); an entry with nothing to
// keep is dropped at once.
func (s *Sampler) dieLocked(id string) {
	delete(s.pending, id)
	e := s.entries[id]
	if e == nil || e.state != stateRunning {
		return
	}
	e.state = stateStopped
	stopSamplingLocked(e)
	trimLocked(e, time.Now())
	if len(e.window) == 0 && len(e.taps) == 0 {
		delete(s.entries, id)
	}
}

// destroyLocked ends the container's taps, as the daemon's EOF ends today's stream, and keeps
// its window until it ages out; the entry is never tapped again (D3).
func (s *Sampler) destroyLocked(id string) {
	delete(s.pending, id)
	e := s.entries[id]
	if e == nil || e.state == stateDestroyed {
		return
	}
	stopSamplingLocked(e)
	for t := range e.taps {
		t.endLocked()
	}
	clear(e.taps)
	e.state = stateDestroyed
	trimLocked(e, time.Now())
	if len(e.window) == 0 {
		delete(s.entries, id)
	}
}

// goneLocked is destroyLocked for a sampled container whose stream ended and whose inspect found
// it gone: there is no Docker time, so the Observer gets the agent's clock and no name (D2 b).
func (s *Sampler) goneLocked(id string) {
	s.destroyLocked(id)
	s.observeDestroyLocked(id, "", time.Now().UnixNano())
}

func (s *Sampler) observeDestroyLocked(id, name string, at int64) {
	if o := s.cfg.Observer; o != nil {
		o.Destroyed(id, name, at)
	}
}

func stopSamplingLocked(e *entry) {
	if e.cancel != nil {
		e.cancel()
		e.cancel = nil
	}
}

func (s *Sampler) enqueueLocked(id string) {
	s.seq++
	s.pending[id] = s.seq
}

// admitLocked makes room for one entry (D17): a free slot, else evict the unpinned non-running
// entry with the oldest last sample (an empty window counts as oldest), else false.
func (s *Sampler) admitLocked() bool {
	if len(s.entries) < s.cfg.MaxContainers {
		return true
	}
	var victim string
	var oldest time.Time
	found := false
	for id, e := range s.entries {
		if e.state == stateRunning || len(e.taps) > 0 {
			continue
		}
		var last time.Time
		if n := len(e.window); n > 0 {
			last = e.window[n-1].at
		}
		if !found || last.Before(oldest) || (last.Equal(oldest) && id < victim) {
			victim, oldest, found = id, last, true
		}
	}
	if !found {
		return false
	}
	delete(s.entries, victim)
	s.totals.WindowEvictions++
	return true
}

// backfillLocked admits pending containers in insertion order while there is room, skipping
// any with a live fallback (D7, D17). It ends every transition, so a freed slot never stays
// empty while a running container waits.
func (s *Sampler) backfillLocked() {
	if s.closed || len(s.pending) == 0 {
		return
	}
	ids := make([]string, 0, len(s.pending))
	for id := range s.pending {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return s.pending[ids[i]] < s.pending[ids[j]] })
	for _, id := range ids {
		if s.fallbacks[id] > 0 {
			continue
		}
		if !s.admitLocked() {
			return
		}
		delete(s.pending, id)
		e := newEntry()
		s.entries[id] = e
		s.spawnLocked(id, e)
	}
}

// sweep drops entries whose windows emptied by age; Window trims on every read regardless.
func (s *Sampler) sweep() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for id, e := range s.entries {
		s.reapLocked(id, e, now)
	}
	s.backfillLocked()
}

// reapLocked trims e and drops it when it is not running, empty and untapped.
func (s *Sampler) reapLocked(id string, e *entry, now time.Time) {
	trimLocked(e, now)
	if e.state != stateRunning && len(e.window) == 0 && len(e.taps) == 0 {
		delete(s.entries, id)
		s.totals.WindowAgeOuts++
	}
}

// trimLocked drops samples that arrived WindowMaxAge or longer ago. Not a drop: it is the
// window's definition.
func trimLocked(e *entry, now time.Time) {
	n := 0
	for n < len(e.window) && now.Sub(e.window[n].at) >= WindowMaxAge {
		e.window[n] = slot{}
		n++
	}
	e.window = e.window[n:]
	if len(e.window) == 0 {
		e.window = nil
	}
}

// report logs the counters once per countersLogInterval, only when something changed. Ids and
// counts only (L1_DESIGN.md §6.6).
func (s *Sampler) report(last Counters) Counters {
	c := s.Counters()
	if c == last {
		return last
	}
	s.log.Info("stats sampler",
		slog.Int("sampled", c.Sampled), slog.Int("stopped", c.Stopped), slog.Int("pending", c.Pending),
		slog.Int("taps", c.Taps), slog.Int("fallbacks", c.Fallbacks),
		slog.Uint64("cap_skips_total", c.CapSkips), slog.Uint64("sample_rejects_total", c.SampleRejects),
		slog.Uint64("sample_drops_total", c.SampleDrops), slog.Uint64("window_evictions_total", c.WindowEvictions),
		slog.Uint64("tap_supersedes_total", c.TapSupersedes), slog.Uint64("window_age_outs_total", c.WindowAgeOuts),
		slog.Uint64("stream_restarts_total", c.StreamRestarts))
	return c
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

func grow(d, limit time.Duration) time.Duration {
	if d *= 2; d > limit {
		return limit
	}
	return d
}
