// Package metrics is the agent's durable metrics publisher (L2_SCOPE.md §3.3.3; L1 🔶23 = L2 🔶8;
// spec L2-M1-A01). It observes the stats sampler — every admitted sample and every destroy —
// records it at METRICS_RESOLUTION, and every METRICS_FLUSH_INTERVAL publishes one
// ContainerMetricsBatch per host to OBS_METRICS through Transport, one awaited PubAck at a time.
//
// Three properties are load-bearing and none is visible from a signature.
//
//   - It adds no Docker stream (ARCHITECTURE.md §54 #17): samples arrive only through the
//     sampler's Observer calls, and the only Docker call is one inspect per container per session
//     for its identity (spec D3).
//   - Every bound is explicit and every loss is counted (invariant 5): a byte-bounded buffer that
//     evicts its oldest unsent batch, at most 4096 containers and 600 points each between cuts,
//     and batches of at most MaxBatchBytes (spec D10, D13, D14, D17).
//   - Sampled and Destroyed run under the sampler's lock: they take only this package's mutex, do
//     no I/O and never block, so a stalled NATS never delays sampling or the live taps.
//
// Docker is reached only through internal/docker (invariant 1); NATS only through Transport — this
// package imports no natsclient (spec D21). Logs carry ids, counts and sizes only.
package metrics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// Engine is the part of docker.Engine the publisher uses; docker.Engine and *docker.Fake satisfy it.
type Engine interface {
	ContainerIdentity(ctx context.Context, id string) (*messagingv1.ContainerMetrics_Identity, error)
}

// Transport is satisfied by *natsclient.MetricsPublisher (spec D12). Publish returns nil on any
// PubAck, a duplicate included; every failure is the publisher's to retry.
type Transport interface {
	Publish(ctx context.Context, data []byte, msgID string) error
}

// Config configures New. Every field but MaxBatchBytes and Logger is required.
type Config struct {
	HostID         string        // batch host_id and the Nats-Msg-Id prefix (invariant 8)
	Engine         Engine        // the identity inspect (D3)
	Transport      Transport     // OBS_METRICS (D12)
	Resolution     time.Duration // 1s..60s, whole milliseconds, a whole multiple of SampleInterval (D5)
	SampleInterval time.Duration // > 0: STATS_SAMPLE_INTERVAL, the sampler's cadence
	FlushInterval  time.Duration // ≥ Resolution
	BufferBytes    int           // ≥ 2 × MaxBatchBytes (D9, D13)
	MaxBatchBytes  int           // 0 → DefaultMaxBatchBytes; a test may lower it
	Logger         *slog.Logger  // nil → discard
}

// DefaultMaxBatchBytes bounds one encoded batch (D10): headroom under the server's max_payload
// 1MB, which nats.go enforces on the client side.
const DefaultMaxBatchBytes = 512 << 10

const (
	maxTracks           = 4096            // D17; P01's per-host container bound
	maxPendingPoints    = 600             // D17; sampler.WindowMaxSamples
	trackLinger         = 5 * time.Minute // D17; sampler.WindowMaxAge, restated not imported (D21)
	identityTimeout     = 2 * time.Second // bound on one inspect (D3)
	closeFlushTimeout   = 2 * time.Second // D16
	retryMin            = time.Second     // D15; the archive collector's values
	retryMax            = 30 * time.Second
	countersLogInterval = time.Minute // D14; the D-108 cadence
	minResolution       = time.Second // metrics.proto:23
	maxResolution       = time.Minute
	schemaVersion       = 1
)

// ErrInvalidConfig is returned by New for a config it cannot run with.
var ErrInvalidConfig = errors.New("metrics: invalid config")

var errNotStartable = errors.New("metrics: already started or closed")

// Counters is a snapshot. The first three are gauges computed at call time; the rest are totals
// since New. BatchesCut == BatchesPublished + BatchesDropped + BatchesAbandoned + BufferedBatches.
type Counters struct {
	Containers, BufferedBatches, BufferedBytes int // tracks; queued batches; Σ len(data), the in-flight one included

	SamplesObserved, PointsCut, MarkersCut, BatchesCut uint64
	BatchesPublished                                   uint64 // PubAcked, duplicates included (heartbeat 15.2)
	BatchesDropped                                     uint64 // evicted unacknowledged from a full buffer (heartbeat 15.3)
	BatchesAbandoned                                   uint64 // still buffered when Close gave up (D16)
	PublishFailures                                    uint64 // failed attempts, retried: not a loss
	IdentityFailures                                   uint64 // failed inspects, retried or replaced by the fallback: not a loss
	PointsDropped                                      uint64 // D14's in-process point losses
	MarkersDropped                                     uint64
}

// track is one container's recording state between cuts.
type track struct {
	identity  *messagingv1.ContainerMetrics_Identity // nil until resolved (D3)
	name      string                                 // from the destroy event: the marker's fallback name
	points    []*messagingv1.ContainerMetrics_Sample // closed points not yet cut, oldest first, ≤ maxPendingPoints
	open      *window                                // R > S only: the window being filled (D4)
	newest    int64                                  // newest recorded timestamp_unix_nano
	lastAt    time.Time                              // agent clock of the newest sample (idle sweep)
	removed   int64                                  // the marker's time; 0 = none (D2)
	markerOut time.Time                              // zero until the marker left in a batch
}

// pending reports whether the track holds anything a cut has yet to send.
func (t *track) pending() bool {
	return len(t.points) > 0 || t.open != nil || (t.removed != 0 && t.markerOut.IsZero())
}

// window is one coarse resolution window being filled (D4).
type window struct {
	k       int64                       // ⌊timestamp / R⌋
	closeAt time.Time                   // agent clock (D4 c)
	last    *messagingv1.ContainerStats // the sampler's immutable pointer
	cpuPeak *float64                    // a copy; nil while no sample in it carried cpu_percent
	memPeak uint64
}

// queued is one encoded batch and the id every attempt to publish it carries (D11, D12).
type queued struct {
	id   string
	data []byte
}

// Publisher is safe for concurrent use. One mutex guards its state; nothing blocks or does I/O
// while holding it, and nothing in this package calls the sampler.
type Publisher struct {
	cfg    Config
	log    *slog.Logger
	res    int64 // Resolution in ns
	coarse bool  // Resolution > SampleInterval: peaks are kept (D4)
	wake   chan struct{}

	mu       sync.Mutex
	tracks   map[string]*track // ≤ maxTracks (invariant 5)
	buf      []queued          // FIFO, oldest first; Σ len(data) ≤ BufferBytes
	bufBytes int
	inflight bool // buf[0] is being published: never evicted (D13)
	totals   Counters
	started  bool
	closed   bool
	parent   context.Context // Start's ctx: Close's final phase outlives its cancellation
	cancel   context.CancelFunc

	lastT int64 // the previous batch's id time (D11); touched only by the cutter

	wg        sync.WaitGroup // the flusher and the sender
	closeOnce sync.Once
}

// New validates cfg and starts nothing.
func New(cfg Config) (*Publisher, error) {
	if cfg.MaxBatchBytes == 0 {
		cfg.MaxBatchBytes = DefaultMaxBatchBytes
	}
	r := cfg.Resolution
	switch {
	case strings.TrimSpace(cfg.HostID) == "":
		return nil, fmt.Errorf("%w: host id is empty", ErrInvalidConfig)
	case cfg.Engine == nil:
		return nil, fmt.Errorf("%w: no engine", ErrInvalidConfig)
	case cfg.Transport == nil:
		return nil, fmt.Errorf("%w: no transport", ErrInvalidConfig)
	case cfg.SampleInterval <= 0:
		return nil, fmt.Errorf("%w: sample interval %v must be positive", ErrInvalidConfig, cfg.SampleInterval)
	case r < minResolution || r > maxResolution || r%time.Millisecond != 0 || r%cfg.SampleInterval != 0:
		return nil, fmt.Errorf("%w: resolution %v, want %v..%v in whole milliseconds and a whole multiple of the sample interval %v",
			ErrInvalidConfig, r, minResolution, maxResolution, cfg.SampleInterval)
	case cfg.FlushInterval < r:
		return nil, fmt.Errorf("%w: flush interval %v is under the resolution %v", ErrInvalidConfig, cfg.FlushInterval, r)
	case cfg.MaxBatchBytes < 0:
		return nil, fmt.Errorf("%w: max batch bytes %d is negative", ErrInvalidConfig, cfg.MaxBatchBytes)
	case cfg.BufferBytes < 2*cfg.MaxBatchBytes:
		return nil, fmt.Errorf("%w: buffer bytes %d, want at least two batches (%d)", ErrInvalidConfig, cfg.BufferBytes, 2*cfg.MaxBatchBytes)
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Publisher{
		cfg: cfg, log: log, res: r.Nanoseconds(), coarse: r > cfg.SampleInterval,
		wake: make(chan struct{}, 1), tracks: map[string]*track{},
	}, nil
}

// Start starts the flusher and the sender. It may be called once; ctx bounds both, and Close is
// the explicit shutdown path.
func (p *Publisher) Start(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started || p.closed {
		return errNotStartable
	}
	p.started = true
	p.parent = ctx
	run, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	p.wg.Add(2)
	go p.flusher(run)
	go func() {
		defer p.wg.Done()
		p.deliver(run, false)
	}()
	return nil
}

// Close stops the flusher, cuts once more with every open window closed, publishes what it can
// within closeFlushTimeout, abandons and counts the rest, and logs the counters (D16). It is
// idempotent and blocking, and joins every goroutine.
func (p *Publisher) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		started, cancel, parent := p.started, p.cancel, p.parent
		p.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		p.wg.Wait()

		if started {
			now := time.Now()
			deadline := now.Add(closeFlushTimeout)
			// The agent's run ctx is usually done by now; the final phase has its own bound.
			ctx, stop := context.WithDeadline(context.WithoutCancel(parent), deadline)
			p.cut(ctx, now, true, deadline)
			p.deliver(ctx, true)
			stop()
		} else {
			p.mu.Lock()
			for _, t := range p.tracks {
				p.totals.PointsDropped += uint64(len(t.points))
				if t.open != nil {
					p.totals.PointsDropped++
				}
				if t.removed != 0 && t.markerOut.IsZero() {
					p.totals.MarkersDropped++
				}
				t.points, t.open = nil, nil
			}
			p.mu.Unlock()
		}

		p.mu.Lock()
		p.totals.BatchesAbandoned += uint64(len(p.buf))
		p.buf, p.bufBytes = nil, 0
		c := p.countersLocked()
		p.mu.Unlock()
		p.logCounters(c)
	})
	return nil
}

// Sampled records one admitted sample (sampler.Observer; D4). It runs under the sampler's lock.
func (p *Publisher) Sampled(containerID string, m *messagingv1.ContainerStats) {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		p.totals.PointsDropped++
		return
	}
	t := p.trackLocked(containerID)
	if t == nil {
		p.totals.PointsDropped++
		return
	}
	ts := m.GetTimestampUnixNano()
	if t.removed != 0 || ts <= t.newest {
		p.totals.PointsDropped++
		return
	}
	p.totals.SamplesObserved++
	t.newest, t.lastAt = ts, now
	if !p.coarse {
		p.appendLocked(t, point(m))
		return
	}
	k := ts / p.res
	if t.open != nil && t.open.k != k {
		p.closeWindowLocked(t)
	}
	if t.open == nil {
		// D4 c: the window's remaining daemon time, carried onto the agent clock by difference only,
		// so no offset between the two clocks can hold it open.
		t.open = &window{
			k: k, closeAt: now.Add(time.Duration((k+1)*p.res-ts) + p.cfg.SampleInterval),
			last: m, cpuPeak: copyFloat(m.CpuPercent), memPeak: m.GetMemoryUsedBytes(),
		}
		return
	}
	w := t.open
	w.last = m
	if m.CpuPercent != nil && (w.cpuPeak == nil || m.GetCpuPercent() > *w.cpuPeak) {
		w.cpuPeak = copyFloat(m.CpuPercent)
	}
	w.memPeak = max(w.memPeak, m.GetMemoryUsedBytes())
}

// Destroyed records a container's removal marker, once per session (sampler.Observer; D2). It
// runs under the sampler's lock.
func (p *Publisher) Destroyed(containerID, name string, atUnixNano int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		p.totals.MarkersDropped++
		return
	}
	t := p.trackLocked(containerID)
	if t == nil {
		p.totals.MarkersDropped++
		return
	}
	if t.removed != 0 {
		return // a repeat: the marker is pending or already sent
	}
	if atUnixNano <= 0 {
		atUnixNano = time.Now().UnixNano()
	}
	if atUnixNano <= t.newest {
		atUnixNano = t.newest + 1 // the container's last appearance
	}
	if t.open != nil {
		p.closeWindowLocked(t)
	}
	t.removed, t.name = atUnixNano, name
}

// Counters returns a snapshot of the counters (§6.3.7).
func (p *Publisher) Counters() Counters {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.countersLocked()
}

func (p *Publisher) countersLocked() Counters {
	c := p.totals
	c.Containers, c.BufferedBatches, c.BufferedBytes = len(p.tracks), len(p.buf), p.bufBytes
	return c
}

// trackLocked finds or creates id's track. At maxTracks it first evicts the oldest track whose
// marker has left, then the oldest idle one; nil means every track holds pending data (D17).
func (p *Publisher) trackLocked(id string) *track {
	if t := p.tracks[id]; t != nil {
		return t
	}
	if len(p.tracks) >= maxTracks && !p.evictTrackLocked() {
		return nil
	}
	t := &track{}
	p.tracks[id] = t
	return t
}

func (p *Publisher) evictTrackLocked() bool {
	var marked, idle string
	var markedAt, idleAt time.Time
	for id, t := range p.tracks {
		switch {
		case !t.markerOut.IsZero():
			if marked == "" || t.markerOut.Before(markedAt) {
				marked, markedAt = id, t.markerOut
			}
		case !t.pending():
			if idle == "" || t.lastAt.Before(idleAt) {
				idle, idleAt = id, t.lastAt
			}
		}
	}
	switch {
	case marked != "":
		delete(p.tracks, marked)
	case idle != "":
		delete(p.tracks, idle)
	default:
		return false
	}
	return true
}

// appendLocked adds one closed point, dropping and counting the oldest past maxPendingPoints.
func (p *Publisher) appendLocked(t *track, pt *messagingv1.ContainerMetrics_Sample) {
	for len(t.points) >= maxPendingPoints {
		t.points[0] = nil
		t.points = t.points[1:]
		p.totals.PointsDropped++
	}
	t.points = append(t.points, pt)
}

// closeWindowLocked turns the open window into its point: the last sample's values and the
// window's peaks (D4).
func (p *Publisher) closeWindowLocked(t *track) {
	w := t.open
	t.open = nil
	pt := point(w.last)
	pt.CpuPercentPeak = copyFloat(w.cpuPeak)
	pt.MemoryUsedBytesPeak = proto.Uint64(w.memPeak)
	p.appendLocked(t, pt)
}

// point copies a sample's recorded fields; it never aliases the sampler's message.
func point(m *messagingv1.ContainerStats) *messagingv1.ContainerMetrics_Sample {
	return &messagingv1.ContainerMetrics_Sample{
		TimestampUnixNano: m.GetTimestampUnixNano(), CpuUsageNanosecondsTotal: m.GetCpuUsageNanosecondsTotal(),
		NetworkRxBytesTotal: m.GetNetworkRxBytesTotal(), NetworkTxBytesTotal: m.GetNetworkTxBytesTotal(),
		MemoryUsedBytes: m.GetMemoryUsedBytes(), MemoryLimitBytes: m.GetMemoryLimitBytes(), OnlineCpus: m.GetOnlineCpus(),
	}
}

func copyFloat(v *float64) *float64 {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

// flusher cuts every FlushInterval and logs the counters once a minute when they changed.
func (p *Publisher) flusher(ctx context.Context) {
	defer p.wg.Done()
	tick := time.NewTicker(p.cfg.FlushInterval)
	defer tick.Stop()
	report := time.NewTicker(countersLogInterval)
	defer report.Stop()
	var last Counters
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			now := time.Now()
			p.cut(ctx, now, false, now.Add(p.cfg.FlushInterval))
		case <-report.C:
			if c := p.Counters(); c != last {
				p.logCounters(c)
				last = c
			}
		}
	}
}

// cut is §6.3.3: close the windows that are due (every one when final), resolve the identities
// still missing within deadline, take every track's parts in id order, pack, and enqueue.
func (p *Publisher) cut(ctx context.Context, now time.Time, final bool, deadline time.Time) {
	p.mu.Lock()
	var need []string
	for id, t := range p.tracks {
		if t.open != nil && (final || !now.Before(t.open.closeAt)) {
			p.closeWindowLocked(t)
		}
		if t.removed == 0 && t.identity == nil && len(t.points) > 0 {
			need = append(need, id)
		}
	}
	p.mu.Unlock()

	slices.Sort(need)
	for _, id := range need {
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			break
		}
		p.resolve(ctx, id, deadline)
	}

	p.mu.Lock()
	ids := make([]string, 0, len(p.tracks))
	for id := range p.tracks {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var parts []*messagingv1.ContainerMetrics
	for _, id := range ids {
		t := p.tracks[id]
		if t.identity == nil && t.removed != 0 {
			t.identity = &messagingv1.ContainerMetrics_Identity{Name: t.name} // a marker never waits (D3)
		}
		if final && t.identity == nil && len(t.points) > 0 {
			p.totals.PointsDropped += uint64(len(t.points))
			t.points = nil
		}
		markerDue := t.removed != 0 && t.markerOut.IsZero()
		if t.identity != nil && (len(t.points) > 0 || markerDue) {
			part := &messagingv1.ContainerMetrics{
				ContainerId: id,
				Identity:    proto.Clone(t.identity).(*messagingv1.ContainerMetrics_Identity),
				Samples:     t.points,
			}
			if markerDue {
				part.RemovedUnixNano, t.markerOut = t.removed, now
			}
			t.points = nil
			parts = append(parts, part)
		}
		if (!t.markerOut.IsZero() && now.Sub(t.markerOut) >= trackLinger) ||
			(t.removed == 0 && !t.pending() && now.Sub(t.lastAt) >= trackLinger) {
			delete(p.tracks, id)
		}
	}
	p.mu.Unlock()
	if len(parts) == 0 {
		return
	}

	batches, lostPoints, lostMarkers := p.pack(parts)
	out := make([]queued, 0, len(batches))
	var points, markers uint64
	for _, b := range batches {
		id, n, m := p.idFor(b)
		data, err := proto.Marshal(b)
		if err != nil { // not reachable for these messages; counted rather than lost silently
			lostPoints, lostMarkers = lostPoints+n, lostMarkers+m
			p.log.Error("metrics batch marshal failed", slog.String("msg_id", id), slog.Any("error", err))
			continue
		}
		out = append(out, queued{id: id, data: data})
		points, markers = points+n, markers+m
	}

	p.mu.Lock()
	p.totals.PointsDropped += lostPoints
	p.totals.MarkersDropped += lostMarkers
	p.totals.PointsCut += points
	p.totals.MarkersCut += markers
	for _, q := range out {
		p.enqueueLocked(q)
	}
	p.mu.Unlock()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// resolve inspects one container's identity and caches it (D3). A failure is counted; its points
// stay withheld for the next cut.
func (p *Publisher) resolve(ctx context.Context, id string, deadline time.Time) {
	ictx, cancel := context.WithDeadline(ctx, minTime(deadline, time.Now().Add(identityTimeout)))
	ident, err := p.cfg.Engine.ContainerIdentity(ictx, id)
	cancel()
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		if ctx.Err() == nil {
			p.totals.IdentityFailures++
			p.log.Debug("metrics identity failed", logging.ContainerID(id), slog.Any("error", err))
		}
		return
	}
	if t := p.tracks[id]; t != nil && t.identity == nil && ident != nil {
		t.identity = proto.Clone(ident).(*messagingv1.ContainerMetrics_Identity)
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// pack is §6.3.4: parts, already in id order, go greedily into batches of at most MaxBatchBytes
// encoded. A part too large for a batch of its own is split by samples, the marker on its last
// chunk only; a part that cannot fit one sample with its identity is dropped and counted.
func (p *Publisher) pack(parts []*messagingv1.ContainerMetrics) (batches []*messagingv1.ContainerMetricsBatch, lostPoints, lostMarkers uint64) {
	limit := p.cfg.MaxBatchBytes
	baseSize := proto.Size(p.newBatch())
	cur, size := p.newBatch(), baseSize
	closeCur := func() {
		if len(cur.Containers) > 0 {
			batches = append(batches, cur)
			cur, size = p.newBatch(), baseSize
		}
	}
	for _, part := range parts {
		fs := fieldSize(proto.Size(part))
		if size+fs <= limit {
			cur.Containers = append(cur.Containers, part)
			size += fs
			continue
		}
		closeCur()
		if baseSize+fs <= limit {
			cur.Containers = append(cur.Containers, part)
			size += fs
			continue
		}
		chunks, ok := split(part, limit-baseSize)
		if !ok {
			lostPoints += uint64(len(part.Samples))
			if part.RemovedUnixNano != 0 {
				lostMarkers++
			}
			continue
		}
		for _, c := range chunks {
			b := p.newBatch()
			b.Containers = []*messagingv1.ContainerMetrics{c}
			batches = append(batches, b)
		}
	}
	closeCur()
	return batches, lostPoints, lostMarkers
}

func (p *Publisher) newBatch() *messagingv1.ContainerMetricsBatch {
	return &messagingv1.ContainerMetricsBatch{
		SchemaVersion: schemaVersion, HostId: p.cfg.HostID, ResolutionMs: uint32(p.cfg.Resolution.Milliseconds()), //nolint:gosec // G115: New bounds the resolution to 60000 ms
	}
}

// fieldSize is a length-delimited element's cost in its parent: one tag byte (field ≤ 15), the
// length varint and the body (spec §7 F7).
func fieldSize(n int) int { return 1 + protowire.SizeVarint(uint64(n)) + n } //nolint:gosec // G115: a size is never negative

// split cuts an oversize part into chunks that each fit room as a batch's only container, oldest
// samples first; only the last chunk carries the marker. ok is false when one sample, or the
// marker, cannot fit with the identity.
func split(part *messagingv1.ContainerMetrics, room int) ([]*messagingv1.ContainerMetrics, bool) {
	head := func(s []*messagingv1.ContainerMetrics_Sample) *messagingv1.ContainerMetrics {
		return &messagingv1.ContainerMetrics{ContainerId: part.ContainerId, Identity: part.Identity, Samples: s}
	}
	overhead := proto.Size(head(nil))
	marker := 0
	if part.RemovedUnixNano != 0 {
		marker = 1 + protowire.SizeVarint(uint64(part.RemovedUnixNano)) //nolint:gosec // G115: a marker time is positive
	}
	var chunks []*messagingv1.ContainerMetrics
	var cur []*messagingv1.ContainerMetrics_Sample
	n := overhead
	for _, s := range part.Samples {
		sf := fieldSize(proto.Size(s))
		if fieldSize(overhead+sf) > room {
			return nil, false
		}
		if fieldSize(n+sf) > room {
			chunks = append(chunks, head(cur))
			cur, n = nil, overhead
		}
		cur = append(cur, s)
		n += sf
	}
	if marker > 0 && len(cur) > 0 && fieldSize(n+marker) > room {
		chunks = append(chunks, head(cur))
		cur, n = nil, overhead
	}
	if fieldSize(n+marker) > room {
		return nil, false
	}
	if len(cur) > 0 || marker > 0 {
		last := head(cur)
		last.RemovedUnixNano = part.RemovedUnixNano
		chunks = append(chunks, last)
	}
	return chunks, true
}

// idFor is D11: <host>.<T>, T the batch's oldest sample time (or oldest marker time for a batch
// with no sample), raised past the previous batch's so ids in a session strictly increase. It
// also returns the batch's point and marker counts.
func (p *Publisher) idFor(b *messagingv1.ContainerMetricsBatch) (id string, points, markers uint64) {
	var minSample, minMarker int64
	for _, c := range b.Containers {
		if s := c.GetSamples(); len(s) > 0 {
			if ts := s[0].GetTimestampUnixNano(); minSample == 0 || ts < minSample {
				minSample = ts
			}
			points += uint64(len(s))
		}
		if r := c.GetRemovedUnixNano(); r != 0 {
			if minMarker == 0 || r < minMarker {
				minMarker = r
			}
			markers++
		}
	}
	t := minSample
	if t == 0 {
		t = minMarker
	}
	if t <= p.lastT {
		t = p.lastT + 1
	}
	p.lastT = t
	return p.cfg.HostID + "." + strconv.FormatInt(t, 10), points, markers
}

// enqueueLocked appends one batch, first evicting the oldest batches not in flight until it fits,
// each counted (D13). The 2 × MaxBatchBytes floor guarantees it then fits.
func (p *Publisher) enqueueLocked(q queued) {
	for p.bufBytes+len(q.data) > p.cfg.BufferBytes {
		i := 0
		if p.inflight {
			i = 1
		}
		if i >= len(p.buf) {
			break
		}
		p.bufBytes -= len(p.buf[i].data)
		p.buf = slices.Delete(p.buf, i, i+1)
		p.totals.BatchesDropped++
	}
	p.buf = append(p.buf, q)
	p.bufBytes += len(q.data)
	p.totals.BatchesCut++
}

// deliver publishes the buffer's head, one awaited PubAck at a time, and retries a failure with
// the same bytes and id after retryMin, doubling to retryMax and resetting on success (D15). It
// returns when ctx ends or, with drain, once the buffer is empty.
func (p *Publisher) deliver(ctx context.Context, drain bool) {
	delay := retryMin
	for {
		p.mu.Lock()
		if len(p.buf) == 0 {
			p.mu.Unlock()
			if drain {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-p.wake:
			}
			continue
		}
		head := p.buf[0]
		p.inflight = true
		p.mu.Unlock()

		err := p.cfg.Transport.Publish(ctx, head.data, head.id)

		p.mu.Lock()
		p.inflight = false
		switch {
		case err == nil: // buf[0] is still head: a batch in flight is never evicted
			p.buf[0] = queued{}
			p.buf = p.buf[1:]
			p.bufBytes -= len(head.data)
			p.totals.BatchesPublished++
		case ctx.Err() == nil:
			p.totals.PublishFailures++
		}
		p.mu.Unlock()
		if err == nil {
			delay = retryMin
			continue
		}
		if ctx.Err() != nil {
			return
		}
		p.log.Debug("metrics publish failed", slog.String("msg_id", head.id), slog.Any("error", err))
		if !sleep(ctx, delay) {
			return
		}
		delay = min(2*delay, retryMax)
	}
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

// logCounters is §6.3.8's line: counts and sizes only, no metric name.
func (p *Publisher) logCounters(c Counters) {
	p.log.Info("metrics publisher",
		slog.Int("containers", c.Containers), slog.Int("buffered_batches", c.BufferedBatches),
		slog.Int("buffered_bytes", c.BufferedBytes),
		slog.Uint64("samples_observed_total", c.SamplesObserved), slog.Uint64("points_cut_total", c.PointsCut),
		slog.Uint64("markers_cut_total", c.MarkersCut), slog.Uint64("batches_cut_total", c.BatchesCut),
		slog.Uint64("batches_published_total", c.BatchesPublished), slog.Uint64("batches_dropped_total", c.BatchesDropped),
		slog.Uint64("batches_abandoned_total", c.BatchesAbandoned),
		slog.Uint64("publish_failures_total", c.PublishFailures), slog.Uint64("identity_failures_total", c.IdentityFailures),
		slog.Uint64("points_dropped_total", c.PointsDropped), slog.Uint64("markers_dropped_total", c.MarkersDropped))
}
