package docker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// This file is the second place Docker stops existing (the first is logs.go). It opens one
// ContainerStats stream per source, derives CPU percent, memory and network rates from
// consecutive *emitted* samples, and hands internal/stream a fully normalized
// messagingv1.ContainerStats — no SDK type crosses the package boundary, in a signature or
// through an error chain (spec MVP-M3-A12 D10).
//
// Three properties are load-bearing and none is visible from a signature.
//
//   - The predecessor is this stream's own last *emitted* record, never resp.PreCPUStats:
//     the pacer discards records, so the daemon's CPU window would not match the network
//     window and one message would report two of them (spec §7 divergence 1).
//   - Elapsed time is resp.Read.Sub(prev.Read) — the daemon's read timestamps, never
//     wall-clock — which is also why nothing in the test suite sleeps (divergence 2).
//   - Samples() is bounded at one sample and the producer supersedes rather than blocks: for
//     a signal whose only value is recency, a queued stale sample is a defect, not a buffer
//     (MVP_DESIGN.md §2 invariant 5; ARCHITECTURE.md :609, :1193; spec D3).
//
// The arithmetic is docker/cli's calculateCPUPercentUnix / calculateMemUsageUnixNoCache /
// calculateMemPercentUnixNoCache / calculateNetwork, restated rather than imported: the
// docker-sdk-only gate (Rule I) forbids importing docker/cli. Spec §7 records the source and
// the four deliberate divergences; do not "fix" them back.

// statsPaceTolerance divides the interval to give the pacer's floor: a record is emitted once
// it is at least interval - interval/tolerance after the last emitted one. The daemon's ~1 s
// cadence jitters, so a strict >= at a 1 s interval skips every record landing at 999 ms and
// halves the published cadence. A tenth is well under half a daemon period across the whole
// documented 500 ms-2 s range, so it can never admit two records for one due tick (spec D7).
const statsPaceTolerance = 10

// The two cgroup keys the CLI subtracts from MemoryStats.Usage, v1 first (spec §7, D8).
const (
	cgroupV1InactiveFile = "total_inactive_file"
	cgroupV2InactiveFile = "inactive_file"
)

// StatsOptions configures one stats stream. Every field but NewGeneration is required.
type StatsOptions struct {
	HostID        string                // required; goes into the stream Key and onto every sample
	ContainerID   string                // required; full 64-hex id
	Interval      time.Duration         // required; any value > 0 (spec D13)
	NewGeneration stream.GenerationFunc // nil → stream.NewGeneration; the deterministic-test seam
}

// validate rejects the whole option set before any request reaches the daemon. It lives here,
// not at the call site, so Client and Fake cannot diverge (the logs.go:68-88 precedent).
//
// Interval takes any positive duration: config.go enforces the operator's 500 ms-2 s bound,
// and keeping this seam wide is what lets a test pace a stream in milliseconds (spec D13).
func (o *StatsOptions) validate() error {
	if strings.TrimSpace(o.HostID) == "" {
		return fmt.Errorf("%w: host id is empty", ErrInvalidStatsOptions)
	}
	if err := validateContainerID(o.ContainerID); err != nil {
		return err
	}
	if o.Interval <= 0 {
		return fmt.Errorf("%w: interval %v must be positive", ErrInvalidStatsOptions, o.Interval)
	}
	return nil
}

// StatsStream is one live Docker stats stream, normalized. Exactly one goroutine reads the
// Docker body; it is the only writer of Samples() and the only closer of Samples() and
// Done(). Not safe to copy. Close, or cancel the ctx passed to OpenStats — both are
// idempotent and either one ends the stream.
type StatsStream struct {
	key      stream.Key
	interval time.Duration
	body     io.ReadCloser

	ctx     context.Context
	cancel  context.CancelFunc
	samples chan *messagingv1.ContainerStats
	done    chan struct{}

	stopOnCancel func() bool // deregisters the ctx-cancel body closer
	closeOnce    sync.Once
	mu           sync.Mutex
	err          error
}

// statsSample is the predecessor snapshot: everything a rate needs from the record that was
// last *emitted*, and nothing else.
type statsSample struct {
	read        time.Time
	totalUsage  uint64
	systemUsage uint64
	rxBytes     uint64
	txBytes     uint64
}

// OpenStats starts one stats stream for opts.ContainerID and returns immediately. Unlike
// OpenLogs it costs one round trip: nothing about a stats stream depends on Config.Tty.
func (c *Client) OpenStats(ctx context.Context, opts StatsOptions) (*StatsStream, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	// Stream: true, never one-shot polling. It costs one connection for the source's life,
	// matches logs.go's shape, and is the only mode in which PreCPUStats is guaranteed absent
	// on the first record — the first-sample rule for free (spec D7).
	res, err := c.sdk.ContainerStats(ctx, opts.ContainerID, client.ContainerStatsOptions{Stream: true})
	if err != nil {
		if cerrdefs.IsNotFound(err) {
			return nil, fmt.Errorf("%w: open stats %s: %v", ErrContainerNotFound, opts.ContainerID, err)
		}
		return nil, fmt.Errorf("%w: open stats %s: %v", ErrUnavailable, opts.ContainerID, err)
	}
	return newStatsStream(ctx, res.Body, newStatsKey(opts), opts.Interval), nil
}

// newStatsKey mints a fresh stream_generation for this open. It is the registry's internal
// identity and is never serialized: ContainerStats has no generation field, because an
// ephemeral root carries no id, sequence or generation (telemetry.proto:15-16; spec D9).
func newStatsKey(opts StatsOptions) stream.Key {
	newGeneration := opts.NewGeneration
	if newGeneration == nil {
		newGeneration = stream.NewGeneration
	}
	return stream.Key{
		HostID:           opts.HostID,
		ContainerID:      opts.ContainerID,
		StreamGeneration: newGeneration(),
	}
}

// newStatsStream owns body from here on and starts the one reader goroutine. It takes no SDK
// type, so Fake reuses it and therefore exercises the real decoder and the real derivation.
func newStatsStream(ctx context.Context, body io.ReadCloser, key stream.Key, interval time.Duration) *StatsStream {
	streamCtx, cancel := context.WithCancel(ctx)
	s := &StatsStream{
		key:      key,
		interval: interval,
		body:     body,
		ctx:      streamCtx,
		cancel:   cancel,
		samples:  make(chan *messagingv1.ContainerStats, 1), // cap 1, supersede (spec D3)
		done:     make(chan struct{}),
	}
	// Cancelling ctx must end the stream exactly as Close does, whatever the body is: the
	// SDK's own reader closes on the caller's ctx, an injected one may not.
	s.stopOnCancel = context.AfterFunc(streamCtx, func() { _ = body.Close() })
	go s.run()
	return s
}

// Key is the (host, container, generation) scope of this stream. Safe to call at any time.
func (s *StatsStream) Key() stream.Key { return s.key }

// Samples is the emit channel: **one** sample deep. When the consumer has not taken the
// sample already there, the reader discards that stale one and stores the new one, so a slow
// consumer sees the newest sample rather than a queue of old ones and the reader never
// blocks (ARCHITECTURE.md :609; spec D3). Closed exactly once, when the stream ends.
func (s *StatsStream) Samples() <-chan *messagingv1.ContainerStats { return s.samples }

// Done is closed by the reader goroutine as its final action, after Samples() is closed.
// <-s.Done() returning is the guarantee that no goroutine of this stream is still running.
func (s *StatsStream) Done() <-chan struct{} { return s.done }

// Err reports why the stream ended, or nil for a clean EOF. Valid only after Done() is
// closed. Close or a ctx cancellation yields ErrStreamClosed; anything else ErrUnavailable.
func (s *StatsStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Close ends the stream and releases the Docker body. It blocks until the reader goroutine
// has returned, is idempotent, and is safe to call concurrently with any other method.
func (s *StatsStream) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		_ = s.body.Close()
	})
	<-s.done
	return s.Err()
}

// run is the one goroutine. Its single defer is the teardown contract: release the body, then
// publish err, then close Samples(), then close Done() last of all.
func (s *StatsStream) run() {
	var err error
	defer func() {
		s.stopOnCancel()
		s.cancel()
		_ = s.body.Close()
		s.setErr(err)
		close(s.samples)
		close(s.done)
	}()
	err = s.read()
}

func (s *StatsStream) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// read decodes one container.StatsResponse per record, paces client-side, and emits. prev
// advances only on an emitted record, so the rate window always equals the published cadence.
func (s *StatsStream) read() error {
	dec := json.NewDecoder(s.body)
	floor := s.interval - s.interval/statsPaceTolerance
	var prev *statsSample
	for {
		var resp container.StatsResponse
		if err := dec.Decode(&resp); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return s.readError(err)
		}
		cur := snapshot(&resp)
		if prev != nil && cur.read.Sub(prev.read) < floor {
			continue // not due yet; the daemon's cadence is its own, the published one is ours
		}
		s.emit(derive(s.key, &resp, prev, &cur))
		prev = &cur
	}
}

// emit stores one sample, superseding the stale one rather than blocking or dropping the new
// one. This goroutine is the channel's only sender, so after one receive the send below
// always succeeds — a concurrent consumer can only make more room, never less.
func (s *StatsStream) emit(m *messagingv1.ContainerStats) {
	select {
	case s.samples <- m:
		return
	default:
	}
	select {
	case <-s.samples: // discard the sample the consumer has not taken
	default:
	}
	select {
	case s.samples <- m:
	default:
	}
}

// readError classifies a decode failure. A cancelled ctx — Close or the caller's ctx — is a
// closed stream, not a daemon fault.
func (s *StatsStream) readError(err error) error {
	if s.ctx.Err() != nil {
		return fmt.Errorf("%w: stats stream: %v", ErrStreamClosed, s.ctx.Err())
	}
	return fmt.Errorf("%w: read stats stream: %v", ErrUnavailable, err)
}

// snapshot reduces one record to the five numbers a rate needs.
func snapshot(r *container.StatsResponse) statsSample {
	rx, tx := sumNetworks(r.Networks)
	return statsSample{
		read:        r.Read,
		totalUsage:  r.CPUStats.CPUUsage.TotalUsage,
		systemUsage: r.CPUStats.SystemUsage,
		rxBytes:     rx,
		txBytes:     tx,
	}
}

// derive builds the whole wire message (spec §6.3). Fields 5, 10 and 11 are the only ones
// that may be absent: they are the three derived from a predecessor, and "unset, never 0"
// scopes exactly them (telemetry.proto:55-56; spec D2). Fields 12 and 13 are absolute
// per-sample quantities whose documented not-derivable value is a real 0. Field 14 is the
// cumulative counter itself, set on every message (L2-M1-A01): after a reset it carries the
// new, lower value, as the network totals do.
func derive(key stream.Key, r *container.StatsResponse, prev, cur *statsSample) *messagingv1.ContainerStats {
	used := memUsedBytes(&r.MemoryStats)
	limit := r.MemoryStats.Limit
	cpus := onlineCPUs(&r.CPUStats)
	m := &messagingv1.ContainerStats{
		SchemaVersion:            1,
		HostId:                   key.HostID,
		ContainerId:              key.ContainerID,
		TimestampUnixNano:        cur.read.UnixNano(),
		MemoryUsedBytes:          used,
		MemoryLimitBytes:         limit,
		NetworkRxBytesTotal:      cur.rxBytes,
		NetworkTxBytesTotal:      cur.txBytes,
		MemoryPercent:            memPercent(limit, used),
		OnlineCpus:               cpus,
		CpuUsageNanosecondsTotal: cur.totalUsage,
	}
	// The first sample of a stream has no predecessor, so it emits totals and no rate rather
	// than a wrong one; an elapsed time that is not positive is equally underivable.
	if prev == nil {
		return m
	}
	elapsed := cur.read.Sub(prev.read).Seconds()
	if elapsed <= 0 {
		return m
	}
	m.NetworkRxBytesPerSecond = rate(prev.rxBytes, cur.rxBytes, elapsed)
	m.NetworkTxBytesPerSecond = rate(prev.txBytes, cur.txBytes, elapsed)
	m.CpuPercent = cpuPercent(prev, cur, cpus)
	return m
}

// rate is bytes per second across the window, or nil when the counter reset. The comparison
// happens *before* the uint64 subtraction, so a reset can never wrap into a vast rate. The
// cumulative total the caller already set stays at its new, lower value (telemetry.proto:62-63).
func rate(prev, cur uint64, elapsed float64) *float64 {
	if cur < prev {
		return nil
	}
	v := float64(cur-prev) / elapsed
	return &v
}

// cpuPercent is cpuDelta / systemDelta × online_cpus × 100 (spec §7). It is unset in exactly
// three cases — a counter reset, a non-positive systemDelta, or an unknown core count — and
// present otherwise, **including the value 0 for an idle container**: docker/cli conflates
// "idle" and "cannot compute" because a float64 has no presence bit, and optional double has
// one (spec D14).
func cpuPercent(prev, cur *statsSample, cpus uint32) *float64 {
	if cpus == 0 || cur.totalUsage < prev.totalUsage || cur.systemUsage < prev.systemUsage {
		return nil
	}
	systemDelta := float64(cur.systemUsage - prev.systemUsage)
	if systemDelta <= 0 {
		return nil
	}
	v := float64(cur.totalUsage-prev.totalUsage) / systemDelta * float64(cpus) * 100.0
	return &v
}

// onlineCPUs is OnlineCPUs, falling back to the per-core usage length when the daemon leaves
// it 0. It is written to field 13 as the same number the formula multiplies by, so a consumer
// can always reconstruct "percent of one CPU" from cpu_percent / online_cpus. Both fields are
// Linux-only, so a Windows container reports 0 and no cpu_percent (spec §7 gotchas).
func onlineCPUs(c *container.CPUStats) uint32 {
	if c.OnlineCPUs > 0 {
		return c.OnlineCPUs
	}
	return clampUint32(len(c.CPUUsage.PercpuUsage))
}

// memUsedBytes is Usage minus the page cache, the number `docker stats` shows: cgroup v1's
// total_inactive_file first, then cgroup v2's inactive_file, each only when it is smaller
// than Usage. Raw Usage includes the cache, so an idle container that has read a large file
// would otherwise report near-100% (spec D8).
func memUsedBytes(m *container.MemoryStats) uint64 {
	if v, isCgroup1 := m.Stats[cgroupV1InactiveFile]; isCgroup1 && v < m.Usage {
		return m.Usage - v
	}
	if v := m.Stats[cgroupV2InactiveFile]; v < m.Usage {
		return m.Usage - v
	}
	return m.Usage
}

// memPercent is derived from the same cache-subtracted number, and is 0 when there is no
// limit — the proto's documented absence value for a non-optional field (telemetry.proto:68).
func memPercent(limit, used uint64) float64 {
	if limit == 0 {
		return 0
	}
	return float64(used) / float64(limit) * 100.0
}

// sumNetworks totals every interface: there is no "primary" one. Networks is omitted entirely
// when networking is disabled, so the sum is then 0, 0. An interface disappearing between two
// samples makes the sum go *down*, which trips the reset guard — exactly right.
func sumNetworks(n map[string]container.NetworkStats) (rx, tx uint64) {
	for _, s := range n {
		rx += s.RxBytes
		tx += s.TxBytes
	}
	return rx, tx
}
