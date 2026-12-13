package stream

import (
	"context"
	"fmt"
	"log/slog"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// stats.go is the stats pipeline's half of the registry: a **parallel, stats-typed seam**
// beside the log one, not a genericised version of it (spec MVP-M3-A12 D6). Start, Renew,
// Stop, Close, the record map, the gauges, the grace period and the sweeper are shared and
// unchanged — that is literally "the same lease machinery as logs" — while the source and
// sink layer is separate code.
//
// Being separate code is the point. Invariant 6 fails *silently* if a stats source ever
// reaches the log path's sink: RegistryConfig.NewSink builds a JetStream LogPublisher, so a
// single shared branch that forgot one condition would put stats on a durable stream. Here
// there is no branch to forget — openStats cannot construct a PublishQueue, a Batcher or a
// LogPublisher, because it never names one (MVP_DESIGN.md §2 invariant 6; AC3).
//
// Like registry.go, this file never names a docker or a natsclient type (D-47, spec D10):
// *docker.StatsStream satisfies StatsSource and natsclient.StatsPublisher.Publish satisfies
// StatsSinkFunc, both proven at the one binding site in cmd/agent.

// StatsSource is one open Docker stats source as the registry uses it.
type StatsSource interface {
	// Key is the host/container/generation scope of the source. It is valid immediately after
	// the open returns and never changes. The generation is the registry's bookkeeping and is
	// never serialized: an ephemeral root carries none (telemetry.proto:15-16; spec D9).
	Key() Key
	// Samples is the emit channel, bounded at **one** sample: the producer supersedes the
	// stale sample rather than blocking or queueing it, because a stats sample's only value is
	// recency (invariant 5; ARCHITECTURE.md :609, :1193; spec D3).
	Samples() <-chan *messagingv1.ContainerStats
	// Close ends the source. It is idempotent and blocks until the source's own reader has
	// returned, so the registry needs no timeout around it.
	Close() error
}

// OpenStatsFunc opens one stats source for key. The registry calls it at most once per open
// attempt and owns the result from the moment it returns. ctx is derived from the registry's
// base context, never from the Start call — a stats source outlives the RPC that asked for it
// exactly as a log source does.
//
// opts carries the registry's generation minter and nothing else that applies: TailLines,
// IncludeStdout and IncludeStderr are log-only and are ignored here (spec §6.5).
type OpenStatsFunc func(ctx context.Context, key LogicalKey, opts OpenOptions) (StatsSource, error)

// StatsSinkFunc publishes one sample, fire-and-forget. It takes no generation and no batch:
// ephemeral roots carry neither. Its error is logged, never retried, and never ends the
// stream — a transport blip must not tear down a lease-backed stream (spec D15).
type StatsSinkFunc func(ctx context.Context, s *messagingv1.ContainerStats) error

// StatsSinkFactory builds the sink for one open stats source, once per successful open. It
// takes no generation parameter, for the same reason StatsSinkFunc does not.
type StatsSinkFactory func(key LogicalKey) (StatsSinkFunc, error)

// ActiveStatsStreams is how many stats sources the registry holds open for leases right now:
// since L1-M5-A04 that is sampler taps plus on-demand Docker streams, i.e. the containers being
// live-published, and never the sampler's own Docker streams (spec L1-M5-A04 D6). It is a
// registry accessor and deliberately not a metric: the L1_SCOPE.md §3.7 list is closed and
// packages/metrics/catalogue.go is the only place a name is written (spec D4). The heartbeat's
// active_stats_streams reads this through a HeartbeatConfig func seam (spec D5).
func (r *Registry) ActiveStatsStreams() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.openStatsCount
}

// openStats is open's counterpart for a stats key, and is reached only from open's one branch.
// It mirrors open minus the log machinery: no publish queue, no batcher, no warner, and one
// owned goroutine instead of two. rec.queue and rec.pumpDone stay nil throughout.
func (r *Registry) openStats(key LogicalKey, rec *source, opts OpenOptions) (string, error) {
	srcCtx, cancelSrc := context.WithCancel(r.base)
	// The minter is the registry's, never the caller's (spec MVP-M3-A08 D16).
	opts.NewGeneration = r.cfg.NewGeneration

	src, err := r.cfg.OpenStats(srcCtx, key, opts)
	if err != nil {
		cancelSrc()
		return "", r.abandon(key, rec, nil, fmt.Errorf("stream: open %s %s: %w", key.StreamType, key.ContainerID, err))
	}
	generation := src.Key().StreamGeneration
	if generation == "" {
		cancelSrc()
		return "", r.abandon(key, rec, src, fmt.Errorf("%w: the opened source carries no stream_generation", ErrInvalidKey))
	}
	sink, err := r.cfg.NewStatsSink(key)
	if err != nil {
		cancelSrc()
		return "", r.abandon(key, rec, src, fmt.Errorf("stream: stats sink for %s: %w", key.ContainerID, err))
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		cancelSrc()
		return "", r.abandon(key, rec, src, ErrRegistryClosed)
	}
	rec.generation, rec.stats, rec.cancel = generation, src, cancelSrc
	r.openStatsCount++
	r.leaseCount += len(rec.requesters)
	// The same third grace-arming site open has: every requester left while this open was in
	// flight, so the record is published straight into the grace period (spec MVP-M3-A09 D5).
	if len(rec.requesters) == 0 {
		r.armGraceLocked(rec, r.cfg.Now())
	}
	r.setGauges()
	r.wg.Add(1)
	go r.drainStats(key, rec, sink, srcCtx)
	r.mu.Unlock()

	close(rec.ready)
	r.log.Info("stream opened", append(key.LogAttrs(), logging.StreamGeneration(generation))...)
	return generation, nil
}

// drainStats is the single owned goroutine per open stats source: one sample in, one Core
// NATS publish out, no queue between them.
//
// A sink error is logged and the loop continues. The log is latched the way heartbeat.go
// latches its own — the first consecutive failure at Warn, the rest at Debug, reset on
// success — because a disconnected NATS would otherwise write one line per second per
// container (spec D15).
func (r *Registry) drainStats(key LogicalKey, rec *source, sink StatsSinkFunc, srcCtx context.Context) {
	defer r.wg.Done()
	defer close(rec.done)

	var cause error
	var failing bool
	samples := rec.stats.Samples()
loop:
	for {
		select {
		case <-srcCtx.Done():
			cause = srcCtx.Err()
			break loop
		case s, ok := <-samples:
			if !ok {
				break loop // the source ended on its own; Samples() is closed exactly once
			}
			if err := sink(srcCtx, s); err != nil {
				attrs := append(key.LogAttrs(), slog.Any("error", err))
				if failing {
					r.log.Debug("stats publish failed", attrs...)
				} else {
					failing = true
					r.log.Warn("stats publish failed", attrs...)
				}
				continue
			}
			failing = false
		}
	}
	rec.cancel()
	_ = rec.stats.Close()
	r.reap(key, rec, cause)
}
