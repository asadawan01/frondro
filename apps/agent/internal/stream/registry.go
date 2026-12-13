// Package stream carries the agent's log-stream correctness core: stream_generation
// assignment, the monotonic application sequence, log batching, and the registry that keeps
// exactly one Docker source per logical stream key (ARCHITECTURE.md §8, §10, §28, §54 #19;
// MVP_DESIGN.md §6.4).
//
// Since MVP-M3-A08 the package does hold a shared map — one Registry's sources, guarded by
// that Registry's mutex — and it owns one goroutine per open source, each with a named owner
// and a join (MVP_DESIGN.md §2 invariant 5, §6.1). Since MVP-M3-A09 it also owns exactly one
// periodic goroutine per Registry, the lease sweeper (leases.go), on the same waitgroup and
// the same base context. What it still has none of is package-level mutable state: a
// generation is a value its caller keeps, a Sequencer belongs to the source that opened it,
// and every map, goroutine and timer here belongs to a Registry or a Batcher its caller
// constructed and shuts down. The only per-item timer is the batcher's, one per open batch
// and none while the batch is empty (batching.go); lease expiry and idle grace are
// timestamps read by the one sweeper, never a timer each (spec MVP-M3-A09 D5, D6). Since
// MVP-M6-A15 a Registry also remembers, per key and briefly, the generation of a log source
// that ended on its own: a bounded map under the same mutex, pruned by the same sweeper, with
// no timer of its own (spec MVP-M6-A15 D1, D4).
package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// This file never names a docker or a natsclient type, and it never may: internal/docker
// already imports this package (logs.go), so the edge cannot run both ways (spec D10). The
// Source, OpenFunc and SinkFactory seams below are what *docker.LogStream and
// LogPublisher.Publish bind to, at exactly one site — the adapter closures in cmd/agent.

// Sentinel errors this file adds. They are chosen so MVP-M3-A10 can branch to an ErrorCode
// without matching on strings; an open failure is wrapped with %w, so errors.Is still finds
// the docker sentinel underneath it.
var (
	// ErrInvalidLogicalKey is wrapped by every LogicalKey validation failure.
	ErrInvalidLogicalKey = errors.New("stream: invalid logical stream key")
	// ErrStreamTypeUnsupported is returned by Start for a stream type this registry was not
	// built to open: since MVP-M3-A12 that is StreamTypeStats on a registry configured with
	// neither OpenStats nor NewStatsSink (spec MVP-M3-A12 D11).
	ErrStreamTypeUnsupported = errors.New("stream: stream type not supported")
	// ErrRegistryClosed is returned by Start after Close.
	ErrRegistryClosed = errors.New("stream: registry is closed")
	// ErrStreamLimitExceeded is returned by Start when opening a new source would take the
	// registry past MaxSources. A join of a key already in the map is never capped — the cap
	// bounds Docker sources, not requesters (spec MVP-M3-A10 D16).
	ErrStreamLimitExceeded = errors.New("stream: active stream limit reached")
)

// DefaultMaxSources is the per-registry cap when RegistryConfig leaves MaxSources zero. It is
// byte-identical to config.DefaultStreamMaxActive and to .env.example's STREAM_MAX_ACTIVE, so
// a stack that sets neither behaves exactly as documented (spec MVP-M3-A10 D5, D16).
const DefaultMaxSources = 32

const (
	// endedGenerationTTL bounds how long reap remembers a log key's last generation for a
	// container-stopped lookup. A die normally follows its source's EOF by ~150 ms (MVP-M6-A15 D4).
	endedGenerationTTL = 10 * time.Second
	// maxEndedGenerations bounds how many keys are remembered at once. It equals config's
	// maxStreamMaxActive, the most log sources one agent can hold (D4).
	maxEndedGenerations = 512
)

// endedGeneration is what reap leaves behind for a log key whose source ended on its own.
type endedGeneration struct {
	generation string
	endedAt    time.Time // r.cfg.Now() when reap removed the record
}

// StreamType is the stream_type half of a logical stream key. The values are byte-identical
// to the wire strings (control.proto StartStreamRequest.stream_type, telemetry.proto
// StreamStatus.stream_type) so MVP-M3-A10 converts rather than maps.
type StreamType string

// The two stream types the wire contract defines.
const (
	StreamTypeLogs  StreamType = "logs"
	StreamTypeStats StreamType = "stats"
)

// LogicalKey is the registry's key: the stream that exists, independent of how many times it
// has been reopened and of how many requesters want it. It deliberately has no generation
// field — that belongs to Key (sequencing.go), which scopes one sequence space and changes on
// every reopen. Conflating the two degenerates the one-source-per-key property.
type LogicalKey struct {
	HostID      string
	ContainerID string
	StreamType  StreamType
}

// Validate reports the first empty or unrecognised field, wrapping ErrInvalidLogicalKey.
func (k LogicalKey) Validate() error {
	for _, f := range []struct {
		name, value string
	}{
		{"HostID", k.HostID},
		{"ContainerID", k.ContainerID},
		{"StreamType", string(k.StreamType)},
	} {
		if strings.TrimSpace(f.value) == "" {
			return fmt.Errorf("%w: %s is empty", ErrInvalidLogicalKey, f.name)
		}
	}
	switch k.StreamType {
	case StreamTypeLogs, StreamTypeStats:
		return nil
	default:
		return fmt.Errorf("%w: unknown stream type %q", ErrInvalidLogicalKey, k.StreamType)
	}
}

// LogAttrs is the key as log fields: container_id and stream_type, identity only, never
// content (MVP_DESIGN.md §6.6). host_id is not among them: the agent's root logger binds it
// once (cmd/agent/main.go:79), and slog does not dedupe (spec MVP-M6-A16 D2).
func (k LogicalKey) LogAttrs() []any {
	return []any{
		logging.ContainerID(k.ContainerID),
		slog.String("stream_type", string(k.StreamType)),
	}
}

// Source is one open Docker log source as the registry uses it. *docker.LogStream satisfies
// it; this package never names a docker type (spec D10).
type Source interface {
	// Key is the host/container/generation scope the source issues sequences in. It is valid
	// immediately after the open returns and never changes.
	Key() Key
	// Entries is the bounded emit channel, closed exactly once when the source ends.
	Entries() <-chan *messagingv1.LogEntry
	// Close ends the source. It is idempotent and blocks until the source's own reader has
	// returned, so the registry needs no timeout around it.
	Close() error
}

// OpenOptions is the per-request open configuration the requester that actually opens a key
// supplies. It reaches OpenFunc on the opening branch and on no other: a later requester joins
// the source that exists and its options are dropped, which is what makes "joins what exists,
// never reopens" mechanical rather than a promise — there is no second OpenFunc call for a
// second option set to reach (spec MVP-M3-A10 D14).
type OpenOptions struct {
	// NewGeneration is set by the registry, never by the caller: the opener must pass it
	// through (docker.LogOptions.NewGeneration) rather than mint its own, so the registry
	// controls generation assignment. Any value a caller puts here is overwritten.
	NewGeneration GenerationFunc
	TailLines     int  // already normalised by the caller; 1..docker.MaxTailLines
	IncludeStdout bool // both false means both streams, normalised in docker (MVP-M3-A10 D9)
	IncludeStderr bool
}

// OpenFunc opens one source for key. The registry calls it at most once per open attempt and
// owns the result from the moment it returns.
//
// ctx is derived from the *registry's* base context and never from the Start call that asked
// for the open (spec MVP-M3-A10 D11). It bounds the open call and, for a docker.LogStream, the
// whole source: an RPC handler's per-request context would end the follow stream the instant
// its reply went out. The source's lifetime is the registry's to end (spec MVP-M3-A08 D15).
type OpenFunc func(ctx context.Context, key LogicalKey, opts OpenOptions) (Source, error)

// SinkFactory builds the log sink for one open source, once per successful open, with the
// generation already assigned. natsclient.NewLogPublisher + Publish satisfies it at the one
// binding site in cmd/agent. Since MVP-M3-A11 the registry does not hand the sink straight to
// the batcher: it wraps it in a PublishQueue (queue.go) whose pump this file owns.
type SinkFactory func(key LogicalKey, generation string) (SinkFunc, error)

// RegistryConfig configures NewRegistry. The first five fields are required; the rest have
// documented defaults.
type RegistryConfig struct {
	HostID  string         // required; LogBatch.host_id, passed to each Batcher
	Open    OpenFunc       // required
	NewSink SinkFactory    // required
	Limits  BatchLimits    // required; the per-source flush policy
	Metrics *metrics.Agent // required; both gauges are Set from registry state

	// The stats pipeline (spec MVP-M3-A12 D6). Both are optional and both must be set
	// together: with either nil, Start returns ErrStreamTypeUnsupported for StreamTypeStats
	// exactly as it did before A12, and the registry stays structurally unable to open one
	// (D11). They are separate fields rather than a widened Open/NewSink because a stats
	// source reaching the JetStream log sink is invariant 6's silent failure (stats.go).
	OpenStats    OpenStatsFunc
	NewStatsSink StatsSinkFactory

	NewGeneration GenerationFunc // nil → NewGeneration; the deterministic-test seam
	Logger        *slog.Logger   // nil → discard

	// The bounded publish queue the registry puts between each batcher and its sink
	// (MVP_SCOPE.md §5 Q16; spec MVP-M3-A11 D2). PublishQueueMaxBytes 0 takes
	// DefaultPublishQueueMaxBytes and a negative value is rejected by NewRegistry.
	//
	// NewWarner is optional: nil leaves every queue bounded, evicting and counting, publishing
	// no stream_warning. That is deliberate — a warning path that cannot be built must never
	// leave the queue unbounded, and the 19 registry cases that predate it still compile (D9).
	PublishQueueMaxBytes int
	NewWarner            WarnFactory

	// MaxSources caps how many Docker sources this agent will hold open at once, counting
	// records whose open is still in flight. 0 takes DefaultMaxSources; a negative value is
	// rejected by NewRegistry (spec MVP-M3-A10 D16).
	MaxSources int

	// The lease policy (spec MVP-M3-A09 D3). A zero duration takes the package default and a
	// negative one is rejected; any positive value is accepted, so a test can run a 10 ms
	// lease through this seam without loosening the operator bounds config.go enforces.
	LeaseDefault  time.Duration    // 0 → DefaultLeaseDuration
	IdleGrace     time.Duration    // 0 → DefaultIdleGrace
	Now           func() time.Time // nil → time.Now; the one clock every lease decision reads
	SweepInterval time.Duration    // 0 → derived (leases.go); the deterministic-test seam
}

// source is one entry in the registry's map: a record of the stream that exists for a
// LogicalKey, whether or not its open has finished yet.
type source struct {
	key        LogicalKey
	generation string           // "" while the open is still pending
	requesters map[string]lease // one lease per requester (leases.go)
	graceUntil time.Time        // zero = not in grace; read and written only with r.mu held
	// Exactly one of src and stats is set, chosen by key.StreamType. A stats record's queue
	// and pumpDone stay nil: the stats path has neither (spec MVP-M3-A12 D3, D6).
	src      Source
	stats    StatsSource
	cancel   context.CancelFunc
	queue    *PublishQueue // the bounded publish queue fronting this source's sink
	done     chan struct{} // closed by the owned goroutine as its last action
	pumpDone chan struct{} // closed by the queue's pump goroutine as its last action
	ready    chan struct{} // closed when the open resolved, published or failed
	err      error         // the open error, for the waiters; written before ready closes
}

// Registry maps each logical stream key to exactly one open Docker source and owns
// everything that source needs: its generation, its batcher, its sink, the one goroutine
// draining it, and its shutdown.
//
// Two rules in here are load-bearing and neither is visible from the outside. The mutex is
// never held across an OpenFunc call — a pending placeholder, not the lock, is what makes
// three concurrent starts open one stream (spec D11). And no goroutine is ever joined with
// the mutex held: a record leaves the map under the lock, and only then is it cancelled,
// closed and joined (spec D13).
type Registry struct {
	cfg RegistryConfig
	log *slog.Logger
	// base is the lifetime every source hangs off. It is held rather than passed because a
	// source outlives the Start call that asked for it (spec D15).
	base      context.Context
	cancelAll context.CancelFunc

	mu      sync.Mutex
	sources map[LogicalKey]*source
	// ended holds, per log key, the generation of a source that ended on its own and has not
	// been reopened since. Written only by reap, in the critical section that removes the
	// record, so a key is never in neither map (spec MVP-M6-A15 D1, D3).
	ended map[LogicalKey]endedGeneration
	// The published-record count, split by stream type. active_docker_log_streams is a
	// log-named gauge, so it reads openLogs alone: one shared counter would make admitting a
	// stats source silently inflate it (spec MVP-M3-A12 D5). active_stream_leases stays the
	// total across both types, and MaxSources still caps len(r.sources).
	openLogs       int
	openStatsCount int
	leaseCount     int // Σ len(requesters) over every published record, either type
	closed         bool

	wg sync.WaitGroup // every drain goroutine and the sweeper, so Close returns after the last
}

// NewRegistry validates cfg and derives the registry's base context from ctx. ctx bounds
// every source the registry will ever open; Close is the explicit shutdown path (spec D15).
func NewRegistry(ctx context.Context, cfg RegistryConfig) (*Registry, error) {
	if ctx == nil {
		return nil, errors.New("stream: registry needs a context")
	}
	if strings.TrimSpace(cfg.HostID) == "" {
		return nil, errors.New("stream: registry needs a host id")
	}
	if cfg.Open == nil {
		return nil, errors.New("stream: registry needs an opener")
	}
	if cfg.NewSink == nil {
		return nil, errors.New("stream: registry needs a sink factory")
	}
	if cfg.Metrics == nil {
		return nil, errors.New("stream: registry needs metrics")
	}
	if err := cfg.Limits.Validate(); err != nil {
		return nil, err
	}
	if cfg.LeaseDefault < 0 || cfg.IdleGrace < 0 {
		return nil, errors.New("stream: registry lease default and idle grace must not be negative")
	}
	if cfg.MaxSources < 0 {
		return nil, errors.New("stream: registry max sources must not be negative")
	}
	if cfg.PublishQueueMaxBytes < 0 {
		return nil, errors.New("stream: registry publish queue max bytes must not be negative")
	}
	if cfg.MaxSources == 0 {
		cfg.MaxSources = DefaultMaxSources
	}
	if cfg.NewGeneration == nil {
		cfg.NewGeneration = NewGeneration
	}
	if cfg.LeaseDefault == 0 {
		cfg.LeaseDefault = DefaultLeaseDuration
	}
	if cfg.IdleGrace == 0 {
		cfg.IdleGrace = DefaultIdleGrace
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	base, cancelAll := context.WithCancel(ctx)
	r := &Registry{
		cfg:       cfg,
		log:       log,
		base:      base,
		cancelAll: cancelAll,
		sources:   make(map[LogicalKey]*source),
		ended:     make(map[LogicalKey]endedGeneration),
	}
	// The one always-on goroutine in this package, with the registry as its owner, r.base as
	// its lifetime and r.wg as its join — so Close needs no new shutdown code (spec D6).
	r.wg.Add(1)
	go r.runSweeper(base, sweepInterval(cfg))
	return r, nil
}

// Start records requesterID's interest in key for lease and returns the stream_generation in
// force — the value MVP-M3-A10 puts in StreamControlResponse.stream_generation. If no source
// is open it opens exactly one, with opts; otherwise the requester joins the source that
// already exists, whatever options it was opened with, and opts is dropped (spec MVP-M3-A10
// D14).
//
// lease <= 0 takes the configured default; LeaseNoExpiry never lapses (spec MVP-M3-A09 D1,
// D11). Repeating Start for the same (key, requesterID) opens nothing and returns the same
// generation, but it is not inert: it refreshes that requester's expiry and cancels any idle
// grace in progress, which is what makes a Start the reviver of a stream mid-grace (D9).
//
// Opening a key the registry does not already hold is refused with ErrStreamLimitExceeded once
// MaxSources records exist, open or pending. The check is here, under the same lock that
// publishes the record, because a caller that counted first and started second would let N
// concurrent starts all pass the check and all open (spec MVP-M3-A10 D16).
//
// ctx is read for its Err() and never forwarded: the open call and the source it produces both
// hang off the registry's base context, so a caller's deferred cancel cannot end a stream that
// outlives its request (spec MVP-M3-A10 D11; MVP-M3-A08 D15).
func (r *Registry) Start(ctx context.Context, key LogicalKey, requesterID string,
	lease time.Duration, opts OpenOptions) (string, error) {
	if err := key.Validate(); err != nil {
		return "", err
	}
	// Rejected before any open and before any sink is built. A registry built without a stats
	// pipeline stays structurally unable to open one, which is what keeps a stats source off
	// the JetStream log path (MVP_DESIGN.md §2 invariant 6; spec MVP-M3-A12 D11).
	if key.StreamType == StreamTypeStats && (r.cfg.OpenStats == nil || r.cfg.NewStatsSink == nil) {
		return "", fmt.Errorf("%w: %s", ErrStreamTypeUnsupported, key.StreamType)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return "", ErrRegistryClosed
	}
	rec, found := r.sources[key]
	switch {
	case !found:
		if len(r.sources) >= r.cfg.MaxSources {
			r.mu.Unlock()
			return "", fmt.Errorf("%w: %d sources open or opening, limit %d",
				ErrStreamLimitExceeded, len(r.sources), r.cfg.MaxSources)
		}
		// (c) Become the opener: publish a pending placeholder, then open with the lock
		// released. Every later arrival for this key waits on ready instead of opening.
		rec = &source{key: key, done: make(chan struct{}), ready: make(chan struct{})}
		r.grantLocked(rec, requesterID, lease)
		r.sources[key] = rec
		r.mu.Unlock()
		return r.open(key, rec, opts)

	case rec.generation != "":
		// (a) Join the source that exists, or refresh the lease already held. A repeat
		// requester moves no gauge, but its expiry moves forward and any grace is cancelled.
		if fresh := r.grantLocked(rec, requesterID, lease); fresh {
			r.leaseCount++
		}
		r.setGauges()
		generation := rec.generation
		r.mu.Unlock()
		return generation, nil

	default:
		// (b) Someone else is opening this key. Join the record and wait for their result;
		// a pending record counts toward neither gauge until its open is published (D12).
		r.grantLocked(rec, requesterID, lease)
		r.mu.Unlock()
		<-rec.ready
		// generation and err are written before ready closes and never written again, so
		// the receive above is the only synchronisation these two reads need.
		if rec.err != nil {
			return "", rec.err
		}
		return rec.generation, nil
	}
}

// open performs the OpenFunc call with r.mu released (spec D11) and then either publishes the
// record or takes it back out of the map. Either way it closes ready exactly once, so every
// waiter gets the same generation or the same error.
//
// The source context is created here, above the open, and cancelled on every path that
// abandons the record: OpenFunc's ctx bounds the whole source, so it must be the registry's
// and not the caller's (spec MVP-M3-A10 D11). An abandoned open leaves no live context behind.
func (r *Registry) open(key LogicalKey, rec *source, opts OpenOptions) (string, error) {
	// The one branch on stream type. Everything past it is the log pipeline by construction,
	// not by a condition somewhere inside it (spec MVP-M3-A12 D6).
	if key.StreamType == StreamTypeStats {
		return r.openStats(key, rec, opts)
	}
	srcCtx, cancelSrc := context.WithCancel(r.base)
	// The minter is the registry's, never the caller's: generation assignment is not a
	// per-request option (spec MVP-M3-A08 D16, MVP-M3-A10 D14).
	opts.NewGeneration = r.cfg.NewGeneration

	src, err := r.cfg.Open(srcCtx, key, opts)
	if err != nil {
		cancelSrc()
		return "", r.abandon(key, rec, nil, fmt.Errorf("stream: open %s %s: %w", key.StreamType, key.ContainerID, err))
	}
	generation := src.Key().StreamGeneration
	if generation == "" {
		cancelSrc()
		return "", r.abandon(key, rec, src, fmt.Errorf("%w: the opened source carries no stream_generation", ErrInvalidKey))
	}
	sink, err := r.cfg.NewSink(key, generation)
	if err != nil {
		cancelSrc()
		return "", r.abandon(key, rec, src, fmt.Errorf("stream: sink for %s: %w", key.ContainerID, err))
	}
	// The warner is built on the same terms as the sink and fails the open the same way: a
	// source whose drop warnings could never be published is not a source worth opening.
	var warn WarnFunc
	if r.cfg.NewWarner != nil {
		if warn, err = r.cfg.NewWarner(key, generation); err != nil {
			cancelSrc()
			return "", r.abandon(key, rec, src, fmt.Errorf("stream: warner for %s: %w", key.ContainerID, err))
		}
	}
	// The queue, not the sink, is what the batcher flushes into: this is the one async
	// boundary on the log path and the registry owns its bound, its drop accounting and its
	// pump (ARCHITECTURE.md §39 :2455-2463; spec MVP-M3-A11 D2).
	queue, err := NewPublishQueue(PublishQueueConfig{
		Key:      src.Key(),
		MaxBytes: r.cfg.PublishQueueMaxBytes,
		Sink:     sink,
		Warn:     warn,
		Metrics:  r.cfg.Metrics,
		Logger:   r.log,
	})
	if err != nil {
		cancelSrc()
		return "", r.abandon(key, rec, src, fmt.Errorf("stream: publish queue for %s: %w", key.ContainerID, err))
	}
	batcher, err := NewBatcher(BatcherConfig{
		HostID: r.cfg.HostID,
		Key:    src.Key(),
		Limits: r.cfg.Limits,
		Sink:   queue.Enqueue,
		Logger: r.log,
	})
	if err != nil {
		cancelSrc()
		return "", r.abandon(key, rec, src, fmt.Errorf("stream: batcher for %s: %w", key.ContainerID, err))
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		cancelSrc()
		return "", r.abandon(key, rec, src, ErrRegistryClosed)
	}
	rec.generation, rec.src, rec.cancel = generation, src, cancelSrc
	rec.queue, rec.pumpDone = queue, make(chan struct{})
	// A published generation supersedes whatever the key's last source left behind, so a key
	// never holds both and a lookup has one candidate (spec MVP-M6-A15 D6).
	delete(r.ended, key)
	r.openLogs++
	r.leaseCount += len(rec.requesters)
	// The third grace-arming site: every requester left while this open was in flight, so the
	// record is published straight into the grace period rather than staying open with no
	// leases and no grace, i.e. forever (spec D5).
	if len(rec.requesters) == 0 {
		r.armGraceLocked(rec, r.cfg.Now())
	}
	r.setGauges()
	// Two owned goroutines per source now, both on r.wg and both bounded by srcCtx: the drain
	// that runs the batcher, and the pump that empties the queue into the sink. Close joins
	// them through the waitgroup; drain joins the pump directly, so the queue is always the
	// first thing to stop and the last thing to finish (spec MVP-M3-A11 §6.2).
	r.wg.Add(2)
	go r.drain(key, rec, batcher, srcCtx)
	go r.pump(key, rec, srcCtx)
	r.mu.Unlock()

	close(rec.ready)
	r.log.Info("stream opened", append(key.LogAttrs(), logging.StreamGeneration(generation))...)
	return generation, nil
}

// abandon takes a record that never became an open source back out of the map, closes
// whatever the open did produce, and hands cause to every waiter. No gauge moves: a pending
// record was never counted in one.
func (r *Registry) abandon(key LogicalKey, rec *source, src io.Closer, cause error) error {
	r.mu.Lock()
	if current, ok := r.sources[key]; ok && current == rec {
		delete(r.sources, key)
	}
	rec.err = cause
	r.mu.Unlock()
	if src != nil {
		_ = src.Close()
	}
	close(rec.ready)
	return cause
}

// drain is the batcher goroutine the registry owns per open source. It runs the batcher over
// the source's entries, then closes the source — Run can also return on a sink error, and a
// source nobody closes would leave its reader blocked forever — and reaps its own record.
//
// The teardown order is the queue's: nothing more will be enqueued once the batcher has
// returned, so the queue is closed and its pump joined *before* the source context is
// cancelled. That buys a best-effort final drain on a stream that simply ended, while a
// registry Close — which cancels first — makes the pump return at once (spec MVP-M3-A11 R1).
func (r *Registry) drain(key LogicalKey, rec *source, batcher *Batcher, srcCtx context.Context) {
	defer r.wg.Done()
	defer close(rec.done)
	err := batcher.Run(srcCtx, rec.src.Entries())
	_ = rec.queue.Close()
	<-rec.pumpDone
	rec.cancel()
	_ = rec.src.Close()
	r.reap(key, rec, err)
}

// pump is the second goroutine the registry owns per open source: the publish queue's, with
// the registry as its owner, srcCtx as its lifetime and r.wg as its join. A queue that stops
// on a caller error is logged and left stopped — the batcher learns about it from the next
// Enqueue and ends the stream itself.
func (r *Registry) pump(key LogicalKey, rec *source, srcCtx context.Context) {
	defer r.wg.Done()
	defer close(rec.pumpDone)
	if err := rec.queue.Run(srcCtx); err != nil && !errors.Is(err, context.Canceled) {
		r.log.Warn("publish queue stopped", append(key.LogAttrs(), slog.Any("error", err))...)
	}
}

// reap removes a record whose source has ended, but only if it is still the same record: a
// Stop or a Close may already have taken it out and be joining this very goroutine (spec D14).
// A log record reaped here leaves its generation behind for TakeLastGeneration, written in
// the same critical section as the delete (spec MVP-M6-A15 D1, D3).
func (r *Registry) reap(key LogicalKey, rec *source, cause error) {
	r.mu.Lock()
	current, ok := r.sources[key]
	if !ok || current != rec {
		r.mu.Unlock()
		return
	}
	delete(r.sources, key)
	r.recordEndedLocked(key, rec.generation, r.cfg.Now())
	r.uncountLocked(rec)
	r.leaseCount -= len(rec.requesters)
	r.setGauges()
	r.mu.Unlock()

	attrs := append(key.LogAttrs(), logging.StreamGeneration(rec.generation))
	if cause != nil && !errors.Is(cause, context.Canceled) {
		attrs = append(attrs, slog.Any("error", cause))
	}
	r.log.Info("stream ended", attrs...)
}

// Renew extends requesterID's expiry on key by lease and cancels any idle grace in progress,
// returning the unchanged stream_generation. It never opens anything and performs no I/O,
// which is why it takes no context. lease <= 0 takes the configured default.
//
// A requester holding no lease on key — an unknown key, an unknown requester, or a record the
// source's own end already reaped — gets ErrNoActiveLease and nothing is opened on its behalf.
// Re-establishing demand is a Start (spec MVP-M3-A09 D4).
//
// A record in its idle grace period is the one exception, and it is the anti-churn case the
// task exists for: the requester set is empty by definition there, so D4's "holds no lease"
// test would refuse every renewal that arrives late — while the Docker stream it renews is
// still open. Grace therefore accepts a Renew, which cancels the close and keeps the
// generation, exactly as spec D5 and AC4 require. Nothing is opened either way.
func (r *Registry) Renew(key LogicalKey, requesterID string, lease time.Duration) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.sources[key]
	if !ok {
		return "", fmt.Errorf("%w: %s holds none on %s", ErrNoActiveLease, requesterID, key.ContainerID)
	}
	_, held := rec.requesters[requesterID]
	inGrace := !rec.graceUntil.IsZero()
	if !held && !inGrace {
		return "", fmt.Errorf("%w: %s holds none on %s", ErrNoActiveLease, requesterID, key.ContainerID)
	}
	if r.grantLocked(rec, requesterID, lease) {
		r.leaseCount++
		r.setGauges()
	}
	// A pending record has no generation to report yet; its Start has not returned either, so
	// a conforming caller cannot be here. The lease is still refreshed rather than dropped.
	return rec.generation, nil
}

// Stop drops requesterID's lease on key. When it was the last one the idle grace period is
// armed and Stop returns immediately: the source is closed by the sweeper once the grace
// elapses, and any Start or Renew arriving first cancels that close and keeps the same
// generation (spec MVP-M3-A09 D5). Close, not Stop, is the synchronous join. Stopping an
// unknown key or an unknown requester is a no-op and not an error.
func (r *Registry) Stop(key LogicalKey, requesterID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.sources[key]
	if !ok {
		return nil
	}
	if _, held := rec.requesters[requesterID]; !held {
		return nil
	}
	delete(rec.requesters, requesterID)
	if rec.generation == "" {
		// The open is still in flight and counts toward neither gauge. Its publish path takes
		// the last-requester-gone transition — one code path, not two (leases.go).
		return nil
	}
	r.leaseCount--
	if len(rec.requesters) == 0 {
		r.armGraceLocked(rec, r.cfg.Now())
	}
	r.setGauges()
	return nil
}

// Generation reports the stream_generation in force for key; ok is false when no source is
// open, including while one is still being opened. It is live only; a container-stopped
// lookup uses TakeLastGeneration (spec MVP-M6-A15 D2).
func (r *Registry) Generation(key LogicalKey) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, ok := r.sources[key]
	if !ok || rec.generation == "" {
		return "", false
	}
	return rec.generation, true
}

// TakeLastGeneration reports the stream_generation a container-stopped notice for key is
// about: the published generation if a source is open, else the generation of a source that
// ended on its own less than endedGenerationTTL ago — which this call consumes (spec
// MVP-M6-A15 D5). It never opens a source, never mints a generation and never revives a
// record; ok is false otherwise. One lock acquisition, so a publish cannot land between the
// live read and the take (D2).
func (r *Registry) TakeLastGeneration(key LogicalKey) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec, ok := r.sources[key]; ok && rec.generation != "" {
		return rec.generation, true
	}
	entry, ok := r.ended[key]
	if !ok {
		return "", false
	}
	delete(r.ended, key)
	if !entry.fresh(r.cfg.Now()) {
		return "", false
	}
	return entry.generation, true
}

// fresh reports whether the entry may still answer a lookup at now: it expires at exactly
// endedGenerationTTL, so the sweep cadence never widens the window (spec MVP-M6-A15 D4).
func (e endedGeneration) fresh(now time.Time) bool {
	return now.Before(e.endedAt.Add(endedGenerationTTL))
}

// recordEndedLocked remembers generation for key; r.mu held. A non-logs key, an empty
// generation, a closed registry or a cancelled base context records nothing (spec MVP-M6-A15
// D3). At most one entry per key, and past maxEndedGenerations the oldest endedAt is evicted
// (D4) — an O(n) scan under the lock, n ≤ maxEndedGenerations + 1.
func (r *Registry) recordEndedLocked(key LogicalKey, generation string, now time.Time) {
	if key.StreamType != StreamTypeLogs || generation == "" || r.closed || r.base.Err() != nil {
		return
	}
	r.ended[key] = endedGeneration{generation: generation, endedAt: now}
	if len(r.ended) <= maxEndedGenerations {
		return
	}
	var oldest LogicalKey
	var oldestAt time.Time
	first := true
	for k, e := range r.ended {
		if first || e.endedAt.Before(oldestAt) {
			oldest, oldestAt, first = k, e.endedAt, false
		}
	}
	delete(r.ended, oldest)
}

// pruneEndedLocked deletes every entry no longer fresh at now; r.mu held (spec MVP-M6-A15 D4).
func (r *Registry) pruneEndedLocked(now time.Time) {
	for k, e := range r.ended {
		if !e.fresh(now) {
			delete(r.ended, k)
		}
	}
}

// Close shuts every source down, joins every goroutine and zeroes both gauges. It is
// idempotent; Start after Close returns ErrRegistryClosed.
func (r *Registry) Close() error {
	r.mu.Lock()
	already := r.closed
	r.closed = true
	// Nothing is remembered past Close, and the closed guard keeps any drain still reaping
	// after cancelAll from writing a new entry (spec MVP-M6-A15 D3).
	clear(r.ended)
	r.mu.Unlock()
	if !already {
		r.cancelAll()
	}
	// One record at a time, each removed under the lock and then torn down with the lock
	// released (D13). A record whose open is still in flight is waited for rather than
	// skipped, so Close cannot return leaving a source nobody owns.
	for {
		r.mu.Lock()
		var open, pending *source
		var key LogicalKey
		for k, rec := range r.sources {
			if rec.generation == "" {
				pending = rec
				continue
			}
			open, key = rec, k
			break
		}
		if open != nil {
			delete(r.sources, key)
			r.uncountLocked(open)
			r.leaseCount -= len(open.requesters)
			r.setGauges()
		}
		r.mu.Unlock()

		switch {
		case open != nil:
			r.shutdown(open)
		case pending != nil:
			<-pending.ready
		default:
			r.wg.Wait()
			return nil
		}
	}
}

// shutdown ends one record's source and joins its goroutine. It must be called with r.mu
// released and with the record already out of the map (spec D13).
func (r *Registry) shutdown(rec *source) {
	rec.cancel()
	_ = rec.closeSource()
	<-rec.done
}

// closeSource closes whichever of the two source kinds this record holds. Exactly one is set
// on a published record, chosen by key.StreamType when it was opened.
func (rec *source) closeSource() error {
	if rec.stats != nil {
		return rec.stats.Close()
	}
	if rec.src != nil {
		return rec.src.Close()
	}
	return nil
}

// uncountLocked decrements the published-record counter matching the record's stream type.
// Called with r.mu held, from every site that takes a published record back out of the map.
func (r *Registry) uncountLocked(rec *source) {
	if rec.key.StreamType == StreamTypeStats {
		r.openStatsCount--
		return
	}
	r.openLogs--
}

// setGauges publishes the maintained counts. It is called from inside the same critical
// section as every mutation of sources, so an observer never sees a gauge that disagrees
// with the map — which is what "exactly, not an approximation" means (spec D12). Never
// Inc/Dec: an unpaired path under concurrent start/stop is the failure this prevents.
//
// active_docker_log_streams counts **log** sources only. A stats source moves
// active_stream_leases and ActiveStatsStreams and leaves the log-named gauge where it was
// (spec MVP-M3-A12 D5).
func (r *Registry) setGauges() {
	r.cfg.Metrics.ActiveDockerLogStreams.Set(int64(r.openLogs))
	r.cfg.Metrics.ActiveStreamLeases.Set(int64(r.leaseCount))
}
