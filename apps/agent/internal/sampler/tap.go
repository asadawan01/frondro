package sampler

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// tap.go is the registry's side: OpenStats, which is the registry's cfg.OpenStats seam when the
// sampler is on, and the two sources it returns.

// OpenStats is a stream.OpenStatsFunc. For a container the sampler holds (running or stopped,
// never destroyed) it returns a tap at once, with no I/O and no Docker stream. For any other it
// calls Config.Fallback — today's opener — and tracks the result, so the container is not
// sampled while that stream is open (D7, D18). After Close, and for a key naming another host
// (whose container is not this host's to sample), it is a plain, untracked Fallback.
func (s *Sampler) OpenStats(ctx context.Context, key stream.LogicalKey, opts stream.OpenOptions) (stream.StatsSource, error) {
	id := key.ContainerID
	s.mu.Lock()
	if s.closed || key.HostID != s.cfg.HostID {
		s.mu.Unlock()
		return s.cfg.Fallback(ctx, key, opts)
	}
	if e := s.entries[id]; e != nil && e.state != stateDestroyed {
		t := s.newTapLocked(ctx, key, opts, e)
		s.mu.Unlock()
		return t, nil
	}
	s.fallbacks[id]++
	prev := s.inflight[id]
	s.mu.Unlock()

	// A sampler goroutine still closing its stream (an evicted or aged-out entry) finishes
	// first, so the fallback is never this container's second Docker stream (D7).
	if prev != nil {
		select {
		case <-prev:
		case <-ctx.Done():
			s.releaseFallback(id)
			return nil, fmt.Errorf("sampler: open stats %s: %w", id, ctx.Err())
		}
	}
	src, err := s.cfg.Fallback(ctx, key, opts)
	if err != nil {
		s.releaseFallback(id)
		return nil, err // a literal nil, never a typed nil in the interface (G8)
	}
	return &fallbackSource{StatsSource: src, release: func() { s.releaseFallback(id) }}, nil
}

func (s *Sampler) releaseFallback(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fallbacks[id]--; s.fallbacks[id] <= 0 {
		delete(s.fallbacks, id)
	}
	s.backfillLocked()
}

// fallbackSource is today's stream, wrapped only so its Close tells the sampler when the
// container's Docker stream is gone.
type fallbackSource struct {
	stream.StatsSource
	once    sync.Once
	release func()
}

// Close closes today's stream first — its reader has returned when that does — and only then
// lets the container be sampled.
func (f *fallbackSource) Close() error {
	err := f.StatsSource.Close()
	f.once.Do(f.release)
	return err
}

// tap satisfies stream.StatsSource over a sampled container. Its lifetime equals today's
// stream's: open across die, silent while stopped, resumed by start, ended by destroy, by its own
// Close or by its ctx (D8). The sampler is its only sender, under s.mu.
type tap struct {
	s       *Sampler
	id      string
	e       *entry
	key     stream.Key
	samples chan *messagingv1.ContainerStats
	ended   bool        // samples closed; guarded by s.mu
	stop    func() bool // deregisters the ctx closer; guarded by s.mu
}

func (s *Sampler) newTapLocked(ctx context.Context, key stream.LogicalKey, opts stream.OpenOptions, e *entry) *tap {
	gen := opts.NewGeneration
	if gen == nil {
		gen = stream.NewGeneration
	}
	t := &tap{
		s: s, id: key.ContainerID, e: e,
		key:     stream.Key{HostID: key.HostID, ContainerID: key.ContainerID, StreamGeneration: gen()},
		samples: make(chan *messagingv1.ContainerStats, 1), // cap 1, supersede, as today's stream
	}
	e.taps[t] = struct{}{}
	t.stop = context.AfterFunc(ctx, func() { _ = t.Close() })
	return t
}

// Key is the (host, container, generation) scope of this tap; the generation is never empty.
func (t *tap) Key() stream.Key { return t.key }

// Samples is one sample deep and closed exactly once.
func (t *tap) Samples() <-chan *messagingv1.ContainerStats { return t.samples }

// Close detaches the tap, which unpins its entry, and ends Samples(). It is idempotent and does
// no I/O.
func (t *tap) Close() error {
	s := t.s
	s.mu.Lock()
	stop := t.stop
	t.stop = nil
	if _, attached := t.e.taps[t]; attached {
		delete(t.e.taps, t)
		if s.entries[t.id] == t.e {
			s.reapLocked(t.id, t.e, time.Now())
		}
	}
	t.endLocked()
	s.backfillLocked()
	s.mu.Unlock()
	if stop != nil {
		stop()
	}
	return nil
}

func (t *tap) endLocked() {
	if !t.ended {
		t.ended = true
		close(t.samples)
	}
}

// offerLocked is docker/stats.go's supersede in three steps: send; on full discard the stale
// sample and count it; send again. The sampler is the single sender, so the last send lands.
func (s *Sampler) offerLocked(t *tap, m *messagingv1.ContainerStats) {
	if t.ended {
		return
	}
	select {
	case t.samples <- m:
		return
	default:
	}
	select {
	case <-t.samples:
		s.totals.TapSupersedes++
	default:
	}
	select {
	case t.samples <- m:
	default:
	}
}
