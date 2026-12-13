package sampler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// window.go is the per-container half: the sampling goroutine that owns one container's Docker
// stream, and admission into that container's window.

// fate is what a check after an unexpected stream end found (D15).
type fate int

const (
	fateCancelled fate = iota
	fateRunning
	fateStopped
	fateGone
)

// spawnLocked starts the sampling goroutine for e. The goroutine first waits for its
// predecessor's reader to return, so a container never has two sampler streams (D7).
func (s *Sampler) spawnLocked(id string, e *entry) {
	if s.closed || s.base == nil {
		return
	}
	s.tokens++
	e.token = s.tokens
	ctx, cancel := context.WithCancel(s.base)
	e.cancel = cancel
	prev := s.inflight[id]
	done := make(chan struct{})
	s.inflight[id] = done
	s.wg.Add(1)
	go s.sample(ctx, id, e.token, prev, done)
}

// sample owns one running period of one container: open, drain into the window, and on an
// unexpected end check the container and reopen with backoff, or apply die or destroy (D15).
// Every predecessor was cancelled before this goroutine was spawned, so waiting on it ends.
func (s *Sampler) sample(ctx context.Context, id string, token uint64, prev <-chan struct{}, done chan struct{}) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		if s.inflight[id] == done {
			delete(s.inflight, id)
		}
		s.mu.Unlock()
		close(done)
	}()
	if prev != nil {
		<-prev
	}
	delay := restartMin
	for {
		if s.drain(ctx, id, token) {
			delay = restartMin // a stream that delivered proves the daemon healthy
		}
		if ctx.Err() != nil {
			return
		}
		switch s.check(ctx, id, &delay) {
		case fateRunning:
			if !sleep(ctx, delay) || !s.countRestart(id, token) {
				return
			}
			delay = grow(delay, restartMax)
		case fateGone:
			s.conclude(id, token, s.goneLocked)
			return
		case fateStopped:
			s.conclude(id, token, s.dieLocked)
			return
		default:
			return
		}
	}
}

// drain opens one Docker stats stream and admits its samples until it ends. It reports whether
// any sample was admitted. The stream's Close returns only once its reader has, which is what
// the successor's wait on done relies on.
func (s *Sampler) drain(ctx context.Context, id string, token uint64) bool {
	st, err := s.cfg.Engine.OpenStats(ctx, docker.StatsOptions{
		HostID: s.cfg.HostID, ContainerID: id, Interval: s.cfg.Interval,
	})
	if err != nil {
		if ctx.Err() == nil {
			s.log.Debug("stats sampler open failed", logging.ContainerID(id), slog.Any("error", err))
		}
		return false
	}
	defer func() { _ = st.Close() }()
	admitted := false
	for m := range st.Samples() {
		if s.admit(id, token, m) {
			admitted = true
		}
	}
	return admitted
}

// check asks the daemon what became of a container whose stream ended while it ran. A daemon
// that does not answer is retried on the same backoff.
func (s *Sampler) check(ctx context.Context, id string, delay *time.Duration) fate {
	for {
		cctx, cancel := context.WithTimeout(ctx, checkTimeout)
		d, err := s.cfg.Engine.GetContainer(cctx, id)
		cancel()
		switch {
		case err == nil && sampleable(d.GetContainer().GetState()):
			return fateRunning
		case err == nil:
			return fateStopped
		case errors.Is(err, docker.ErrContainerNotFound):
			return fateGone
		case ctx.Err() != nil:
			return fateCancelled
		}
		s.log.Debug("stats sampler check failed", logging.ContainerID(id), slog.Any("error", err))
		if !sleep(ctx, *delay) {
			return fateCancelled
		}
		*delay = grow(*delay, restartMax)
	}
}

// ownsLocked reports whether the sampling goroutine holding token still owns a running id.
func (s *Sampler) ownsLocked(id string, token uint64) bool {
	e := s.entries[id]
	return e != nil && e.token == token && e.state == stateRunning
}

func (s *Sampler) countRestart(id string, token uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ownsLocked(id, token) {
		return false
	}
	s.totals.StreamRestarts++
	return true
}

// conclude applies a check's die or destroy, unless an event already moved the entry on.
func (s *Sampler) conclude(id string, token uint64, apply func(string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ownsLocked(id, token) {
		return
	}
	apply(id)
	s.backfillLocked()
}

// admit is §6.4's admission: refuse a placeholder or non-advancing sample (D16), append with
// the agent's arrival stamp (D4), enforce the 600 bound, trim by age, and offer the sample to
// every tap — the same pointer the window holds (D8, D22) — and then to the Observer (spec
// L2-M1-A01 D1). A refused sample is never observed.
func (s *Sampler) admit(id string, token uint64, m *messagingv1.ContainerStats) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ownsLocked(id, token) {
		return false
	}
	e := s.entries[id]
	ts := m.GetTimestampUnixNano()
	if ts <= 0 || (len(e.window) > 0 && ts <= e.window[len(e.window)-1].s.GetTimestampUnixNano()) {
		s.totals.SampleRejects++
		return false
	}
	now := time.Now()
	e.window = append(e.window, slot{at: now, s: m})
	for len(e.window) > WindowMaxSamples {
		e.window[0] = slot{}
		e.window = e.window[1:]
		s.totals.SampleDrops++
	}
	trimLocked(e, now)
	for t := range e.taps {
		s.offerLocked(t, m)
	}
	if o := s.cfg.Observer; o != nil {
		o.Sampled(id, m)
	}
	return true
}
