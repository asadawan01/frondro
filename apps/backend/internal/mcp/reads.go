package mcp

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
)

const (
	// mcpReadsPerHost is MCP's share of each agent pool of 4 (tailConcurrency, windowConcurrency in
	// apps/agent/internal/natsclient), so the dashboard always keeps 2 (spec L1-M6-B19 D8).
	mcpReadsPerHost       = 2
	defaultBusyRetryDelay = 500 * time.Millisecond // D10
)

type readKind uint8

const (
	kindTail readKind = iota
	kindWindow
)

// hostReads is MCP's per-host share of each agent's two pools. The mutex guards only the map and
// the reference counts; it is never held across a wait or I/O, so one host's hung reads never
// stall another host's (invariant 9). An entry lives only while a read holds or waits for one of
// its slots, so the map is bounded by the calls in progress (invariant 5).
type hostReads struct {
	mu    sync.Mutex
	hosts map[string]*hostSlots
}

type hostSlots struct {
	refs         int           // holders + waiters, under hostReads.mu
	tail, window chan struct{} // each with capacity mcpReadsPerHost
}

func newHostReads() *hostReads { return &hostReads{hosts: map[string]*hostSlots{}} }

// acquire takes one of hostID's kind slots, waiting until one is free or ctx ends. It returns the
// release func, which is safe to call more than once, or ctx.Err(). The entry is created on first
// use and deleted when refs reaches 0, on release or on a wait that gave up.
func (r *hostReads) acquire(ctx context.Context, hostID string, kind readKind) (func(), error) {
	r.mu.Lock()
	e := r.hosts[hostID]
	if e == nil {
		e = &hostSlots{tail: make(chan struct{}, mcpReadsPerHost), window: make(chan struct{}, mcpReadsPerHost)}
		r.hosts[hostID] = e
	}
	e.refs++
	r.mu.Unlock()

	slots := e.tail
	if kind == kindWindow {
		slots = e.window
	}
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		r.drop(hostID, e)
		return nil, ctx.Err()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			<-slots
			r.drop(hostID, e)
		})
	}, nil
}

func (r *hostReads) drop(hostID string, e *hostSlots) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e.refs--; e.refs == 0 {
		delete(r.hosts, hostID)
	}
}

// slotFailure maps acquire's error: a wait cut off by the call budget is busy, a cancelled one is
// canceled (D9; agentCode would make the deadline internal_error, §7 G3).
func slotFailure(err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return errBusy
	case errors.Is(err, context.Canceled):
		return errCanceled
	default:
		return errInternal
	}
}

// retryBusy runs read; on natsclient.ErrStreamLimitExceeded it waits delay and runs read once
// more. If ctx ends during the wait, it returns the first error, which is busy (D10).
func retryBusy[T any](ctx context.Context, delay time.Duration, read func() (T, error)) (T, error) {
	v, err := read()
	if !errors.Is(err, natsclient.ErrStreamLimitExceeded) {
		return v, err
	}
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return v, err
	case <-t.C:
	}
	return read()
}

// readAgent is §6.4 steps 3 and 4: one of hostID's kind slots, held across read and its one
// retry, then released before the caller renders. A failure is already a tool error.
func readAgent[T any](ctx context.Context, s *server, hostID string, kind readKind, read func() (T, error)) (T, error) {
	var zero T
	release, err := s.reads.acquire(ctx, hostID, kind)
	if err != nil {
		return zero, slotFailure(err)
	}
	defer release()
	v, err := retryBusy(ctx, s.retryDelay, read)
	if err != nil {
		return zero, s.agentFailure(hostID, err)
	}
	return v, nil
}
