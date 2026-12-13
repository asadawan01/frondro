// Package lanes is the backend's per-host lane primitive (L1_DESIGN.md §2 invariant 9; spec
// L1-M2-B09 D1). It imports no internal package, so every telemetry path — the two JetStream
// durables and the Core NATS stats subscription (L1-M2-B10) — can own a Set and map a host to the
// same lane index through the same Index. "The same host lanes" means the same function and type,
// never shared goroutines: each path owns its own Set, so one path's backlog never occupies
// another path's lane.
//
// A lane is a bounded FIFO drained by one goroutine, so one host's work runs one job at a time, in
// submit order, while different lanes run in parallel. Submit never blocks: a full lane is the
// caller's to settle (invariant 5, an explicit overflow policy). The Set's one mutex covers only a
// closed check and a non-blocking channel send, never a running job (spec R9).
package lanes

import (
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
)

// ErrFull and ErrClosed are Submit's two refusals. In both cases the job will never run.
var (
	ErrFull   = errors.New("lanes: lane full")
	ErrClosed = errors.New("lanes: set closed")
)

// Index is hostID's lane among n (n ≥ 1): FNV-1a 32-bit of the id, modulo n. It is stable across
// processes and paths, so every path maps a host to the same index (D3). n < 1 is treated as 1.
func Index(hostID string, n int) int {
	if n <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(hostID)) // a hash.Hash never returns an error
	return int(h.Sum32()) % n
}

// Set is n bounded FIFO lanes, each drained in order by one goroutine the Set owns. New starts
// them; Close and Done stop and join them.
type Set struct {
	mu     sync.Mutex
	closed bool
	qs     []chan func()
	done   chan struct{}
}

// New starts n workers, each with a queue of depth jobs. n < 1 or depth < 1 is an error.
func New(n, depth int) (*Set, error) {
	if n < 1 || depth < 1 {
		return nil, fmt.Errorf("lanes: %d lanes of depth %d: both must be at least 1", n, depth)
	}
	s := &Set{qs: make([]chan func(), n), done: make(chan struct{})}
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range s.qs {
		s.qs[i] = make(chan func(), depth)
		go s.work(s.qs[i], &wg)
	}
	go s.closeWhenDone(&wg)
	return s, nil
}

// work is one lane's goroutine: every job in submit order, one at a time, until Close.
func (s *Set) work(q <-chan func(), wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range q {
		job()
	}
}

// closeWhenDone closes done once the last worker has exited.
func (s *Set) closeWhenDone(wg *sync.WaitGroup) {
	wg.Wait()
	close(s.done)
}

// Submit queues job on hostID's lane and returns that lane's index. It NEVER blocks: a full lane
// returns ErrFull and a closed Set ErrClosed, and in both cases job will not run.
func (s *Set) Submit(hostID string, job func()) (lane int, err error) {
	lane = Index(hostID, len(s.qs))
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return lane, ErrClosed
	}
	select {
	case s.qs[lane] <- job:
		return lane, nil
	default:
		return lane, ErrFull
	}
}

// Close stops accepting jobs. Every job already queued still runs, then the workers exit. It is
// idempotent and safe to call concurrently with Submit: the queues close under the same mutex
// Submit sends under, so a send after Close is impossible.
func (s *Set) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	for _, q := range s.qs {
		close(q)
	}
}

// Done is closed once every worker has exited (after Close and the last queued job).
func (s *Set) Done() <-chan struct{} { return s.done }

// Lanes is the number of lanes, n.
func (s *Set) Lanes() int { return len(s.qs) }
