package metricstore

import (
	"fmt"
	"sync"
)

// slots is from logstore/slots.go: one tier's read pool, METRICSTORE_MAX_CONCURRENT_QUERIES in total
// and min(2, that) per caller, never waiting (D8; invariant 9). Each tier has its own, so a full raw
// pool never blocks a rollup read. Only QueryRange takes a slot. The mutex guards the counts only.
type slots struct {
	mu        sync.Mutex
	max       int
	perCaller int
	total     int
	byCaller  map[string]int // an entry is deleted at zero, so it holds at most max entries
}

func newSlots(maxTotal int) *slots {
	return &slots{max: maxTotal, perCaller: min(2, maxTotal), byCaller: map[string]int{}}
}

// acquire takes a slot at once or answers ErrBusy at once. release is idempotent.
func (s *slots) acquire(caller string) (release func(), err error) {
	if caller == "" {
		return nil, invalid("no caller")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.total >= s.max || s.byCaller[caller] >= s.perCaller {
		return nil, fmt.Errorf("%w: the read pool or the caller's share is full", ErrBusy)
	}
	s.total++
	s.byCaller[caller]++
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.total--
			if s.byCaller[caller]--; s.byCaller[caller] == 0 {
				delete(s.byCaller, caller)
			}
		})
	}, nil
}
