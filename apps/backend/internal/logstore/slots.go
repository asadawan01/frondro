package logstore

import (
	"fmt"
	"sync"
)

// slots is scope's read pool: LOGSTORE_MAX_CONCURRENT_QUERIES in total and min(2, that) per
// caller, never waiting (D8). There is no per-host split: a read touches no host, and a slot is
// held at most one request timeout. The mutex guards the counts only.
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
		return nil, fmt.Errorf("%w: no caller", ErrInvalidRequest)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.total >= s.max || s.byCaller[caller] >= s.perCaller {
		return nil, ErrBusy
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
