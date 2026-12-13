package logstore

import (
	"errors"
	"testing"
	"time"
)

// U5 (AC6; invariant 5) — the read pool answers ErrBusy at its total or at a caller's share of
// two, at once and never by waiting; a release frees exactly one slot.
func TestReadPoolAnswersBusyWithoutBlocking(t *testing.T) {
	try := func(s *slots, caller string) (func(), error) {
		t.Helper()
		type result struct {
			release func()
			err     error
		}
		done := make(chan result, 1)
		go func() { r, err := s.acquire(caller); done <- result{r, err} }()
		select {
		case r := <-done:
			return r.release, r.err
		case <-time.After(100 * time.Millisecond):
			t.Fatalf("acquire(%q) blocked", caller)
			return nil, nil
		}
	}
	want := func(s *slots, caller string, target error) func() {
		t.Helper()
		release, err := try(s, caller)
		if !errors.Is(err, target) || (err == nil) != (release != nil) {
			t.Fatalf("acquire(%q) = %v; want %v", caller, err, target)
		}
		return release
	}

	s := newSlots(8)
	a1 := want(s, "a", nil)
	a2 := want(s, "a", nil)
	want(s, "a", ErrBusy) // the caller's share of two
	for _, c := range []string{"b", "c", "d", "e", "f", "g"} {
		want(s, c, nil)
	}
	want(s, "h", ErrBusy) // eight in total
	a1()
	a1() // idempotent: frees one slot, not two
	want(s, "h", nil)
	want(s, "i", ErrBusy)
	a2()
	want(s, "a", nil)

	one := newSlots(1)
	want(one, "x", nil)
	want(one, "x", ErrBusy) // at max 1 the per-caller cap is 1
	want(one, "y", ErrBusy)
	want(one, "", ErrInvalidRequest)
}
