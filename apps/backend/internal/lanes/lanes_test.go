package lanes

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// L1 (spec L1-M2-B09 §10) — the lane primitive in synctest bubbles: one host's jobs run in submit
// order, one at a time, while a blocked host on another lane stops none of them; a full lane
// refuses without blocking; Close drains what is queued, then the workers exit (AC2, AC3, AC7).
func TestSetLanesAreBoundedOrderedAndIndependent(t *testing.T) {
	const host1, host2 = "host_01", "host_02"

	t.Run("ordered_and_independent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			if Index(host1, 8) == Index(host2, 8) {
				t.Fatalf("precondition: %s and %s share lane %d of 8", host1, host2, Index(host1, 8))
			}
			s, err := New(8, 8)
			if err != nil {
				t.Fatal(err)
			}
			gate := make(chan struct{})
			if _, err := s.Submit(host2, func() { <-gate }); err != nil {
				t.Fatalf("Submit host_02's blocker: %v", err)
			}
			var mu sync.Mutex
			var order []int
			var inFlight, peak atomic.Int32
			for i := range 5 {
				if _, err := s.Submit(host1, func() {
					if n := inFlight.Add(1); n > peak.Load() {
						peak.Store(n)
					}
					time.Sleep(10 * time.Millisecond) // overlapping jobs would overlap here
					mu.Lock()
					order = append(order, i)
					mu.Unlock()
					inFlight.Add(-1)
				}); err != nil {
					t.Fatalf("Submit host_01 job %d: %v", i, err)
				}
			}
			time.Sleep(time.Second) // the bubble's clock: every host_01 job's sleep elapses
			synctest.Wait()
			mu.Lock()
			got := slices.Clone(order)
			mu.Unlock()
			if want := []int{0, 1, 2, 3, 4}; !slices.Equal(got, want) {
				t.Errorf("host_01 ran %v while host_02 was blocked, want %v", got, want)
			}
			if p := peak.Load(); p != 1 {
				t.Errorf("host_01's peak concurrency %d, want 1: a lane runs one job at a time", p)
			}
			close(gate)
			s.Close()
			<-s.Done()
		})
	})

	t.Run("full_never_blocks", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			if _, err := New(0, 1); err == nil {
				t.Error("New(0, 1) succeeded, want an error")
			}
			if _, err := New(1, 0); err == nil {
				t.Error("New(1, 0) succeeded, want an error")
			}
			s, err := New(2, 1)
			if err != nil {
				t.Fatal(err)
			}
			gate := make(chan struct{})
			lane, _ := s.Submit(host2, func() { <-gate })
			synctest.Wait() // the worker has taken the blocker off the queue
			if _, err := s.Submit(host2, func() {}); err != nil {
				t.Fatalf("Submit into the empty queue: %v", err)
			}
			var ran atomic.Bool
			full, err := s.Submit(host2, func() { ran.Store(true) })
			if !errors.Is(err, ErrFull) || full != lane {
				t.Errorf("Submit to the full lane = (%d, %v), want (%d, ErrFull)", full, err, lane)
			}
			if other, err := s.Submit(host1, func() {}); err != nil || other == lane {
				t.Errorf("host_01's Submit = (%d, %v), want another lane accepted", other, err)
			}
			close(gate)
			s.Close()
			<-s.Done()
			if ran.Load() {
				t.Error("the job refused with ErrFull ran")
			}
		})
	})

	t.Run("close_drains", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s, err := New(1, 3)
			if err != nil {
				t.Fatal(err)
			}
			gate := make(chan struct{})
			var ran atomic.Int32
			_, _ = s.Submit(host1, func() { <-gate; ran.Add(1) })
			_, _ = s.Submit(host1, func() { ran.Add(1) })
			_, _ = s.Submit(host1, func() { ran.Add(1) })
			s.Close()
			if _, err := s.Submit(host1, func() { ran.Add(100) }); !errors.Is(err, ErrClosed) {
				t.Errorf("Submit after Close: %v, want ErrClosed", err)
			}
			synctest.Wait()
			select {
			case <-s.Done():
				t.Fatal("Done closed while a job was still running")
			default:
			}
			close(gate)
			<-s.Done()
			if n := ran.Load(); n != 3 {
				t.Errorf("%d queued jobs ran after Close, want all 3 and none submitted after it", n)
			}
			s.Close() // idempotent
		})
	})
}
