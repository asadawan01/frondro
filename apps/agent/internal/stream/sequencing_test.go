package stream

import (
	"errors"
	"sync"
	"testing"
)

func testKey() Key {
	return Key{HostID: "host-a", ContainerID: "c0ffeec0ffee", StreamGeneration: NewGeneration()}
}

func mustSequencer(t *testing.T, key Key) *Sequencer {
	t.Helper()
	s, err := NewSequencer(key)
	if err != nil {
		t.Fatalf("NewSequencer(%+v): %v", key, err)
	}
	return s
}

// T2 — key validation and the sequence origin (spec §9 AC3, and the second clause of AC1):
// the first sequence of every generation is exactly 0 (telemetry.proto:20, spec D4), values
// are contiguous, and two generations of one host+container are independent spaces.
func TestSequencer(t *testing.T) {
	t.Run("first_sequence_is_zero", func(t *testing.T) {
		s := mustSequencer(t, testKey())
		if got := s.Next(); got != 0 {
			t.Fatalf("first Next() = %d, want 0", got)
		}
	})

	t.Run("monotonic_and_contiguous", func(t *testing.T) {
		s := mustSequencer(t, testKey())
		for want := uint64(0); want < 1000; want++ {
			if got := s.Next(); got != want {
				t.Fatalf("Next() = %d, want %d", got, want)
			}
		}
	})

	t.Run("new_generation_restarts_at_zero", func(t *testing.T) {
		const host, container = "host-a", "c0ffeec0ffee"
		first := mustSequencer(t, Key{HostID: host, ContainerID: container, StreamGeneration: NewGeneration()})
		second := mustSequencer(t, Key{HostID: host, ContainerID: container, StreamGeneration: NewGeneration()})
		if first.Key().StreamGeneration == second.Key().StreamGeneration {
			t.Fatal("two opens of the same container reused one stream_generation")
		}
		for i := 0; i < 5; i++ {
			first.Next()
		}
		if got := second.Next(); got != 0 {
			t.Fatalf("first Next() of the new generation = %d, want 0", got)
		}
		if got := first.Next(); got != 5 {
			t.Fatalf("the original generation resumed at %d, want 5: the spaces are not independent", got)
		}
	})

	t.Run("invalid_key_rejected", func(t *testing.T) {
		rows := []struct {
			name string
			key  Key
		}{
			{"empty_host", Key{ContainerID: "c0ffeec0ffee", StreamGeneration: NewGeneration()}},
			{"empty_container", Key{HostID: "host-a", StreamGeneration: NewGeneration()}},
			{"empty_generation", Key{HostID: "host-a", ContainerID: "c0ffeec0ffee"}},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				s, err := NewSequencer(r.key)
				if !errors.Is(err, ErrInvalidKey) {
					t.Fatalf("NewSequencer(%+v) err = %v, want ErrInvalidKey", r.key, err)
				}
				if s != nil {
					t.Fatal("NewSequencer returned a Sequencer alongside an error")
				}
			})
		}
	})
}

// T3 — the third Done when clause (spec §9 AC1): no duplicate and no skipped sequence within
// one generation under concurrent callers. `-race` cannot run in this environment (spec D8),
// so the proof is an exact set property: everything Next() returned must be exactly
// {0 … goroutines*calls-1}, once each. The constants are load-bearing (spec R1) — shrinking
// them weakens the detection of a non-atomic increment. One round of 8x1000 was measured at
// 11/30 against a deliberately non-atomic `s.n++`; 20 rounds at 30/30, so the case repeats
// the barrier rather than relying on a single release.
func TestSequencerConcurrentAppend(t *testing.T) {
	const (
		goroutines = 8
		calls      = 1000
		total      = goroutines * calls
		rounds     = 20
	)
	for round := 0; round < rounds; round++ {
		s := mustSequencer(t, testKey())
		issued := make([][]uint64, goroutines)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			issued[g] = make([]uint64, calls)
			wg.Add(1)
			go func(slot []uint64) {
				defer wg.Done()
				<-start
				for i := range slot {
					slot[i] = s.Next()
				}
			}(issued[g])
		}
		close(start)
		wg.Wait()

		count := make(map[uint64]int, total)
		for _, slot := range issued {
			for _, seq := range slot {
				count[seq]++
			}
		}
		if len(count) != total {
			t.Fatalf("round %d: %d distinct sequences over %d calls, want %d", round, len(count), total, total)
		}
		for seq := uint64(0); seq < total; seq++ {
			if count[seq] != 1 {
				t.Fatalf("round %d: sequence %d issued %d times, want exactly 1", round, seq, count[seq])
			}
		}
	}
}

func observeAll(t *testing.T, s *Span, seqs ...uint64) {
	t.Helper()
	for _, seq := range seqs {
		if err := s.Observe(seq); err != nil {
			t.Fatalf("Observe(%d): %v", seq, err)
		}
	}
}

// T4 — the Span seam MVP-M2-A06 fills LogBatch.first_sequence/last_sequence from (spec §9
// AC4, D1): the bounds are the sequences actually issued, so they survive a gap rather than
// being recomputed as first+n-1.
func TestSpan(t *testing.T) {
	t.Run("bounds_absent_before_first_observe", func(t *testing.T) {
		var s Span
		if b, ok := s.Bounds(); ok {
			t.Fatalf("Bounds() ok = true (%+v) before the first Observe", b)
		}
		if got := s.Len(); got != 0 {
			t.Fatalf("Len() = %d, want 0", got)
		}
	})

	t.Run("bounds_track_first_and_last_observed", func(t *testing.T) {
		var s Span
		observeAll(t, &s, 10, 11, 12)
		b, ok := s.Bounds()
		if !ok || b != (Bounds{First: 10, Last: 12}) {
			t.Fatalf("Bounds() = %+v, %v; want {10 12}, true", b, ok)
		}
		if got := s.Len(); got != 3 {
			t.Fatalf("Len() = %d, want 3", got)
		}
	})

	t.Run("bounds_survive_a_gap", func(t *testing.T) {
		var s Span
		observeAll(t, &s, 0, 1, 5)
		b, ok := s.Bounds()
		if !ok || b != (Bounds{First: 0, Last: 5}) {
			t.Fatalf("Bounds() = %+v, %v; want {0 5}, true — bounds must be issued sequences, not first+Len-1", b, ok)
		}
		if got := s.Len(); got != 3 {
			t.Fatalf("Len() = %d, want 3", got)
		}
	})

	t.Run("out_of_order_observe_rejected", func(t *testing.T) {
		rows := []struct {
			name string
			seq  uint64
		}{
			{"equal_to_last", 12},
			{"lower_than_last", 5},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				var s Span
				observeAll(t, &s, 10, 11, 12)
				if err := s.Observe(r.seq); !errors.Is(err, ErrSequenceOutOfOrder) {
					t.Fatalf("Observe(%d) err = %v, want ErrSequenceOutOfOrder", r.seq, err)
				}
				b, ok := s.Bounds()
				if !ok || b != (Bounds{First: 10, Last: 12}) || s.Len() != 3 {
					t.Fatalf("after a rejected Observe: Bounds() = %+v, %v, Len() = %d; want {10 12}, true, 3", b, ok, s.Len())
				}
			})
		}
	})

	t.Run("reset_clears_and_allows_reuse", func(t *testing.T) {
		var s Span
		observeAll(t, &s, 10, 11, 12)
		s.Reset()
		if b, ok := s.Bounds(); ok {
			t.Fatalf("Bounds() ok = true (%+v) after Reset", b)
		}
		if got := s.Len(); got != 0 {
			t.Fatalf("Len() = %d after Reset, want 0", got)
		}
		observeAll(t, &s, 5)
		b, ok := s.Bounds()
		if !ok || b != (Bounds{First: 5, Last: 5}) || s.Len() != 1 {
			t.Fatalf("reused Span: Bounds() = %+v, %v, Len() = %d; want {5 5}, true, 1", b, ok, s.Len())
		}
	})
}
