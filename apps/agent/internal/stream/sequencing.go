package stream

import (
	"errors"
	"fmt"
	"sync/atomic"
)

// Sentinel errors callers branch on.
var (
	// ErrInvalidKey is wrapped by every Key validation failure.
	ErrInvalidKey = errors.New("stream: invalid sequence key")
	// ErrSequenceOutOfOrder is returned by Span.Observe for a sequence that does not
	// exceed the previously observed one.
	ErrSequenceOutOfOrder = errors.New("stream: sequence out of order")
)

// Key is the scope of one sequence space (ARCHITECTURE.md §8 recommended scope).
// All three fields are required; StreamGeneration comes from NewGeneration.
type Key struct {
	HostID           string
	ContainerID      string
	StreamGeneration string
}

// Sequencer issues the monotonic application sequence for one Key. The first value is
// 0 and each generation gets its own Sequencer, so sequence restarts at 0 for every
// stream_generation (telemetry.proto:20; MVP_DESIGN.md §6.4). Use through the pointer
// only — it holds an atomic.Uint64 and must not be copied after first use.
type Sequencer struct {
	key Key
	n   atomic.Uint64
}

// NewSequencer returns a Sequencer for key, or ErrInvalidKey if any field is empty.
func NewSequencer(key Key) (*Sequencer, error) {
	for _, f := range []struct {
		name, value string
	}{
		{"HostID", key.HostID},
		{"ContainerID", key.ContainerID},
		{"StreamGeneration", key.StreamGeneration},
	} {
		if f.value == "" {
			return nil, fmt.Errorf("%w: %s is empty", ErrInvalidKey, f.name)
		}
	}
	return &Sequencer{key: key}, nil
}

// Key returns the scope this Sequencer issues for, for logging and assertions.
func (s *Sequencer) Key() Key { return s.key }

// Next returns the next sequence: 0, then 1, 2, … It is safe for concurrent use and
// never returns the same value twice or skips a value, though the documented contract
// is one writer per stream key. atomic.Uint64.Add returns the new value, so the
// subtraction is what makes the first issued sequence exactly 0.
func (s *Sequencer) Next() uint64 { return s.n.Add(1) - 1 }

// Bounds is the sequence span of one batch: LogBatch.first_sequence and
// last_sequence (telemetry.proto:41-42).
type Bounds struct {
	First uint64
	Last  uint64
}

// Span accumulates the Bounds of the sequences one flush will carry. MVP-M2-A06's
// batcher holds one Span per open batch: Observe as it accumulates, Bounds at flush,
// Reset after. first_sequence/last_sequence are therefore the sequences actually
// issued — never arithmetic over a count, which would be wrong across a gap.
// Not safe for concurrent use; it is owned by its source's single flush goroutine.
type Span struct {
	first, last uint64
	n           int
}

// Observe records seq. It returns ErrSequenceOutOfOrder if seq does not exceed the
// last observed value.
func (s *Span) Observe(seq uint64) error {
	if s.n > 0 && seq <= s.last {
		return fmt.Errorf("%w: %d does not exceed %d", ErrSequenceOutOfOrder, seq, s.last)
	}
	if s.n == 0 {
		s.first = seq
	}
	s.last = seq
	s.n++
	return nil
}

// Bounds returns the span observed so far; ok is false before the first Observe.
func (s *Span) Bounds() (b Bounds, ok bool) {
	if s.n == 0 {
		return Bounds{}, false
	}
	return Bounds{First: s.first, Last: s.last}, true
}

// Len returns how many sequences have been observed since the last Reset.
func (s *Span) Len() int { return s.n }

// Reset returns the Span to its empty state for the next batch.
func (s *Span) Reset() { *s = Span{} }
