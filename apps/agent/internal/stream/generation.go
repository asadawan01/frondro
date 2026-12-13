package stream

import (
	"crypto/rand"
	"encoding/hex"
)

// NewGeneration returns a fresh stream_generation: 32 lower-hex characters from
// crypto/rand. Values are opaque — never parsed, sorted or decoded — globally unique
// and never reused. Call it once per Docker source open: first open, reopen after a
// container restart, reopen after an error (MVP_SCOPE.md §3.3; ARCHITECTURE.md §8).
// A lease renewal is not an open and must not call it (MVP-M3-A09).
func NewGeneration() string { return newID() }

// NewStatusID returns a fresh StreamStatus.status_id: 32 lower-hex characters from
// crypto/rand, the same shape as a stream_generation and globally unique (telemetry.proto:128).
func NewStatusID() string { return newID() }

// newID returns 32 lower-hex characters from 16 crypto/rand bytes — the one shape every
// opaque id this package mints takes. NewGeneration, NewBatchID (batching.go) and NewStatusID
// are the names over it; there is deliberately no second copy of the minter (spec
// MVP-M2-A06 D5).
func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error (Go ≥ 1.24)
	return hex.EncodeToString(b[:])
}

// GenerationFunc mints stream_generation values. NewGeneration satisfies it; tests and
// MVP-M3-A08's registry substitute a deterministic minter through this seam.
type GenerationFunc func() string

var _ GenerationFunc = NewGeneration
