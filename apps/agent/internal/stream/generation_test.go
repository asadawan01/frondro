package stream

import (
	"strings"
	"testing"
)

// T1 — the stream_generation format and uniqueness contract (spec §9 AC2) and the first
// clause of the Done when (AC1): 32 bare lower-hex characters, and two consecutive opens of
// the same container never produce the same value. No test hard-codes a generation (spec R3).
func TestNewGeneration(t *testing.T) {
	const hexDigits = "0123456789abcdef"

	t.Run("shape_is_32_lower_hex", func(t *testing.T) {
		for i := 0; i < 64; i++ {
			g := NewGeneration()
			if len(g) != 32 {
				t.Fatalf("len(%q) = %d, want 32", g, len(g))
			}
			if strings.HasPrefix(g, "gen_") {
				t.Fatalf("generation %q carries a prefix; it must be bare (spec D5)", g)
			}
			for _, r := range g {
				if !strings.ContainsRune(hexDigits, r) {
					t.Fatalf("generation %q contains %q, want lower-hex only", g, r)
				}
			}
		}
	})

	t.Run("two_consecutive_opens_differ", func(t *testing.T) {
		first, second := NewGeneration(), NewGeneration()
		if first == second {
			t.Fatalf("two consecutive opens both minted %q", first)
		}
	})

	t.Run("ten_thousand_mints_are_all_distinct", func(t *testing.T) {
		const mints = 10_000
		seen := make(map[string]struct{}, mints)
		for i := 0; i < mints; i++ {
			g := NewGeneration()
			if _, dup := seen[g]; dup {
				t.Fatalf("generation %q reused after %d mints", g, i)
			}
			seen[g] = struct{}{}
		}
	})
}
