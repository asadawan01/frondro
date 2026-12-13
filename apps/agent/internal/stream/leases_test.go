package stream

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

// The lease policy is tested through the registry's public surface with one extra seam: the
// injected clock (registry_test.go's regHarness). A 45 s lease and a 30 s grace cannot be
// waited out, so nothing here sleeps for a fixed duration — a case advances the clock and
// calls the unexported sweep() directly (spec D6). Exactly one case, T7, drives the real
// ticker, which is what proves the goroutine exists and is joined.
//
// "with no stop message sent" (the Done when's third clause) is discharged structurally:
// T2 closes a stream without ever calling Stop, and the registry has no NATS surface at all,
// so at MVP-M3-A09 a stop message is not merely unsent, it is unsendable (spec D7). The live
// proof is MVP-M3-X05 drill 1 and the M3 exit gate, both manual and both already owned.

// leaseState is the record as the lease policy sees it: whether it still exists, when its
// grace expires, and each requester's expiry.
func (h *regHarness) leaseState(key LogicalKey) (graceUntil time.Time, expiries map[string]time.Time, ok bool) {
	h.reg.mu.Lock()
	defer h.reg.mu.Unlock()
	rec, found := h.reg.sources[key]
	if !found {
		return time.Time{}, nil, false
	}
	expiries = make(map[string]time.Time, len(rec.requesters))
	for id, l := range rec.requesters {
		expiries[id] = l.expiresAt
	}
	return rec.graceUntil, expiries, true
}

func (h *regHarness) inGrace(t *testing.T, key LogicalKey) bool {
	t.Helper()
	grace, _, ok := h.leaseState(key)
	return ok && !grace.IsZero()
}

// check is the observation every case makes: both gauges, the maintained counts and a walk of
// the map, all agreeing on the same two numbers.
func (h *regHarness) check(t *testing.T, what string, open, leases int64) {
	t.Helper()
	if c := h.counts(); !c.agree() || c.openGauge != open || c.leaseGauge != leases {
		t.Fatalf("%s: counts %s, want %d open and %d leases, all agreeing", what, c, open, leases)
	}
}

// T1 — idempotency refreshes; it is not inert. A repeat Start opens nothing and returns the
// same generation, but it does move that requester's expiry forward, which is what lets a
// backend that re-Starts instead of renewing keep its stream (AC2, spec D9).
func TestStartIsIdempotentPerRequester(t *testing.T) {
	t.Run("three_starts_one_requester", func(t *testing.T) {
		h := newRegHarness(t)
		first := h.start(t, registryKey, "requester-a")
		_, expiries, _ := h.leaseState(registryKey)
		previous := expiries["requester-a"]
		for i := 0; i < 2; i++ {
			h.clock.advance(time.Second)
			if got := h.start(t, registryKey, "requester-a"); got != first {
				t.Fatalf("repeat Start %d returned generation %q, want the same %q", i, got, first)
			}
			_, expiries, _ = h.leaseState(registryKey)
			if !expiries["requester-a"].After(previous) {
				t.Fatalf("repeat Start %d left the expiry at %s, want it moved forward", i, previous)
			}
			previous = expiries["requester-a"]
		}
		if opens := h.opener.opens(registryKey); opens != 1 {
			t.Errorf("OpenFunc called %d times for three Starts, want exactly 1", opens)
		}
		h.check(t, "after three Starts by one requester", 1, 1)
	})

	t.Run("second_requester_joins", func(t *testing.T) {
		h := newRegHarness(t)
		first := h.start(t, registryKey, "requester-a")
		if got := h.start(t, registryKey, "requester-b"); got != first {
			t.Fatalf("the joining requester got %q, want the open source's %q", got, first)
		}
		if opens := h.opener.opens(registryKey); opens != 1 {
			t.Errorf("OpenFunc called %d times, want 1 — a second requester reuses the stream", opens)
		}
		h.check(t, "after a second requester joined", 1, 2)
	})

	t.Run("repeat_after_the_first_expiry_would_have_fallen_due", func(t *testing.T) {
		h := newRegHarness(t)
		first := h.start(t, registryKey, "requester-a")
		h.clock.advance(DefaultLeaseDuration - time.Second) // the original lease is nearly up
		if got := h.start(t, registryKey, "requester-a"); got != first {
			t.Fatalf("the refreshing Start returned %q, want %q", got, first)
		}
		h.elapse(2 * time.Second) // past the *original* expiry, not the refreshed one
		if !h.reg.mustBeOpen(registryKey) {
			t.Fatal("the source closed after a Start had refreshed the lease past that point")
		}
		h.check(t, "after a refresh outlived the original expiry", 1, 1)
	})
}

// mustBeOpen reports whether the key still has a published record.
func (r *Registry) mustBeOpen(key LogicalKey) bool {
	_, ok := r.Generation(key)
	return ok
}

// T2 — the Done when's second clause, and the safety property the whole milestone exists to
// demonstrate: a lease nobody renews expires, the record waits out the idle grace with its
// Docker stream still open, and the next pass closes it. Stop is never called anywhere in
// this case (AC1, AC3, AC7, spec D7). A16 T2: the open and the idle-grace close each carry
// host_id once (MVP-M6-A16 AC1, D3).
func TestExpiryThenGraceClosesTheStream(t *testing.T) {
	logs := &syncBuffer{}
	h := newRegHarness(t, withLogger(logs))
	baseline := runtime.NumGoroutine()
	generation := h.start(t, registryKey, "requester-a")
	h.check(t, "with one lease held", 1, 1)
	keyedLine(t, logs, "stream opened", registryKey, generation)

	h.elapse(DefaultLeaseDuration + time.Second)
	if !h.inGrace(t, registryKey) {
		t.Fatal("the lapsed lease did not put the record into its idle grace period")
	}
	if live := h.opener.stillOpen(registryKey); live != 1 {
		t.Fatalf("%d sources open during the grace period, want the Docker stream still open", live)
	}
	if got, ok := h.reg.Generation(registryKey); !ok || got != generation {
		t.Errorf("Generation = %q, %v during grace; want %s still in force", got, ok, generation)
	}
	h.check(t, "in grace", 1, 0)

	h.elapse(DefaultIdleGrace + time.Second)
	if live := h.opener.stillOpen(registryKey); live != 0 {
		t.Errorf("%d sources still open after the grace elapsed, want 0", live)
	}
	if _, _, ok := h.leaseState(registryKey); ok {
		t.Error("the record survived its idle grace period")
	}
	h.check(t, "after the grace-fired close", 0, 0)
	keyedLine(t, logs, "stream closed after idle grace", registryKey, generation)
	waitGoroutines(t, baseline)
}

// T3 — the Done when's third clause: a renewal arriving mid-grace cancels the close and reuses
// the same generation. A Start is the second reviver and must behave identically (AC1, AC4).
func TestRevivalMidGraceCancelsTheClose(t *testing.T) {
	rows := []struct {
		name   string
		revive func(t *testing.T, h *regHarness) string
	}{
		{"renew_reviver", func(t *testing.T, h *regHarness) string {
			t.Helper()
			generation, err := h.reg.Renew(registryKey, "requester-a", 0)
			if err != nil {
				t.Fatalf("Renew mid-grace: %v", err)
			}
			return generation
		}},
		{"start_reviver", func(t *testing.T, h *regHarness) string {
			t.Helper()
			return h.start(t, registryKey, "requester-a")
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			h := newRegHarness(t)
			first := h.start(t, registryKey, "requester-a")
			h.elapse(DefaultLeaseDuration + time.Second)
			if !h.inGrace(t, registryKey) {
				t.Fatal("the record is not in grace, so there is nothing to cancel")
			}

			if got := row.revive(t, h); got != first {
				t.Fatalf("the reviver returned generation %q, want the identical %q", got, first)
			}
			if h.inGrace(t, registryKey) {
				t.Error("the reviver did not clear the grace deadline")
			}
			if opens := h.opener.opens(registryKey); opens != 1 {
				t.Errorf("OpenFunc called %d times, want 1 — reviving opens nothing", opens)
			}
			h.check(t, "after the revival", 1, 1)

			// Well past the deadline the close would have fired at, and past a further lease
			// on top: the renewed lease keeps it open and the cancelled close never fires.
			h.elapse(DefaultIdleGrace + time.Second)
			if live := h.opener.stillOpen(registryKey); live != 1 {
				t.Fatalf("%d sources open after the cancelled close's deadline passed, want 1", live)
			}
			h.check(t, "past the cancelled close's deadline", 1, 1)
		})
	}
}

// T4 — the Done when's last clause: two requesters on one key keep the stream open until both
// lapse, under every mixture of silent expiry and explicit stop, and grace is armed only at
// the transition to zero (AC1, AC5).
func TestBothRequestersMustLapse(t *testing.T) {
	rows := []struct {
		name string
		// drop removes the first requester and then the second, leaving the record with no
		// leases; it asserts the source survives in between.
		drop func(t *testing.T, h *regHarness)
	}{
		{"both_expire", func(t *testing.T, h *regHarness) {
			t.Helper()
			h.startFor(t, registryKey, "requester-a", 10*time.Second)
			h.startFor(t, registryKey, "requester-b", 40*time.Second)
			h.check(t, "two leases held", 1, 2)
			h.elapse(11 * time.Second)
			if h.inGrace(t, registryKey) {
				t.Error("grace was armed while the second requester still held a valid lease")
			}
			h.check(t, "one lease expired, one still valid", 1, 1)
			h.elapse(30 * time.Second)
		}},
		{"one_stops_one_expires", func(t *testing.T, h *regHarness) {
			t.Helper()
			h.startFor(t, registryKey, "requester-a", 10*time.Second)
			h.startFor(t, registryKey, "requester-b", 10*time.Second)
			if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if h.inGrace(t, registryKey) {
				t.Error("grace was armed by a Stop that was not the last one out")
			}
			h.check(t, "one stopped, one still valid", 1, 1)
			h.elapse(11 * time.Second)
		}},
		{"both_stop", func(t *testing.T, h *regHarness) {
			t.Helper()
			h.start(t, registryKey, "requester-a")
			h.start(t, registryKey, "requester-b")
			if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if h.inGrace(t, registryKey) {
				t.Error("grace was armed by a Stop that was not the last one out")
			}
			h.check(t, "one stopped, one still holding", 1, 1)
			if err := h.reg.Stop(registryKey, "requester-b"); err != nil {
				t.Fatalf("Stop: %v", err)
			}
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			h := newRegHarness(t)
			row.drop(t, h)

			if !h.inGrace(t, registryKey) {
				t.Fatal("the last lease is gone but no grace was armed")
			}
			if live := h.opener.stillOpen(registryKey); live != 1 {
				t.Fatalf("%d sources open at the zero transition, want the stream still open", live)
			}
			h.check(t, "both lapsed, grace armed", 1, 0)

			h.elapse(DefaultIdleGrace + time.Second)
			if live := h.opener.stillOpen(registryKey); live != 0 {
				t.Errorf("%d sources still open after the grace elapsed, want 0", live)
			}
			if opens := h.opener.opens(registryKey); opens != 1 {
				t.Errorf("OpenFunc called %d times across the whole case, want exactly 1", opens)
			}
			h.check(t, "after the close", 0, 0)
		})
	}
}

// T5 — a Renew from a requester that holds no lease is refused with a sentinel MVP-M3-A10 can
// map to an ErrorCode, opens nothing and moves no gauge. Re-establishing demand is a Start
// (AC5, spec D4).
func TestRenewWithoutLease(t *testing.T) {
	rows := []struct {
		name                 string
		arrange              func(t *testing.T, h *regHarness)
		requester            string
		wantOpens            int
		wantOpen, wantLeases int64
	}{
		{"unknown_key", func(*testing.T, *regHarness) {}, "requester-a", 0, 0, 0},
		{"known_key_unknown_requester", func(t *testing.T, h *regHarness) {
			t.Helper()
			h.start(t, registryKey, "requester-a")
		}, "requester-z", 1, 1, 1},
		{"after_the_source_ended_on_its_own", func(t *testing.T, h *regHarness) {
			t.Helper()
			h.start(t, registryKey, "requester-a")
			h.opener.latest().end()
			waitFor(t, "the record to reap itself", func() bool {
				_, _, ok := h.leaseState(registryKey)
				return !ok
			})
		}, "requester-a", 1, 0, 0},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			h := newRegHarness(t)
			row.arrange(t, h)
			generation, err := h.reg.Renew(registryKey, row.requester, 0)
			if !errors.Is(err, ErrNoActiveLease) || generation != "" {
				t.Fatalf("Renew = %q, %v; want ErrNoActiveLease and no generation", generation, err)
			}
			if opens := h.opener.opens(registryKey); opens != row.wantOpens {
				t.Errorf("OpenFunc called %d times, want %d — a refused Renew opens nothing",
					opens, row.wantOpens)
			}
			h.check(t, "after the refused Renew", row.wantOpen, row.wantLeases)
		})
	}
}

// T6 — how a per-call lease duration resolves: zero takes the configured default, a positive
// value is honoured as given, and any negative value — LeaseNoExpiry is simply its name — never
// lapses. That last row is what keeps cmd/agent's bootstrap stream alive (AC2, AC8, D1, D11).
func TestLeaseDurationResolution(t *testing.T) {
	t.Run("zero_takes_the_configured_default", func(t *testing.T) {
		h := newRegHarness(t, func(c *RegistryConfig) { c.LeaseDefault = 12 * time.Second })
		at := h.clock.now()
		h.startFor(t, registryKey, "requester-a", 0)
		_, expiries, _ := h.leaseState(registryKey)
		if got := expiries["requester-a"]; !got.Equal(at.Add(12 * time.Second)) {
			t.Fatalf("expiry %s, want the configured default %s", got, at.Add(12*time.Second))
		}
		h.elapse(13 * time.Second)
		if !h.inGrace(t, registryKey) {
			t.Error("the configured default did not lapse when it fell due")
		}
	})

	t.Run("a_positive_lease_is_honoured_as_given", func(t *testing.T) {
		h := newRegHarness(t)
		at := h.clock.now()
		h.startFor(t, registryKey, "requester-a", 250*time.Millisecond)
		_, expiries, _ := h.leaseState(registryKey)
		if got := expiries["requester-a"]; !got.Equal(at.Add(250 * time.Millisecond)) {
			t.Fatalf("expiry %s, want %s — the per-call value, not the 45s default",
				got, at.Add(250*time.Millisecond))
		}
		h.elapse(251 * time.Millisecond)
		h.check(t, "after the short lease lapsed", 1, 0)
	})

	t.Run("a_negative_lease_never_lapses", func(t *testing.T) {
		h := newRegHarness(t)
		for _, d := range []time.Duration{LeaseNoExpiry, -5 * time.Second} {
			requester := fmt.Sprintf("requester-%v", d)
			h.startFor(t, registryKey, requester, d)
			_, expiries, _ := h.leaseState(registryKey)
			if got := expiries[requester]; !got.IsZero() {
				t.Fatalf("a %v lease resolved to %s, want the zero time that never expires", d, got)
			}
		}
		for i := 0; i < 5; i++ {
			h.elapse(100 * DefaultLeaseDuration)
		}
		if h.inGrace(t, registryKey) {
			t.Error("a non-expiring lease was swept away")
		}
		h.check(t, "after five sweeps far past any finite lease", 1, 2)
	})
}

// T7 — the sweeper is a real goroutine on a real ticker with a named owner and a join: the
// close below happens with no test-driven sweep() at all, and Close returns the goroutine
// count to where it was (AC6, invariant 5, spec D6).
func TestSweeperGoroutineRunsAndIsJoined(t *testing.T) {
	baseline := runtime.NumGoroutine()
	h := newRegHarness(t, func(c *RegistryConfig) { c.SweepInterval = 2 * time.Millisecond })
	if n := runtime.NumGoroutine(); n < baseline+1 {
		t.Fatalf("goroutines %d after NewRegistry, want at least %d — the sweeper must be running",
			n, baseline+1)
	}
	h.start(t, registryKey, "requester-a")

	h.clock.advance(DefaultLeaseDuration + time.Second)
	waitFor(t, "the sweeper to expire the lease on its own", func() bool { return h.inGrace(t, registryKey) })
	if live := h.opener.stillOpen(registryKey); live != 1 {
		t.Fatalf("%d sources open when the grace began, want 1", live)
	}
	h.clock.advance(DefaultIdleGrace + time.Second)
	waitFor(t, "the sweeper to close the source on its own", func() bool {
		return h.opener.stillOpen(registryKey) == 0
	})
	h.check(t, "after the sweeper closed the source unprompted", 0, 0)

	if err := h.reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitGoroutines(t, baseline)
}

// T8 — the gauges stay exact through every lease transition, including the two states A09
// invents: a record in grace reads 1 open stream and 0 leases, because its Docker stream is
// genuinely open (AC7, spec D10; MVP-M3-A08 D3, D12).
func TestGaugesExactAcrossLeaseTransitions(t *testing.T) {
	h := newRegHarness(t)
	steps := []struct {
		name         string
		run          func(t *testing.T, h *regHarness)
		open, leases int64
	}{
		{"grant", func(t *testing.T, h *regHarness) { h.start(t, registryKey, "requester-a") }, 1, 1},
		{"grant_a_second", func(t *testing.T, h *regHarness) { h.start(t, registryKey, "requester-b") }, 1, 2},
		{"refresh", func(t *testing.T, h *regHarness) { h.start(t, registryKey, "requester-a") }, 1, 2},
		{"explicit_stop", func(t *testing.T, h *regHarness) {
			if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
				t.Fatalf("Stop: %v", err)
			}
		}, 1, 1},
		{"expiry_and_grace_entry", func(t *testing.T, h *regHarness) {
			h.elapse(DefaultLeaseDuration + time.Second)
			if !h.inGrace(t, registryKey) {
				t.Fatal("no grace was armed at the zero transition")
			}
		}, 1, 0},
		{"grace_cancellation", func(t *testing.T, h *regHarness) {
			if _, err := h.reg.Renew(registryKey, "requester-b", 0); err != nil {
				t.Fatalf("Renew mid-grace: %v", err)
			}
		}, 1, 1},
		{"grace_fired_close", func(t *testing.T, h *regHarness) {
			if err := h.reg.Stop(registryKey, "requester-b"); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			h.elapse(DefaultIdleGrace + time.Second)
		}, 0, 0},
		{"self_reap_with_a_live_lease", func(t *testing.T, h *regHarness) {
			h.start(t, registryKey, "requester-c")
			h.opener.latest().end()
			waitFor(t, "the record to reap itself", func() bool {
				_, _, ok := h.leaseState(registryKey)
				return !ok
			})
		}, 0, 0},
		{"close", func(t *testing.T, h *regHarness) {
			h.start(t, registryKeyB, "requester-d")
			if err := h.reg.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}, 0, 0},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			step.run(t, h)
			h.check(t, step.name, step.open, step.leases)
		})
	}
}

// T9 — Stop is no longer the close. It drops the lease, arms the grace and returns with the
// Docker stream still open and its drain goroutine still live; the close comes from the
// sweeper, one grace period later (AC3, AC6, spec D5, D13).
func TestStopIsNonJoiningAndGraceDelayed(t *testing.T) {
	h := newRegHarness(t)
	baseline := runtime.NumGoroutine()
	generation := h.start(t, registryKey, "requester-a")

	if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if live := h.opener.stillOpen(registryKey); live != 1 {
		t.Fatalf("Stop left %d sources open, want 1 — Stop must not join the close", live)
	}
	for _, event := range h.opener.ledger() {
		if event == "close:"+generation {
			t.Fatal("Stop closed the source synchronously; the idle grace was not applied")
		}
	}
	if got, ok := h.reg.Generation(registryKey); !ok || got != generation {
		t.Errorf("Generation = %q, %v after Stop; want %s still in force through the grace", got, ok, generation)
	}
	if n := runtime.NumGoroutine(); n <= baseline {
		t.Errorf("goroutines %d after Stop, want more than %d — the drain goroutine is still owned", n, baseline)
	}
	h.check(t, "after the last Stop", 1, 0)

	h.elapse(DefaultIdleGrace + time.Second)
	if live := h.opener.stillOpen(registryKey); live != 0 {
		t.Errorf("%d sources still open after the grace elapsed, want 0", live)
	}
	h.check(t, "after the grace-fired close", 0, 0)
	waitGoroutines(t, baseline)
}

// T10 — Close is still the synchronous join, and it works on a record sitting in its grace
// period: nothing is left for a sweeper that has already been joined (AC6).
func TestCloseDuringGrace(t *testing.T) {
	baseline := runtime.NumGoroutine()
	h := newRegHarness(t)
	h.start(t, registryKey, "requester-a")
	if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if !h.inGrace(t, registryKey) {
		t.Fatal("the record is not in grace, so this case proves nothing")
	}

	if err := h.reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if live := h.opener.stillOpen(registryKey); live != 0 {
		t.Errorf("%d sources still open after Close, want 0", live)
	}
	h.check(t, "after Close mid-grace", 0, 0)
	waitGoroutines(t, baseline)
	if err := h.reg.Close(); err != nil {
		t.Errorf("the second Close = %v, want nil", err)
	}
}

// T11 — the third grace-arming site, which nothing else reaches: the only requester gives up
// while its open is still in flight, so the record is published straight into its grace period
// rather than staying open forever with no leases (AC6, spec D5 §6.3).
func TestExpiryDuringPendingOpen(t *testing.T) {
	h := newRegHarness(t)
	baseline := runtime.NumGoroutine()
	gate := h.opener.gate(registryKey)
	started := make(chan string, 1)
	go func() {
		generation, err := h.reg.Start(context.Background(), registryKey, "requester-a", 50*time.Millisecond, testOpenOptions)
		if err != nil {
			started <- ""
			return
		}
		started <- generation
	}()
	waitFor(t, "the open to be in flight", func() bool { return h.opener.opens(registryKey) == 1 })

	// A sweep must skip a pending record outright: expiring a lease against a record whose
	// open has not landed would drive openCount negative.
	h.elapse(time.Second)
	h.check(t, "while the open is pending", 0, 0)

	if err := h.reg.Stop(registryKey, "requester-a"); err != nil {
		t.Fatalf("Stop during the pending open: %v", err)
	}
	close(gate)
	generation := <-started
	if generation == "" {
		t.Fatal("the pending Start failed")
	}
	if !h.inGrace(t, registryKey) {
		t.Fatal("the publish path left a source open with no leases and no grace — i.e. forever")
	}
	h.check(t, "published into its grace period", 1, 0)

	h.elapse(DefaultIdleGrace + time.Second)
	closes := 0
	for _, event := range h.opener.ledger() {
		if event == "close:"+generation {
			closes++
		}
	}
	if closes != 1 {
		t.Errorf("the source was closed %d times, want exactly 1", closes)
	}
	h.check(t, "after the grace-fired close", 0, 0)
	waitGoroutines(t, baseline)
}

// T12 — the concurrency proof, with the sweeper live. `go test -race` cannot run here
// (CGO_ENABLED=0, no C toolchain; MVP-M3-A08 D1), so a double open is counted mechanically by
// the opener rather than detected: twenty barrier-released rounds of eight goroutines racing
// Start, Renew and Stop against a real 2 ms sweeper must record none (AC1, AC6, AC7).
func TestConcurrentLeaseChurnNeverDoubleOpens(t *testing.T) {
	const (
		rounds     = 20
		goroutines = 8
		iterations = 5
	)
	h := newRegHarness(t, func(c *RegistryConfig) { c.SweepInterval = 2 * time.Millisecond })
	baseline := runtime.NumGoroutine()
	for round := 0; round < rounds; round++ {
		release := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				requester := fmt.Sprintf("requester-%02d", g)
				<-release
				for i := 0; i < iterations; i++ {
					if _, err := h.reg.Start(context.Background(), registryKey, requester, 0, testOpenOptions); err != nil {
						t.Errorf("round %d: Start: %v", round, err)
						return
					}
					// A renewal may legitimately find the lease gone; nothing else may go wrong.
					if _, err := h.reg.Renew(registryKey, requester, 0); err != nil &&
						!errors.Is(err, ErrNoActiveLease) {
						t.Errorf("round %d: Renew: %v", round, err)
						return
					}
					if err := h.reg.Stop(registryKey, requester); err != nil {
						t.Errorf("round %d: Stop: %v", round, err)
						return
					}
				}
			}(g)
		}
		close(release)
		wg.Wait()
		if v := h.opener.doubleOpens(); len(v) != 0 {
			t.Fatalf("round %d: double opens recorded: %v, want none", round, v)
		}
		// Quiescence for the round: every requester has stopped, so elapsing the grace lets
		// the live sweeper close the source with no help from this test.
		h.clock.advance(DefaultIdleGrace + time.Second)
		waitFor(t, fmt.Sprintf("round %d's source to be closed by the sweeper", round),
			func() bool { return h.opener.stillOpen(registryKey) == 0 })
	}

	seen := map[string]bool{}
	opened := 0
	for _, event := range h.opener.ledger() {
		if len(event) < 5 || event[:5] != "open:" {
			continue
		}
		opened++
		if seen[event] {
			t.Fatalf("generation %s was issued twice", event[5:])
		}
		seen[event] = true
	}
	if opened == 0 {
		t.Fatal("no source was ever opened; the churn proved nothing")
	}
	h.check(t, "at quiescence", 0, 0)
	if err := h.reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	waitGoroutines(t, baseline)
}

// T13 — leases die with their record. A source that ends on its own takes every live lease
// with it, arms no grace (there is nothing left to hold open), and the requester learns only
// on its next call (AC5, AC7, spec D4; MVP-M3-A08 D14).
func TestSelfReapDropsAllLeases(t *testing.T) {
	h := newRegHarness(t)
	first := h.start(t, registryKey, "requester-a")
	h.start(t, registryKey, "requester-b")
	h.check(t, "two live leases", 1, 2)

	h.opener.latest().end() // Docker EOF, with both requesters still attached
	waitFor(t, "the record to reap itself", func() bool {
		_, _, ok := h.leaseState(registryKey)
		return !ok
	})
	h.check(t, "after the self-reap", 0, 0)

	if _, err := h.reg.Renew(registryKey, "requester-a", 0); !errors.Is(err, ErrNoActiveLease) {
		t.Errorf("Renew after the self-reap = %v, want ErrNoActiveLease", err)
	}
	// Nothing auto-reopened, and the grace period never applies to a source that ended itself.
	if opens := h.opener.opens(registryKey); opens != 1 {
		t.Errorf("OpenFunc called %d times, want 1 — the registry must not auto-reopen", opens)
	}
	if second := h.start(t, registryKey, "requester-a"); second == first {
		t.Errorf("the Start after the self-reap reused generation %s, want a new one", second)
	}
}
