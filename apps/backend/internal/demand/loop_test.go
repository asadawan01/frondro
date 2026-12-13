package demand

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/packages/logging"
)

// countLines counts the log lines that carry msg and every fragment.
func countLines(logs *syncBuffer, msg string, fragments ...string) int {
	n := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		ok := strings.Contains(line, `"msg":"`+msg+`"`)
		for _, f := range fragments {
			ok = ok && strings.Contains(line, f)
		}
		if ok {
			n++
		}
	}
	return n
}

func hasLine(logs *syncBuffer, msg string, fragments ...string) bool {
	return countLines(logs, msg, fragments...) > 0
}

func ops(calls []call) string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.op)
	}
	return strings.Join(out, ",")
}

// T4 — while demand exists, every tick renews exactly once per key, with the configured lease,
// and never re-sends Start* for a key the agent already accepted (spec AC1 clause 3).
func TestTickRenewsWhileDemandExists(t *testing.T) {
	h := newHarness(t, nil)
	h.run(t)
	if err := h.m.Acquire(context.Background(), keyA); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	waitCalls(t, h.ctrl, 1)

	const ticks = 4
	h.drive(t, ticks)
	calls := waitCalls(t, h.ctrl, 1+ticks)
	for _, c := range calls[1:] {
		if c.op != opRenew || c.key != keyA || c.lease != testLease {
			t.Fatalf("calls %+v, want %d renews of %v at %v", calls, ticks, keyA, testLease)
		}
	}
}

// T6 — an entry nobody refreshed within EntryTTL is released by the owned sweeper with no
// explicit Release: renewal stops and a best-effort Stop* goes out (spec AC1 clause 5, AC6).
func TestEntryTTLReleasesWithoutExplicitRelease(t *testing.T) {
	h := newHarness(t, nil)
	h.run(t)
	if err := h.m.Acquire(context.Background(), keyA); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	waitCalls(t, h.ctrl, 1)

	// One tick short of the TTL the entry is still renewed, so expiry is the TTL's doing and
	// not the tick's.
	h.clk.advance(testTTL - time.Second)
	h.drive(t, 1)
	if calls := waitCalls(t, h.ctrl, 2); calls[1].op != opRenew {
		t.Fatalf("inside the TTL the tick sent %+v, want a renew", calls[1])
	}

	h.clk.advance(time.Second)
	h.drive(t, 1)
	calls := waitCalls(t, h.ctrl, 3)
	if calls[2] != (call{op: opStop, key: keyA}) {
		t.Errorf("expiry sent %+v, want one stop for %v", calls[2], keyA)
	}
	if h.entries() != 0 {
		t.Errorf("%d entries after expiry, want 0", h.entries())
	}
	if !hasLine(h.logs, "demand entry expired", `"container_id":"`+cidA+`"`) {
		t.Errorf("no `demand entry expired` line for the key\n%s", h.logs)
	}
	h.drive(t, 2)
	if got := h.ctrl.snapshot(); len(got) != 3 {
		t.Errorf("%d calls after expiry, want renewal stopped at 3: %s", len(got), ops(got))
	}
}

// T8 — a first Start* that fails leaves the entry pending and returns the error to the caller;
// every later tick retries it exactly once, indefinitely, and demand that still exists is never
// abandoned (spec AC3 — never a tight retry loop, never a permanent give-up).
func TestStartFailureLeavesPendingAndRetriesNextTick(t *testing.T) {
	h := newHarness(t, nil)
	h.run(t)
	h.ctrl.answer(func(call) (string, error) { return "", natsclient.ErrHostUnavailable })
	if err := h.m.Acquire(context.Background(), keyA); !errors.Is(err, natsclient.ErrHostUnavailable) {
		t.Fatalf("Acquire = %v, want the agent's error returned to the caller", err)
	}
	if h.entries() != 1 {
		t.Fatalf("%d entries after a failed start, want the demand kept", h.entries())
	}

	const ticks = 3
	h.drive(t, ticks)
	calls := waitCalls(t, h.ctrl, 1+ticks)
	for _, c := range calls {
		if c.op != opStart {
			t.Fatalf("calls %s, want only starts while the entry is pending", ops(calls))
		}
	}

	h.ctrl.answer(nil) // the agent recovers
	h.drive(t, 1)
	if got := waitCalls(t, h.ctrl, 5); got[4].op != opStart {
		t.Fatalf("calls %s, want the recovery tick to send a start", ops(got))
	}
	h.drive(t, 1)
	if got := waitCalls(t, h.ctrl, 6); got[5].op != opRenew {
		t.Errorf("calls %s, want the tick after a successful start to renew", ops(got))
	}
}

// T9 — ERROR_CODE_INVALID_REQUEST on a Renew* is the agent saying this requester holds no lease.
// It moves the entry back to pending, so the next tick starts rather than renews (spec AC4).
func TestRenewInvalidRequestReStarts(t *testing.T) {
	h := newHarness(t, nil)
	h.run(t)
	if err := h.m.Acquire(context.Background(), keyA); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	waitCalls(t, h.ctrl, 1)

	h.ctrl.answer(func(c call) (string, error) {
		if c.op == opRenew {
			return "", natsclient.ErrInvalidRequest
		}
		return "gen-restarted", nil
	})
	h.drive(t, 2)
	calls := waitCalls(t, h.ctrl, 3)
	if calls[1].op != opRenew || calls[2].op != opStart {
		t.Fatalf("calls %s, want start,renew,start", ops(calls))
	}
	h.m.mu.Lock()
	generation := h.m.entries[keyA].generation
	h.m.mu.Unlock()
	if generation != "gen-restarted" {
		t.Errorf("generation %q after the restart, want the agent's new one", generation)
	}
	if !hasLine(h.logs, "demand lease lost, restarting next tick") {
		t.Errorf("no `demand lease lost` line\n%s", h.logs)
	}
}

// T10 — every other reply code is retryable: the entry survives, one RPC goes out per tick, and
// demand is never abandoned. The two codes MVP-M1-B02 left unclassified are included, which is
// what D2's widened switch is for (spec AC5, D2).
func TestRetryableReplyCodesKeepDemand(t *testing.T) {
	for _, row := range []struct {
		name string
		err  error
	}{
		{"container_not_running", natsclient.ErrContainerNotRunning},
		{"stream_limit_exceeded", natsclient.ErrStreamLimitExceeded},
		{"docker_unavailable", natsclient.ErrDockerUnavailable},
		{"container_not_found", natsclient.ErrContainerNotFound},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t, nil)
			h.run(t)
			if err := h.m.Acquire(context.Background(), keyA); err != nil {
				t.Fatalf("Acquire: %v", err)
			}
			waitCalls(t, h.ctrl, 1)
			h.ctrl.answer(func(call) (string, error) { return "", row.err })

			const ticks = 3
			h.drive(t, ticks)
			calls := waitCalls(t, h.ctrl, 1+ticks)
			for _, c := range calls[1:] {
				if c.op != opRenew {
					t.Fatalf("calls %s, want one renew per tick", ops(calls))
				}
			}
			if h.entries() != 1 {
				t.Errorf("%d entries after three failed renewals, want the demand kept", h.entries())
			}
		})
	}
}

// bubbled builds a manager inside the caller's synctest bubble at production durations (R = 20s,
// lease 45s) with the real ticker and clock, acquires keys at t0, and closes it when the case
// ends (spec L1-M2-B08 D13, §7 gotcha 1).
func bubbled(t *testing.T, fanout int, keys ...Key) (*Manager, *fakeControl, *syncBuffer) {
	t.Helper()
	f, logs := &fakeControl{}, &syncBuffer{}
	m, err := New(Config{Control: f, RenewInterval: 20 * time.Second, LeaseDuration: testLease,
		EntryTTL: 10 * time.Minute, MaxEntries: 1024, MaxEntriesPerHost: 256, FanoutConcurrency: fanout,
		Logger: logging.New(logs, slog.LevelDebug)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := m.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(context.Background()); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	for _, k := range keys {
		if err := m.Acquire(context.Background(), k); err != nil {
			t.Fatalf("Acquire(%v): %v", k, err)
		}
	}
	return m, f, logs
}

func logsKey(hostID, containerID string) Key { return Key{hostID, containerID, StreamTypeLogs} }

// since is each op record's start as an offset from t0.
func since(recs []rec, t0 time.Time, op string) []time.Duration {
	var out []time.Duration
	for _, r := range recs {
		if r.op == op {
			out = append(out, r.at.Sub(t0))
		}
	}
	return out
}

func recOps(recs []rec) string {
	out := make([]string, 0, len(recs))
	for _, r := range recs {
		out = append(out, r.op)
	}
	return strings.Join(out, ",")
}

// D1 — the Done-when clause's renewal leg, two hosts with host_02 hung (spec L1-M2-B08 AC1, AC2,
// AC6; invariant 9): every host_01 renewal lands one renew interval after the last, inside the 45s
// lease; host_02 costs one RPC per pass, cut at its own 10s deadline, and one cut line; once its
// entries are released it gets no worker.
func TestHungHostDoesNotLapseHealthyLeases(t *testing.T) {
	for _, n := range []int{8, 2} {
		t.Run(fmt.Sprintf("fanout_%d", n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b := logsKey("host_01", "a"), logsKey("host_01", "b")
				c, d := logsKey("host_02", "c"), logsKey("host_02", "d")
				t0 := time.Now()
				m, f, logs := bubbled(t, n, a, b, c, d)
				f.set("host_02", mode{hang: true})
				time.Sleep(195 * time.Second)

				var passes []time.Duration
				for p := 20 * time.Second; p <= 180*time.Second; p += 20 * time.Second {
					passes = append(passes, p)
				}
				for _, k := range []Key{a, b} {
					var got []time.Duration
					for _, r := range f.records("host_01") {
						if r.key == k && r.op == opRenew {
							got = append(got, r.at.Sub(t0))
						}
					}
					if !slices.Equal(got, passes) {
						t.Errorf("host_01 %s renewed at %v, want %v: every gap 20s, under the 45s lease", k.ContainerID, got, passes)
					}
				}
				if got := f.records("host_01"); len(got) != 2+2*len(passes) {
					t.Errorf("host_01 calls %s, want 2 starts and 2 renews per pass, nothing else", recOps(got))
				}
				hung := f.records("host_02")[2:] // after the two inline starts
				if len(hung) != len(passes) {
					t.Fatalf("host_02 calls %s after the starts, want exactly one renew per pass", recOps(hung))
				}
				for i, r := range hung {
					if r.op != opRenew || r.at.Sub(t0) != passes[i] || r.end.Sub(r.at) != 10*time.Second ||
						!errors.Is(r.ctxErr, context.DeadlineExceeded) {
						t.Errorf("host_02 call %d = %s at %v for %v (ctx %v), want a renew at %v cut by its own 10s deadline",
							i, r.op, r.at.Sub(t0), r.end.Sub(r.at), r.ctxErr, passes[i])
					}
				}
				if all, h2 := countLines(logs, "demand host pass cut short"), countLines(logs, "demand host pass cut short",
					`"host_id":"host_02"`, `"reason":"deadline"`, `"skipped":1,"stops_dropped":0`); all != len(passes) || h2 != all {
					t.Errorf("%d cut lines, %d of them host_02 deadline skipped=1; want one per pass, all host_02\n%s", all, h2, logs)
				}

				f.set("host_02", mode{})
				m.Release(context.Background(), c)
				m.Release(context.Background(), d)
				time.Sleep(10 * time.Second) // the tick at 200s
				if got := f.records("host_02")[2+len(passes):]; recOps(got) != "stop,stop" {
					t.Errorf("host_02 calls after its release %s, want only the two inline stops: no worker", recOps(got))
				}
				if got := since(f.records("host_01"), t0, opRenew); len(got) != 2*len(passes)+2 || got[len(got)-1] != 200*time.Second {
					t.Errorf("host_01 renewals %v, want the tick at 200s to renew both keys", got)
				}
			})
		})
	}
}

// D2 — a dead host leaves the pass (spec L1-M2-B08 AC3): per host, renewals go before stops;
// host_02's first unanswered failure ends its pass, skipping its other renewal and dropping its
// stop with one cut line; DOCKER_UNAVAILABLE is an answer and ends nothing.
func TestDeadHostEndsItsPassAndDropsStops(t *testing.T) {
	for _, row := range []struct {
		name, want2 string
		err         error
		cut         string
	}{
		{"no_responder", "renew", fmt.Errorf("%w: no responders", natsclient.ErrHostUnavailable),
			`"reason":"unanswered","skipped":1,"stops_dropped":1`},
		{"docker_unavailable", "renew,renew,stop", natsclient.ErrDockerUnavailable, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t, nil)
			x1, x2 := logsKey("host_01", "x1"), logsKey("host_02", "x2")
			for i, k := range []Key{x1, x2, logsKey("host_01", "a1"), logsKey("host_01", "b1"),
				logsKey("host_02", "a2"), logsKey("host_02", "b2")} {
				if i == 2 {
					h.clk.advance(testTTL - time.Second) // x1 and x2 expire one second before the rest
				}
				if err := h.m.Acquire(ctx, k); err != nil {
					t.Fatalf("Acquire(%v): %v", k, err)
				}
			}
			h.clk.advance(time.Second)
			h.ctrl.set("host_02", mode{err: row.err})
			h.m.pass(ctx) // one tick, on this goroutine: it returns once both workers are joined

			if got := h.ctrl.records("host_01")[3:]; recOps(got) != "renew,renew,stop" || got[2].key != x1 {
				t.Errorf("host_01 calls %s, want renew,renew then the stop for x1", recOps(got))
			}
			if got := h.ctrl.records("host_02")[3:]; recOps(got) != row.want2 {
				t.Errorf("host_02 calls %s, want %s", recOps(got), row.want2)
			}
			cuts := countLines(h.logs, "demand host pass cut short")
			if row.cut == "" && cuts != 0 || row.cut != "" && (cuts != 1 || !hasLine(h.logs, "demand host pass cut short",
				`"host_id":"host_02"`, row.cut)) {
				t.Errorf("%d cut lines, want %q\n%s", cuts, row.cut, h.logs)
			}
		})
	}
}

// D3 — the fan-out is bounded, rotated, and skips what it cannot dispatch (spec L1-M2-B08 AC2;
// invariant 5): at most N renewals in flight, the first host changes every pass, and a host still
// waiting for a slot when the R/2 dispatch budget ends is skipped and logged, never queued.
func TestFanOutIsBoundedRotatedAndSkipsUndispatched(t *testing.T) {
	host := func(i int) Key { return logsKey(fmt.Sprintf("host_%02d", i), "c") }
	t.Run("bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			t0 := time.Now()
			_, f, _ := bubbled(t, 2, host(1), host(2), host(3), host(4))
			for i := 1; i <= 4; i++ {
				f.set(host(i).HostID, mode{delay: 3 * time.Second})
			}
			time.Sleep(21 * time.Second)
			synctest.Wait()
			if now, _ := f.inFlight(); now != 2 || len(since(f.records(""), t0, opRenew)) != 2 {
				t.Errorf("at 21s %d in flight and renews %v, want exactly 2 of 4 started", now, since(f.records(""), t0, opRenew))
			}
			time.Sleep(6 * time.Second)
			got := since(f.records(""), t0, opRenew)
			want := []time.Duration{20 * time.Second, 20 * time.Second, 23 * time.Second, 23 * time.Second}
			if _, peak := f.inFlight(); peak != 2 || !slices.Equal(got, want) {
				t.Errorf("renews at %v with peak %d in flight, want %v and 2", got, peak, want)
			}
		})
	})
	t.Run("rotation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, f, _ := bubbled(t, 1, host(1), host(2), host(3))
			time.Sleep(61 * time.Second)
			var order []string
			for _, r := range f.records("") {
				if r.op == opRenew {
					order = append(order, r.key.HostID[5:])
				}
			}
			if want := "01,02,03,02,03,01,03,01,02"; strings.Join(order, ",") != want {
				t.Errorf("renewal order %v over three passes, want %s", order, want)
			}
		})
	})
	t.Run("undispatched_skipped", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			t0 := time.Now()
			_, f, logs := bubbled(t, 1, host(1), host(2), host(3))
			slow := mode{delay: 6 * time.Second, err: natsclient.ErrHostUnavailable}
			f.set("host_01", slow)
			f.set("host_02", slow)
			time.Sleep(31 * time.Second)
			if !hasLine(logs, "demand tick budget exhausted", `"hosts":3,"skipped_hosts":1,"skipped":1`) ||
				len(f.records("host_03")) != 1 {
				t.Errorf("at 31s host_03 calls %s, want only its start and a budget line for it\n%s", recOps(f.records("host_03")), logs)
			}
			time.Sleep(16 * time.Second)
			for hostID, want := range map[string][]time.Duration{"host_01": {20 * time.Second, 46 * time.Second},
				"host_02": {26 * time.Second, 40 * time.Second}, "host_03": {46 * time.Second}} {
				if got := since(f.records(hostID), t0, opRenew); !slices.Equal(got, want) {
					t.Errorf("%s renewed at %v, want %v", hostID, got, want)
				}
			}
			if n := countLines(logs, "demand tick budget exhausted"); n != 1 {
				t.Errorf("%d budget lines, want 1: the second pass dispatched every host", n)
			}
		})
	})
}

// D4 — Close with a hung host waits out no deadline (spec L1-M2-B08 AC6): it returns at the fake
// instant it was called, every worker has ended, the hung call saw a cancel, and nothing — no
// Stop*, no cut line — is sent or logged on the way out.
func TestCloseJoinsHungHostWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t0 := time.Now()
		m, f, logs := bubbled(t, 8, logsKey("host_01", "a"), logsKey("host_02", "c"))
		f.set("host_02", mode{hang: true})
		time.Sleep(21 * time.Second)
		if err := m.Close(context.Background()); err != nil || time.Since(t0) != 21*time.Second {
			t.Errorf("Close = %v at %v, want nil at 21s: it must not wait for host_02's 30s deadline", err, time.Since(t0))
		}
		hung := f.records("host_02")
		if now, _ := f.inFlight(); now != 0 || len(hung) != 2 || !errors.Is(hung[1].ctxErr, context.Canceled) {
			t.Errorf("after Close %d in flight, host_02 calls %+v; want 0 and a start then a renew that saw a cancel", now, hung)
		}
		if got := recOps(f.records("")); strings.Contains(got, opStop) || hasLine(logs, "demand host pass cut short") {
			t.Errorf("calls %s; want no Stop* and no cut line on Close\n%s", got, logs)
		}
	})
}

// T13 — Close cancels, joins and returns; it sends no Stop* for the entries that survive, because
// lease expiry is the guarantee; no goroutine outlives it, and a later Acquire is refused
// (spec AC7, D14).
func TestCloseJoinsTheGoroutine(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, nil)
	if err := h.m.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := h.m.Start(ctx); err == nil {
		t.Error("a second Start returned no error; the manager owns exactly one dispatcher goroutine")
	}
	if err := h.m.Acquire(ctx, keyA); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	waitCalls(t, h.ctrl, 1)

	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := h.m.Close(cctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if calls := h.ctrl.snapshot(); len(calls) != 1 {
		t.Errorf("calls %s, want no Stop* for the surviving entry", ops(calls))
	}
	// Nothing receives the tick any more: the dispatcher has returned.
	select {
	case h.tick <- time.Now():
		t.Error("a tick was accepted after Close; the loop goroutine outlived it")
	case <-time.After(100 * time.Millisecond):
	}
	if err := h.m.Acquire(ctx, keyA); !errors.Is(err, ErrClosed) {
		t.Errorf("Acquire after Close = %v, want %v", err, ErrClosed)
	}
	if err := h.m.Renew(keyA); !errors.Is(err, ErrClosed) {
		t.Errorf("Renew after Close = %v, want %v", err, ErrClosed)
	}
	if err := h.m.Close(cctx); err != nil {
		t.Errorf("a second Close = %v, want it to be idempotent", err)
	}
	if err := h.m.Start(ctx); !errors.Is(err, ErrClosed) {
		t.Errorf("Start after Close = %v, want %v", err, ErrClosed)
	}
}
