package jetstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Every case here is pure in-process Go: the guard needs no server, no compose and no network
// (spec MVP-M2-B06 §10). testHost and testContainer come from logs_consumer_test.go.
const (
	testGeneration = "aa112233445566778899aabbccddeeff"
	testWindow     = time.Minute
)

// dedupeBatch builds a LogBatch carrying only the six fields the guard reads.
func dedupeBatch(id, container, generation string, first, last uint64) *messagingv1.LogBatch {
	return &messagingv1.LogBatch{
		SchemaVersion: 1, BatchId: id, HostId: testHost, ContainerId: container,
		StreamGeneration: generation, FirstSequence: first, LastSequence: last,
	}
}

// clock is the injected Now seam: the window is minutes long, so no case may sleep (D14).
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Now()} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// counter is a BatchHandler that counts its calls and returns whatever err holds.
type counter struct {
	calls atomic.Int32
	err   atomic.Pointer[error]
}

func (c *counter) handle(context.Context, subjects.Telemetry, *messagingv1.LogBatch, *natsjs.MsgMetadata) error {
	c.calls.Add(1)
	if e := c.err.Load(); e != nil {
		return *e
	}
	return nil
}

func (c *counter) fail(err error) { c.err.Store(&err) }
func (c *counter) succeed()       { c.err.Store(nil) }
func (c *counter) n() int         { return int(c.calls.Load()) }

// guard builds a Dedupe over a counting handler. A zero cfg field takes a test default.
func guard(t *testing.T, cfg DedupeConfig) (*Dedupe, *counter) {
	t.Helper()
	next := &counter{}
	if cfg.Next == nil {
		cfg.Next = next.handle
	}
	if cfg.MaxEntries == 0 {
		cfg.MaxEntries = 64
	}
	if cfg.Window == 0 {
		cfg.Window = testWindow
	}
	d, err := NewDedupe(cfg)
	if err != nil {
		t.Fatalf("NewDedupe: %v", err)
	}
	return d, next
}

// deliver runs one batch through the guard and fails the test if the error is not want.
func deliver(t *testing.T, d *Dedupe, b *messagingv1.LogBatch, want error, what string) {
	t.Helper()
	if err := d.Handle(context.Background(), subjects.Telemetry{}, b, &natsjs.MsgMetadata{}); !errors.Is(err, want) {
		t.Fatalf("%s: Handle returned %v, want %v", what, err, want)
	}
}

// suppressions decodes the guard's suppression records from a JSON log buffer.
func suppressions(t *testing.T, logs *syncBuffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(logs.String(), "\n") {
		if !strings.Contains(line, `"msg":"duplicate log batch suppressed"`) {
			continue
		}
		rec := map[string]any{}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("decoding %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

// dedupeGoroutines counts live goroutines whose stack belongs to this file's types. A raw
// NumGoroutine delta cannot measure ownership: the package's other cases run an embedded
// nats-server with goroutines of its own.
func dedupeGoroutines() int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	count := 0
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, "jetstream.(*Dedupe)") || strings.Contains(g, "jetstream.NewDedupe") ||
			strings.Contains(g, "jetstream.newBoundedStore") {
			count++
		}
	}
	return count
}

// T1 — the same batch_id delivered twice reaches the wrapped handler once, and both
// deliveries return nil so both messages ack (spec AC1, AC2; D1, D12).
func TestDuplicateBatchIDDelegatesOnceAndAcksBoth(t *testing.T) {
	d, next := guard(t, DedupeConfig{})
	b := dedupeBatch("batch-1", testContainer, testGeneration, 0, 4)

	deliver(t, d, b, nil, "the first delivery")
	deliver(t, d, b, nil, "the redelivery")

	if next.n() != 1 {
		t.Errorf("wrapped handler called %d times, want exactly 1", next.n())
	}
	if d.SeenLen() != 1 || d.MarkLen() != 1 {
		t.Errorf("SeenLen %d, MarkLen %d; want 1 and 1", d.SeenLen(), d.MarkLen())
	}
}

// T2 — a handler error is returned unchanged and records nothing, so the redelivery is
// reprocessed rather than suppressed. The inverse is silent data loss: the batch would be
// acked by a guard that had recorded a batch nobody processed (spec AC2; D12).
func TestHandlerErrorRecordsNothingAndIsReturnedUnchanged(t *testing.T) {
	d, next := guard(t, DedupeConfig{})
	refused := errors.New("downstream refused the batch")
	next.fail(refused)
	b := dedupeBatch("batch-failed", testContainer, testGeneration, 0, 4)

	err := d.Handle(context.Background(), subjects.Telemetry{}, b, &natsjs.MsgMetadata{})
	if !errors.Is(err, refused) || err.Error() != refused.Error() {
		t.Fatalf("Handle returned %v, want %v unwrapped", err, refused)
	}
	if d.SeenLen() != 0 || d.MarkLen() != 0 {
		t.Fatalf("after the failure SeenLen %d, MarkLen %d; want both 0", d.SeenLen(), d.MarkLen())
	}

	next.succeed()
	deliver(t, d, b, nil, "the redelivery after the failure")
	if next.n() != 2 {
		t.Errorf("wrapped handler called %d times, want 2: the failure then the redelivery", next.n())
	}
	deliver(t, d, b, nil, "the second redelivery")
	if next.n() != 2 {
		t.Errorf("wrapped handler called %d times, want the recorded batch suppressed after success", next.n())
	}
}

// T3 — the high-water rule: suppress at or below the mark for the stored generation, accept
// above it, treat 0 as a sequence and never as a sentinel, and accept a partial overlap whole
// rather than filtering it (spec AC3; D2).
func TestHighWaterMarkComparison(t *testing.T) {
	d, next := guard(t, DedupeConfig{})

	// The first sighting is at last_sequence 0: presence is the map's ok, so 0 is accepted.
	deliver(t, d, dedupeBatch("b-0", testContainer, testGeneration, 0, 0), nil, "the first batch at sequence 0")
	if next.n() != 1 {
		t.Fatalf("wrapped handler called %d times for the first batch, want 1", next.n())
	}
	deliver(t, d, dedupeBatch("b-1", testContainer, testGeneration, 1, 9), nil, "sequences 1..9")

	for _, row := range []struct {
		name         string
		first, last  uint64
		wantDelegate bool
		wantMark     uint64
	}{
		{"below the mark", 2, 5, false, 9},
		{"equal to the mark", 5, 9, false, 9},
		{"above the mark", 10, 12, true, 12},
		{"a partial overlap is accepted whole", 11, 20, true, 20},
		{"at sequence 0 again, below the mark", 0, 0, false, 20},
	} {
		before := next.n()
		id := fmt.Sprintf("b-%d-%d", row.first, row.last)
		deliver(t, d, dedupeBatch(id, testContainer, testGeneration, row.first, row.last), nil, row.name)
		delegated := next.n() > before
		if delegated != row.wantDelegate {
			t.Errorf("%s: delegated %t, want %t", row.name, delegated, row.wantDelegate)
		}
		// The mark is only observable through behaviour: the next sequence above it is accepted.
		probe := dedupeBatch("probe-"+id, testContainer, testGeneration, row.wantMark, row.wantMark)
		before = next.n()
		deliver(t, d, probe, nil, row.name+" (mark probe)")
		if next.n() != before {
			t.Errorf("%s: a batch at last_sequence %d was delegated, want the mark to be %d",
				row.name, row.wantMark, row.wantMark)
		}
	}
}

// T4 — a different stream_generation is a reset: the batch is accepted from sequence 0 and
// replaces the mark, and the pair still holds exactly one entry (spec AC3, AC4; D3, D4).
func TestNewGenerationResetsTheMark(t *testing.T) {
	d, next := guard(t, DedupeConfig{})
	deliver(t, d, dedupeBatch("b-old", testContainer, testGeneration, 0, 99), nil, "generation one")

	const nextGeneration = "ff00112233445566778899aabbccddee"
	deliver(t, d, dedupeBatch("b-new", testContainer, nextGeneration, 0, 0), nil, "generation two at sequence 0")
	if next.n() != 2 {
		t.Fatalf("wrapped handler called %d times, want 2: a new generation restarts at 0", next.n())
	}
	if d.MarkLen() != 1 {
		t.Errorf("MarkLen %d, want 1: the generation lives in the value, not the key", d.MarkLen())
	}

	// The replacement is outright: generation two's mark is 0, so sequence 1 is accepted and
	// generation one's mark of 99 is gone.
	deliver(t, d, dedupeBatch("b-new-1", testContainer, nextGeneration, 1, 1), nil, "generation two at sequence 1")
	deliver(t, d, dedupeBatch("b-new-0", testContainer, nextGeneration, 0, 0), nil, "generation two back at sequence 0")
	if next.n() != 3 {
		t.Errorf("wrapped handler called %d times, want 3: only the sequence above the new mark", next.n())
	}
	if d.MarkLen() != 1 {
		t.Errorf("MarkLen %d, want 1 after three generations of traffic", d.MarkLen())
	}
}

// T5 — marks are per (host_id, container_id): one container's high-water mark never suppresses
// another's low sequence (spec AC3; D4).
func TestMarksAreIndependentPerContainer(t *testing.T) {
	d, next := guard(t, DedupeConfig{})
	const other = "c0ffee0011223344556677889900aabbccddeeff00112233445566778899aabb"

	deliver(t, d, dedupeBatch("a-high", testContainer, testGeneration, 0, 500), nil, "container A at 500")
	deliver(t, d, dedupeBatch("b-low", other, testGeneration, 0, 1), nil, "container B at 1")
	if next.n() != 2 {
		t.Errorf("wrapped handler called %d times, want 2: B is not suppressed by A's mark", next.n())
	}
	if d.MarkLen() != 2 {
		t.Errorf("MarkLen %d, want 2: one per (host_id, container_id)", d.MarkLen())
	}
}

// T6 — the LRU is bounded by count: over MaxEntries the least recently used id is dropped and
// is delegated again, while a recent id is still suppressed. Every batch carries its own
// generation, so the high-water rule cannot account for either outcome (spec AC4; D5).
func TestSeenStoreEvictsLeastRecentlyUsed(t *testing.T) {
	const maxEntries, extra = 8, 4
	d, next := guard(t, DedupeConfig{MaxEntries: maxEntries})

	gen := func(i int) string { return fmt.Sprintf("%032x", i) }
	id := func(i int) string { return fmt.Sprintf("b-%02d", i) }
	for i := range maxEntries + extra {
		deliver(t, d, dedupeBatch(id(i), testContainer, gen(i), 0, 0), nil, id(i))
		if d.SeenLen() > maxEntries {
			t.Fatalf("after %d ids SeenLen is %d, want at most %d", i+1, d.SeenLen(), maxEntries)
		}
	}
	if d.SeenLen() != maxEntries || d.MarkLen() != 1 {
		t.Fatalf("SeenLen %d, MarkLen %d; want %d and 1", d.SeenLen(), d.MarkLen(), maxEntries)
	}

	before := next.n()
	deliver(t, d, dedupeBatch(id(0), testContainer, gen(0), 0, 0), nil, "the evicted oldest id")
	if next.n() != before+1 {
		t.Errorf("the least recently used id was suppressed, want it evicted and delegated again")
	}
	// Its generation differs from the mark just stored by that redelivery, so only the LRU can
	// suppress this one.
	recent := maxEntries + extra - 2
	before = next.n()
	deliver(t, d, dedupeBatch(id(recent), testContainer, gen(recent), 0, 0), nil, "a recent id")
	if next.n() != before {
		t.Errorf("a recently seen id was delegated again, want it still in the LRU")
	}
}

// T7 — the window is a sliding deadline on an injected clock: an entry untouched for a whole
// window is evicted, and a hit inside the window buys it another one (spec AC4; D5, D14).
func TestWindowEvictsUntouchedEntries(t *testing.T) {
	c := newClock()
	d, next := guard(t, DedupeConfig{Window: testWindow, Now: c.now})
	b := dedupeBatch("b-windowed", testContainer, testGeneration, 0, 3)

	deliver(t, d, b, nil, "the first delivery")
	c.advance(testWindow / 2)
	deliver(t, d, b, nil, "a redelivery inside the window")
	if next.n() != 1 {
		t.Fatalf("wrapped handler called %d times, want 1 while the entry is live", next.n())
	}

	// The hit above slid the deadline, so the entry survives past its original expiry.
	c.advance(testWindow - time.Second)
	deliver(t, d, b, nil, "a redelivery past the original deadline")
	if next.n() != 1 {
		t.Fatalf("wrapped handler called %d times, want the hit to have slid the deadline", next.n())
	}

	c.advance(testWindow + time.Second)
	if d.SeenLen() != 0 || d.MarkLen() != 0 {
		t.Errorf("SeenLen %d, MarkLen %d past the window; want both 0", d.SeenLen(), d.MarkLen())
	}
	deliver(t, d, b, nil, "a redelivery past the window")
	if next.n() != 2 {
		t.Errorf("wrapped handler called %d times, want the expired entry delegated again", next.n())
	}
}

// T8 — the Done when clause: 100,000 distinct batch ids across many containers and generations
// leave both stores inside MaxEntries, with one mark per (host_id, container_id). Asserted
// in-test because the metric catalogue is closed (spec AC1, AC4; D4, D10, D-23).
func TestBoundedUnder100kDistinctBatchIDs(t *testing.T) {
	const (
		deliveries  = 100_000
		maxEntries  = 10_000
		containers  = 37
		generations = 111
	)
	d, _ := guard(t, DedupeConfig{MaxEntries: maxEntries, Window: time.Hour})

	names := make([]string, containers)
	for i := range names {
		names[i] = fmt.Sprintf("%064x", i+1)
	}
	for i := range deliveries {
		b := dedupeBatch(fmt.Sprintf("batch-%06d", i), names[i%containers],
			fmt.Sprintf("%032x", i%generations), uint64(i), uint64(i)) //nolint:gosec // G115: a loop index
		if err := d.Handle(context.Background(), subjects.Telemetry{}, b, &natsjs.MsgMetadata{}); err != nil {
			t.Fatalf("delivery %d: Handle returned %v, want nil", i, err)
		}
	}

	if d.SeenLen() > maxEntries || d.MarkLen() > maxEntries {
		t.Errorf("after %d deliveries SeenLen %d, MarkLen %d; want both at most %d",
			deliveries, d.SeenLen(), d.MarkLen(), maxEntries)
	}
	if d.MarkLen() != containers {
		t.Errorf("MarkLen %d, want exactly %d: one per (host_id, container_id) whatever the generation count",
			d.MarkLen(), containers)
	}
	t.Logf("after %d deliveries: SeenLen %d, MarkLen %d (max_entries %d, %d containers)",
		deliveries, d.SeenLen(), d.MarkLen(), maxEntries, containers)
}

// T9 — the stores are safe under concurrent delivery (run with -race). Recording happens only
// after the wrapped handler succeeds (D12), so simultaneous first deliveries of one batch may
// each be delegated — a duplicate downstream, never a lost batch. What the guard guarantees is
// that it converges: every call returns nil, one entry is left behind, and every delivery from
// then on is suppressed (spec AC2; R6).
func TestConcurrentDeliveriesAreRaceFreeAndConverge(t *testing.T) {
	const workers = 16
	d, next := guard(t, DedupeConfig{MaxEntries: 1024})
	b := dedupeBatch("batch-concurrent", testContainer, testGeneration, 0, 7)

	run := func(what string) {
		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- d.Handle(context.Background(), subjects.Telemetry{}, b, &natsjs.MsgMetadata{})
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Errorf("%s: Handle returned %v, want nil so the message acks", what, err)
			}
		}
	}

	run("the contended first delivery")
	if n := next.n(); n < 1 || n > workers {
		t.Fatalf("wrapped handler called %d times, want between 1 and %d", n, workers)
	}
	if d.SeenLen() != 1 || d.MarkLen() != 1 {
		t.Fatalf("SeenLen %d, MarkLen %d after the contended delivery; want 1 and 1", d.SeenLen(), d.MarkLen())
	}

	settled := next.n()
	run("redeliveries of a recorded batch")
	if next.n() != settled {
		t.Errorf("wrapped handler called %d more times, want a recorded batch suppressed exactly once",
			next.n()-settled)
	}
}

// T10 — the constructor validates its collaborator and both bounds, returning the matching
// sentinel; a valid configuration yields a usable guard that started no goroutine and that
// delegates a nil batch rather than inventing a failure of its own (spec D13, D14; §6.3).
func TestNewDedupeValidation(t *testing.T) {
	ok := func(c DedupeConfig) DedupeConfig {
		if c.Next == nil {
			c.Next = func(context.Context, subjects.Telemetry, *messagingv1.LogBatch, *natsjs.MsgMetadata) error {
				return nil
			}
		}
		return c
	}
	for _, row := range []struct {
		name string
		cfg  DedupeConfig
		want error
	}{
		{"nil next handler", DedupeConfig{MaxEntries: 10, Window: testWindow}, ErrNilNextHandler},
		{"zero max entries", ok(DedupeConfig{Window: testWindow}), ErrInvalidMaxEntries},
		{"negative max entries", ok(DedupeConfig{MaxEntries: -1, Window: testWindow}), ErrInvalidMaxEntries},
		{"max entries above range", ok(DedupeConfig{MaxEntries: MaxDedupeEntries + 1, Window: testWindow}), ErrInvalidMaxEntries},
		{"zero window", ok(DedupeConfig{MaxEntries: 10}), ErrInvalidDedupeWindow},
		{"window below range", ok(DedupeConfig{MaxEntries: 10, Window: MinDedupeWindow - time.Second}), ErrInvalidDedupeWindow},
		{"window above range", ok(DedupeConfig{MaxEntries: 10, Window: MaxDedupeWindow + time.Second}), ErrInvalidDedupeWindow},
	} {
		d, err := NewDedupe(row.cfg)
		if !errors.Is(err, row.want) || d != nil {
			t.Errorf("%s: guard %v, error %v; want nil and %v", row.name, d, err, row.want)
		}
	}

	before := dedupeGoroutines()
	d, next := guard(t, DedupeConfig{MaxEntries: MinDedupeEntries, Window: MinDedupeWindow})
	if d.Handler() == nil || d.SeenLen() != 0 || d.MarkLen() != 0 {
		t.Errorf("a valid guard: Handler %v, SeenLen %d, MarkLen %d; want a handler and two empty stores",
			d.Handler(), d.SeenLen(), d.MarkLen())
	}
	if got := dedupeGoroutines(); got != before {
		t.Errorf("dedupe goroutines %d, want %d: the guard starts nothing and has no Stop", got, before)
	}
	deliver(t, d, nil, nil, "a nil batch")
	if next.n() != 1 {
		t.Errorf("wrapped handler called %d times for a nil batch, want it delegated unchanged", next.n())
	}
}

// T11 — both suppression records carry ids and counts only. No stream or consumer sequence may
// appear: the guard reads no field of MsgMetadata and nothing derived from it may reach a log
// (ARCHITECTURE.md:959-961, :2551; spec AC5, D8).
func TestSuppressionRecordsCarryNoTransportMetadata(t *testing.T) {
	logs := &syncBuffer{}
	d, _ := guard(t, DedupeConfig{Logger: logging.New(logs, slog.LevelDebug)})

	deliver(t, d, dedupeBatch("b-logged", testContainer, testGeneration, 0, 5), nil, "the first delivery")
	deliver(t, d, dedupeBatch("b-logged", testContainer, testGeneration, 0, 5), nil, "the batch_id duplicate")
	deliver(t, d, dedupeBatch("b-other", testContainer, testGeneration, 0, 5), nil, "the sequence duplicate")

	recs := suppressions(t, logs)
	if len(recs) != 2 {
		t.Fatalf("%d suppression records, want 2: one per reason", len(recs))
	}
	banned := []string{"stream_seq", "consumer_seq", "sequence_stream", "sequence_consumer",
		"num_delivered", "data", "entries", "payload"}
	for i, rec := range recs {
		for _, key := range []string{"reason", logging.KeyHostID, logging.KeyBatchID, logging.KeyContainerID,
			logging.KeyStreamGeneration, "entry_count", "last_sequence"} {
			if _, ok := rec[key]; !ok {
				t.Errorf("record %d: %q missing from %v", i, key, rec)
			}
		}
		for key := range rec {
			for _, bad := range banned {
				if strings.Contains(strings.ToLower(key), bad) {
					t.Errorf("record %d: field %q carries transport metadata or log content", i, key)
				}
			}
		}
	}
	if recs[0]["reason"] != "batch_id" || recs[1]["reason"] != "sequence" {
		t.Errorf("reasons %v and %v, want batch_id then sequence", recs[0]["reason"], recs[1]["reason"])
	}
	if _, ok := recs[1]["high_water"]; !ok {
		t.Errorf("the sequence record %v carries no high_water", recs[1])
	}
}

// The per-host cases (spec L1-M2-B11 §10): testHost is the quiet host, noisyHost misbehaves.
const (
	noisyHost = "host_02"
	freshHost = "host_03"
)

// batchFrom is dedupeBatch with its payload host set, as Match leaves it.
func batchFrom(host, id, container string, first, last uint64) *messagingv1.LogBatch {
	b := dedupeBatch(id, container, testGeneration, first, last)
	b.HostId = host
	return b
}

// deliverFrom runs one batch through the guard as if its verified subject named host.
func deliverFrom(t *testing.T, d *Dedupe, host string, b *messagingv1.LogBatch) {
	t.Helper()
	if err := d.Handle(context.Background(), subjects.Telemetry{HostID: host}, b, &natsjs.MsgMetadata{}); err != nil {
		t.Fatalf("Handle from %s: %v", host, err)
	}
}

// L1-M2-B11 T1 — a host delivering more distinct ids and containers than the bound evicts only
// its own entries: the quiet host's batch_id and mark still suppress, and each partition stays
// within N. The pre-B11 global store fails this (spec L1-M2-B11 AC1, AC2; invariant 9).
func TestDedupeNoisyHostCannotEvictAnother(t *testing.T) {
	d, next := guard(t, DedupeConfig{MaxEntries: 4})
	deliverFrom(t, d, testHost, batchFrom(testHost, "a", testContainer, 0, 7))
	containers := []string{testContainer, "c2", "c3", "c4", "c5", "c6"}
	for i := range uint64(7) {
		deliverFrom(t, d, noisyHost, batchFrom(noisyHost, fmt.Sprintf("noisy-%d", i), containers[i%6], 10*i, 10*i+9))
	}
	if next.n() != 8 {
		t.Fatalf("%d delegations, want 8: the noisy host's ids are all new", next.n())
	}

	deliverFrom(t, d, testHost, batchFrom(testHost, "a", testContainer, 0, 7))
	deliverFrom(t, d, testHost, batchFrom(testHost, "a-new", testContainer, 3, 5))
	if next.n() != 8 {
		t.Errorf("%d delegations, want the quiet host's batch_id and mark to still suppress", next.n())
	}
	if s, m := d.HostSeenLen(noisyHost), d.HostMarkLen(noisyHost); s != 4 || m != 4 {
		t.Errorf("noisy host holds %d ids and %d marks, want each store at its bound 4", s, m)
	}
	if s, m := d.HostSeenLen(testHost), d.HostMarkLen(testHost); s != 1 || m != 1 {
		t.Errorf("quiet host holds %d ids and %d marks, want 1 and 1", s, m)
	}
}

// L1-M2-B11 T2 — every key is host-scoped: the same batch_id or the same (container, generation,
// sequence) under two hosts is never cross-suppressed, and the partition is chosen by the
// verified src, never by the payload's host (spec L1-M2-B11 AC2, D8; invariant 8).
func TestDedupeKeysAreHostScoped(t *testing.T) {
	type step struct {
		src       string
		b         *messagingv1.LogBatch
		delegated bool
	}
	for _, row := range []struct {
		name  string
		steps []step
	}{
		{"same_batch_id", []step{
			{testHost, batchFrom(testHost, "x", testContainer, 0, 0), true},
			{noisyHost, batchFrom(noisyHost, "x", "c2", 0, 0), true},
			{testHost, batchFrom(testHost, "x", testContainer, 0, 0), false},
			{noisyHost, batchFrom(noisyHost, "x", "c2", 0, 0), false},
		}},
		{"same_container_generation_sequence", []step{
			{testHost, batchFrom(testHost, "p", testContainer, 0, 5), true},
			{noisyHost, batchFrom(noisyHost, "q", testContainer, 0, 5), true},
			{noisyHost, batchFrom(noisyHost, "q2", testContainer, 0, 5), false},
		}},
		{"partition_from_src_not_payload", []step{
			{noisyHost, batchFrom(testHost, "r", testContainer, 0, 0), true},
			{testHost, batchFrom(testHost, "r", testContainer, 0, 0), true},
		}},
	} {
		d, next := guard(t, DedupeConfig{})
		for i, s := range row.steps {
			before := next.n()
			deliverFrom(t, d, s.src, s.b)
			if got := next.n() > before; got != s.delegated {
				t.Errorf("%s step %d (src %s, batch %s): delegated %v, want %v", row.name, i+1, s.src, s.b.GetBatchId(), got, s.delegated)
			}
		}
	}
}

// L1-M2-B11 T5 — concurrent hosts converge: a concurrent first touch of a new host yields one
// partition that keeps every write, and a host flooding the guard from many goroutines neither
// grows past N nor disturbs another host's convergence. The runtime's map-misuse detector backs
// this without -race (spec L1-M2-B11 AC4, D7, D15).
func TestDedupeConcurrentHostsConverge(t *testing.T) {
	ctx := context.Background()
	t.Run("first_touch_yields_one_partition", func(t *testing.T) {
		d, _ := guard(t, DedupeConfig{MaxEntries: 64})
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range uint64(32) {
			wg.Go(func() {
				<-start
				b := batchFrom(freshHost, fmt.Sprintf("fresh-%d", i), fmt.Sprintf("c%02d", i), i, i)
				if err := d.Handle(ctx, subjects.Telemetry{HostID: freshHost}, b, nil); err != nil {
					t.Errorf("Handle: %v", err)
				}
			})
		}
		close(start)
		wg.Wait()
		if s, m := d.HostSeenLen(freshHost), d.HostMarkLen(freshHost); s != 32 || m != 32 {
			t.Errorf("%s holds %d ids and %d marks after 32 concurrent first touches, want 32 and 32", freshHost, s, m)
		}
	})
	t.Run("flood_beside_redelivery", func(t *testing.T) {
		const n = 64
		d, next := guard(t, DedupeConfig{MaxEntries: n})
		quiet := batchFrom(testHost, "q", testContainer, 0, 3)
		var wg sync.WaitGroup
		for g := range uint64(32) {
			wg.Go(func() {
				for i := range uint64(32) {
					src, b := testHost, quiet
					if g%2 == 1 {
						src, b = noisyHost, batchFrom(noisyHost, fmt.Sprintf("n-%d-%d", g, i), fmt.Sprintf("c%02d", i), i, i)
					}
					if err := d.Handle(ctx, subjects.Telemetry{HostID: src}, b, nil); err != nil {
						t.Errorf("Handle from %s: %v", src, err)
					}
				}
			})
		}
		wg.Wait()
		before := next.n()
		deliverFrom(t, d, testHost, quiet)
		if next.n() != before || d.HostSeenLen(testHost) != 1 || d.HostMarkLen(testHost) != 1 {
			t.Errorf("quiet host: %d ids, %d marks, delegated again %v; want one of each and the redelivery suppressed",
				d.HostSeenLen(testHost), d.HostMarkLen(testHost), next.n() != before)
		}
		if s, m := d.HostSeenLen(noisyHost), d.HostMarkLen(noisyHost); s > n || m > n {
			t.Errorf("noisy host holds %d ids and %d marks, want each at most %d", s, m, n)
		}
	})
}

// L1-M2-B11 T6 — a goroutine holding one host's partition lock never blocks another host's
// delivery, in either guard: nothing on the path is shared across hosts (spec L1-M2-B11 AC4, D7;
// L1_DESIGN.md:74). It must not run in a synctest bubble, where a mutex wait is not durable
// (spec §7 F5); the 10 s bound only fails a hang, and the passing path returns at once.
func TestHeldPartitionDoesNotBlockOtherHosts(t *testing.T) {
	ctx := context.Background()
	src := subjects.Telemetry{HostID: testHost}
	logs, _ := guard(t, DedupeConfig{})
	events, _ := eventGuard(t, 64, testWindow, nil, "")
	for _, row := range []struct {
		name    string
		held    []*sync.Mutex
		deliver func() error
	}{
		{"logs", []*sync.Mutex{&logs.seen.of(noisyHost).mu, &logs.marks.of(noisyHost).mu}, func() error {
			return logs.Handle(ctx, src, batchFrom(testHost, "b", testContainer, 0, 0), nil)
		}},
		{"events", []*sync.Mutex{&events.seen.of(noisyHost).mu}, func() error {
			return errors.Join(events.HandleEvent(ctx, src, dockerEvent("evt-1", "start"), nil),
				events.HandleStatus(ctx, src, streamState("st-1", messagingv1.StreamState_STREAM_STATE_CONNECTED), nil))
		}},
	} {
		for _, mu := range row.held {
			mu.Lock()
			t.Cleanup(mu.Unlock)
		}
		done := make(chan error, 1)
		go func() { done <- row.deliver() }()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s: %s's delivery = %v, want nil", row.name, testHost, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: %s's delivery blocked while %s's partition was held", row.name, testHost, noisyHost)
		}
	}
}

// L1-M3-B14 T6 — the host reload's release: RetainHosts drops a removed host's partitions and
// leaves the kept host's, and a message handled after the drop (admitted before the flip, window
// b) recreates the partition, which the next RetainHosts drops again (spec L1-M3-B14 AC4, AC6, D6).
func TestDedupeRetainHosts(t *testing.T) {
	ctx := context.Background()
	keep := func(id string) bool { return id != noisyHost }
	for _, row := range []struct {
		name    string
		guard   func(t *testing.T) (deliver func(host, id string), retain func() int, lens func(host string) [2]int)
		dropped int // partitions per removed host: seen+marks for logs, seen for events
	}{
		{"logs", func(t *testing.T) (func(string, string), func() int, func(string) [2]int) {
			d, _ := guard(t, DedupeConfig{})
			return func(host, id string) { deliverFrom(t, d, host, batchFrom(host, id, testContainer, 0, 0)) },
				func() int { return d.RetainHosts(keep) },
				func(host string) [2]int { return [2]int{d.HostSeenLen(host), d.HostMarkLen(host)} }
		}, 2},
		{"events", func(t *testing.T) (func(string, string), func() int, func(string) [2]int) {
			d, _ := eventGuard(t, 100, time.Minute, nil, "")
			return func(host, id string) {
					if err := d.HandleEvent(ctx, subjects.Telemetry{HostID: host}, dockerEvent(id, "die"), nil); err != nil {
						t.Fatalf("HandleEvent from %s: %v", host, err)
					}
				},
				func() int { return d.RetainHosts(keep) },
				func(host string) [2]int { return [2]int{d.HostSeenLen(host), 0} }
		}, 1},
	} {
		t.Run(row.name, func(t *testing.T) {
			deliver, retain, lens := row.guard(t)
			deliver(testHost, "a")
			deliver(noisyHost, "x")
			kept := lens(testHost)
			if n := retain(); n != row.dropped || lens(noisyHost) != [2]int{} || lens(testHost) != kept {
				t.Errorf("RetainHosts = %d, removed host %v, kept host %v; want %d, empty and %v",
					n, lens(noisyHost), lens(testHost), row.dropped, kept)
			}
			deliver(noisyHost, "late")
			if lens(noisyHost)[0] != 1 {
				t.Fatalf("a message after the drop left %v, want its partition recreated", lens(noisyHost))
			}
			if n := retain(); n != row.dropped || lens(noisyHost) != [2]int{} {
				t.Errorf("the next RetainHosts = %d leaving %v, want %d and empty", n, lens(noisyHost), row.dropped)
			}
		})
	}
}
