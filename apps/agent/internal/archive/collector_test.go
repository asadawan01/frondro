package archive

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
)

// Every collector case runs in a testing/synctest bubble against docker.Fake with one
// FakeArchiveLog per container, so the real reader, keyer and limiter run on a fake clock and a
// leaked goroutine fails the bubble. "Every line" is want(): what A06's keyer yields from the log
// read whole, so the reference is the daemon model, never the collector's own output.

const testHost = "host_01"

const (
	stdout = messagingv1.LogEntry_STREAM_STDOUT
	stderr = messagingv1.LogEntry_STREAM_STDERR

	running = messagingv1.ContainerState_CONTAINER_STATE_RUNNING
	exited  = messagingv1.ContainerState_CONTAINER_STATE_EXITED
)

func cid(n int) string { return fmt.Sprintf("%064x", n) }

func meta(id string) *messagingv1.ArchiveContainer {
	return &messagingv1.ArchiveContainer{Name: "c-" + id[60:], Image: "busybox:1", ComposeProject: "p"}
}

// ctr is one container in a harness: listed (in the startup list) or only known to the daemon.
type ctr struct {
	id     string
	state  messagingv1.ContainerState
	log    *docker.FakeArchiveLog
	listed bool
	noMeta bool // absent from ArchiveMeta: every open is ErrContainerNotFound
}

func listedCtr(id string, st messagingv1.ContainerState, log *docker.FakeArchiveLog) ctr {
	return ctr{id: id, state: st, log: log, listed: true}
}

type attempt struct {
	at    time.Time
	batch *messagingv1.ArchiveLogBatch
	id    string
	err   error
}

// fakeTransport records every publish attempt and scripts the outcomes; ReadState returns
// stateErrs in turn, then state (nil = 404).
type fakeTransport struct {
	mu        sync.Mutex
	attempts  []attempt
	fail      func(n int, b *messagingv1.ArchiveLogBatch) error // n is 1-based over all attempts
	stateErrs []error
	foreign   int // the first foreign replies: a document for another host
	state     *messagingv1.ArchiveState
	stateAt   []time.Time
}

func (f *fakeTransport) Publish(ctx context.Context, b *messagingv1.ArchiveLogBatch, msgID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var err error
	if f.fail != nil {
		err = f.fail(len(f.attempts)+1, b)
	}
	f.attempts = append(f.attempts, attempt{at: time.Now(), batch: proto.Clone(b).(*messagingv1.ArchiveLogBatch), id: msgID, err: err})
	return err
}

func (f *fakeTransport) ReadState(ctx context.Context) (*messagingv1.ArchiveState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stateAt = append(f.stateAt, time.Now())
	if len(f.stateErrs) > 0 {
		err := f.stateErrs[0]
		f.stateErrs = f.stateErrs[1:]
		return nil, err
	}
	if f.foreign > 0 {
		f.foreign--
		return &messagingv1.ArchiveState{SchemaVersion: 1, HostId: "other"}, nil
	}
	return f.state, nil
}

func (f *fakeTransport) snapshot() []attempt {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]attempt(nil), f.attempts...)
}

type byStream [2][]*messagingv1.ArchiveLogEntry // stdout, stderr

func streamIndex(st messagingv1.LogEntry_Stream) int {
	if st == stderr {
		return 1
	}
	return 0
}

// archived is every acknowledged entry per container, in publish order.
func (f *fakeTransport) archived() map[string]byStream {
	out := map[string]byStream{}
	for _, a := range f.snapshot() {
		if a.err != nil {
			continue
		}
		got := out[a.batch.GetContainerId()]
		for _, e := range a.batch.GetEntries() {
			i := streamIndex(e.GetStream())
			got[i] = append(got[i], e)
		}
		out[a.batch.GetContainerId()] = got
	}
	return out
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type openRec struct {
	id     string
	since  int64
	follow bool
	at     time.Time
}

type harness struct {
	t      *testing.T
	fake   *docker.Fake
	logs   map[string]*docker.FakeArchiveLog
	tr     *fakeTransport
	m      *metrics.Agent
	col    *Collector
	events *io.PipeWriter
	out    *syncBuffer

	mu      sync.Mutex
	opens   []openRec
	sources map[string]io.ReadCloser // the newest body per container
}

// newHarness builds and starts a collector; tune adjusts the config (cap 8, concurrency 2 and
// the 64 MB rate otherwise, so nothing is throttled unless a case asks).
func newHarness(t *testing.T, tr *fakeTransport, tune func(*Config), ctrs ...ctr) *harness {
	t.Helper()
	evR, evW := io.Pipe()
	h := &harness{
		t: t, logs: map[string]*docker.FakeArchiveLog{}, tr: tr, m: metrics.NewAgent(), events: evW,
		out: &syncBuffer{}, sources: map[string]io.ReadCloser{},
	}
	h.fake = &docker.Fake{
		ArchiveMeta: map[string]*messagingv1.ArchiveContainer{},
		EventSource: func() io.ReadCloser { return evR },
		ArchiveSourceFor: func(id string, since int64, follow bool) io.ReadCloser {
			src := h.logs[id].Source(since, follow)
			h.mu.Lock()
			defer h.mu.Unlock()
			h.opens = append(h.opens, openRec{id: id, since: since, follow: follow, at: time.Now()})
			h.sources[id] = src
			return src
		},
	}
	for _, c := range ctrs {
		h.logs[c.id] = c.log
		if !c.noMeta {
			h.fake.ArchiveMeta[c.id] = meta(c.id)
		}
		if c.listed {
			h.fake.Containers = append(h.fake.Containers, &messagingv1.ContainerDetail{
				Container: &messagingv1.ContainerSummary{ContainerId: c.id, State: c.state}})
		}
	}
	cfg := Config{
		HostID: testHost, Engine: h.fake, Transport: tr, Metrics: h.m,
		MaxContainers: 8, BackfillConcurrency: 2, BackfillRate: 64 << 20,
		Logger: slog.New(slog.NewJSONHandler(h.out, nil)),
	}
	if tune != nil {
		tune(&cfg)
	}
	col, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.col = col
	if err := col.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = col.Close(); _ = evW.Close() })
	synctest.Wait()
	return h
}

// event writes one Docker event stamped with the bubble's clock and returns that timeNano.
func (h *harness) event(action, id string) int64 {
	h.t.Helper()
	ns := time.Now().UnixNano()
	if _, err := fmt.Fprintf(h.events, `{"Type":"container","Action":%q,"Actor":{"ID":%q},"time":%d,"timeNano":%d}`+"\n",
		action, id, ns/int64(time.Second), ns); err != nil {
		h.t.Fatalf("writing the %s event: %v", action, err)
	}
	synctest.Wait()
	return ns
}

func (h *harness) openLog() []openRec {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]openRec(nil), h.opens...)
}

func (h *harness) opensOf(id string) []openRec {
	var out []openRec
	for _, o := range h.openLog() {
		if o.id == id {
			out = append(out, o)
		}
	}
	return out
}

// breakSource fails id's newest body mid-read, as a daemon connection dropping would.
func (h *harness) breakSource(id string) {
	h.mu.Lock()
	src := h.sources[id]
	h.mu.Unlock()
	_ = src.Close()
	synctest.Wait()
}

// checkGauges asserts the four archive_containers series equal Counters() (AC6).
func (h *harness) checkGauges(want [4]int) {
	h.t.Helper()
	c := h.col.Counters()
	got := [4]int{c.Following, c.Backfilling, c.Drained, c.OverCap}
	g := h.m.ArchiveContainers
	series := [4]int{int(g.With(stateFollowing).Value()), int(g.With(stateBackfilling).Value()),
		int(g.With(stateDrained).Value()), int(g.With(stateOverCap).Value())}
	if got != want || series != got {
		h.t.Errorf("following/backfilling/drained/over_cap: Counters %v, series %v, want %v", got, series, want)
	}
}

// elapse advances the bubble's clock by d and lets every goroutine woken by it settle.
func elapse(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// want is every key A06's keyer yields from log read whole from nil cursors.
func want(t *testing.T, log *docker.FakeArchiveLog) byStream {
	t.Helper()
	id := cid(0xfeed)
	f := &docker.Fake{ArchiveMeta: map[string]*messagingv1.ArchiveContainer{id: {}},
		ArchiveSourceFor: func(_ string, since int64, follow bool) io.ReadCloser { return log.Source(since, follow) }}
	s, err := f.DrainArchiveLogs(context.Background(), docker.ArchiveReadOptions{ContainerID: id})
	if err != nil {
		t.Fatalf("reference drain: %v", err)
	}
	defer func() { _ = s.Close() }()
	var out byStream
	for e := range s.Entries() {
		i := streamIndex(e.GetStream())
		out[i] = append(out[i], e)
	}
	if err := s.Err(); err != nil {
		t.Fatalf("reference drain ended with %v", err)
	}
	return out
}

// after keeps the entries strictly above cur (nil cur: every entry at or above floor).
func after(es []*messagingv1.ArchiveLogEntry, cur *messagingv1.ArchiveState_Cursor, floor int64) []*messagingv1.ArchiveLogEntry {
	var out []*messagingv1.ArchiveLogEntry
	for _, e := range es {
		ts, ord := e.GetTimestampUnixNano(), e.GetOrdinal()
		if (cur == nil && ts >= floor) || (cur != nil && (ts > cur.GetTimestampUnixNano() ||
			(ts == cur.GetTimestampUnixNano() && ord > cur.GetOrdinal()))) {
			out = append(out, e)
		}
	}
	return out
}

func sameEntries(t *testing.T, what string, got, want byStream) {
	t.Helper()
	for i, name := range []string{"stdout", "stderr"} {
		if len(got[i]) != len(want[i]) {
			t.Errorf("%s %s: %d entries archived, want %d", what, name, len(got[i]), len(want[i]))
			continue
		}
		for j := range want[i] {
			if !proto.Equal(got[i][j], want[i][j]) {
				t.Errorf("%s %s entry %d: archived %v, want %v", what, name, j, keyOf(got[i][j]), keyOf(want[i][j]))
				break
			}
		}
	}
}

func keyOf(e *messagingv1.ArchiveLogEntry) string {
	return fmt.Sprintf("(%d,%d,%d bytes)", e.GetTimestampUnixNano(), e.GetOrdinal(), len(e.GetData()))
}

// checkBatches asserts AC4 on every attempt: the envelope, the bounds, the id, and per-stream
// keys strictly increasing across the acknowledged batches of each container. An attempt with no
// entries is a removal marker (A08 D2: a time, no metadata), and nothing follows an acked one.
func checkBatches(t *testing.T, h *harness) {
	t.Helper()
	type last struct {
		ts   int64
		ord  uint32
		seen bool
	}
	keys := map[string]*[2]last{}
	marked := map[string]bool{}
	for _, a := range h.tr.snapshot() {
		b := a.batch
		id := b.GetContainerId()
		if a.id != msgID(b) {
			t.Errorf("attempt carries Nats-Msg-Id %s, want msgID(batch) %s", a.id, msgID(b))
		}
		if marked[id] {
			t.Errorf("container %s: an attempt after its acknowledged removal marker", id[60:])
		}
		n := len(b.GetEntries())
		if n == 0 {
			if b.GetSchemaVersion() != 1 || b.GetHostId() != testHost || b.GetContainer() != nil || b.GetRemovedUnixNano() <= 0 {
				t.Errorf("marker for %s: schema %d host %q container %v removed %d; want 1, %s, none and a time",
					id[60:], b.GetSchemaVersion(), b.GetHostId(), b.GetContainer(), b.GetRemovedUnixNano(), testHost)
			}
			marked[id] = marked[id] || a.err == nil
			continue
		}
		if b.GetSchemaVersion() != 1 || b.GetHostId() != testHost || !proto.Equal(b.GetContainer(), meta(id)) || b.GetRemovedUnixNano() != 0 {
			t.Errorf("batch for %s: schema %d host %q container %v removed %d, want 1, %s, its ArchiveMeta and 0",
				id[60:], b.GetSchemaVersion(), b.GetHostId(), b.GetContainer(), b.GetRemovedUnixNano(), testHost)
		}
		if n > MaxBatchEntries || (n > 1 && proto.Size(b) > MaxBatchBytes) {
			t.Errorf("batch for %s: %d entries, %d bytes; want 1..%d entries within %d bytes, or one entry",
				id[60:], n, proto.Size(b), MaxBatchEntries, MaxBatchBytes)
		}
		if a.err != nil {
			continue
		}
		if keys[id] == nil {
			keys[id] = &[2]last{}
		}
		for _, e := range b.GetEntries() {
			l := &keys[id][streamIndex(e.GetStream())]
			ts, ord := e.GetTimestampUnixNano(), e.GetOrdinal()
			if l.seen && (ts < l.ts || (ts == l.ts && ord <= l.ord)) {
				t.Errorf("container %s: key %s after (%d,%d): keys must strictly increase", id[60:], keyOf(e), l.ts, l.ord)
			}
			*l = last{ts, ord, true}
		}
	}
}

// markersOf runs checkBatches and returns each container's acknowledged removal-marker time;
// Counters().Markers must count the same markers.
func markersOf(t *testing.T, h *harness) map[string]int64 {
	t.Helper()
	checkBatches(t, h)
	out := map[string]int64{}
	for _, a := range h.tr.snapshot() {
		if a.err == nil && len(a.batch.GetEntries()) == 0 {
			out[a.batch.GetContainerId()] = a.batch.GetRemovedUnixNano()
		}
	}
	if got := h.col.Counters().Markers; got != uint64(len(out)) {
		t.Errorf("Counters().Markers = %d, want the %d acknowledged", got, len(out))
	}
	return out
}

func line(n int, size int) []byte {
	b := []byte(fmt.Sprintf("line %06d ", n))
	for len(b) < size {
		b = append(b, byte('a'+len(b)%26))
	}
	return b[:max(size, 0)]
}

// fill appends n lines to l from ts, 1 ms apart, every third on stderr when both.
func fill(l *docker.FakeArchiveLog, ts int64, n, size int, both bool) int64 {
	for i := range n {
		st := stdout
		if both && i%3 == 2 {
			st = stderr
		}
		l.Append(st, ts, line(i, size))
		ts += int64(time.Millisecond)
	}
	return ts
}

// T1 — every line of a running, a stopped and a TTY container is archived exactly once, in order,
// in valid batches with the D17 id; the lines and bytes metrics equal the totals (AC1, AC4).
func TestCollectorArchivesEveryLineInOrder(t *testing.T) {
	rows := []struct {
		name    string
		tty     bool
		state   messagingv1.ContainerState
		running bool
	}{
		{"running_both_streams_split_and_ties", false, running, true},
		{"stopped_drain_only", false, exited, false},
		{"tty_running", true, running, true},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				id := cid(1)
				log := docker.NewFakeArchiveLog(r.tty, r.running)
				ts := fill(log, time.Now().Add(-time.Hour).UnixNano(), 40, 80, !r.tty)
				log.Append(stdout, ts, line(1000, 2*docker.MaxArchivePieceBytes+100)) // three pieces
				for i := range 3 {                                                    // a tie group: ordinals 0, 1, 2
					log.Append(stdout, ts+int64(time.Millisecond), line(2000+i, 20))
				}
				h := newHarness(t, &fakeTransport{}, nil, listedCtr(id, r.state, log))
				if r.running {
					fill(log, time.Now().UnixNano(), 30, 60, !r.tty) // followed live
				}
				elapse(2 * time.Second)

				ref := want(t, log)
				sameEntries(t, r.name, h.tr.archived()[id], ref)
				checkBatches(t, h)
				var lines, data uint64
				for _, es := range ref {
					for _, e := range es {
						lines++
						data += uint64(len(e.GetData()))
					}
				}
				if got := h.m.ArchiveLinesPublishedTotal.Value(); got != lines {
					t.Errorf("archive_lines_published_total = %d, want %d", got, lines)
				}
				if got := h.m.ArchiveBytesPublishedTotal.Value(); got != data {
					t.Errorf("archive_bytes_published_total = %d, want %d", got, data)
				}
			})
		})
	}
}

// T2 — the batch limits: 500 entries, the byte estimate, a maximal piece alone, the 1 s delay
// from the first entry, and nothing for an idle log (AC4, AC5; D7, D12).
func TestBatchFlushLimits(t *testing.T) {
	rows := []struct {
		name   string
		append func(l *docker.FakeArchiveLog)
		check  func(t *testing.T, as []attempt)
	}{
		{"501_short_lines_at_once", func(l *docker.FakeArchiveLog) { fill(l, time.Now().UnixNano(), 501, 10, false) },
			func(t *testing.T, as []attempt) {
				if len(as) != 2 || len(as[0].batch.GetEntries()) != 500 || len(as[1].batch.GetEntries()) != 1 {
					t.Fatalf("%d batches, want [500, 1]", len(as))
				}
				if d := as[1].at.Sub(as[0].at); d != MaxBatchDelay {
					t.Errorf("the 501st line went out %v after the 500, want exactly %v", d, MaxBatchDelay)
				}
			}},
		{"300_lines_of_1KiB", func(l *docker.FakeArchiveLog) { fill(l, time.Now().UnixNano(), 300, 1<<10, true) },
			func(t *testing.T, as []attempt) {
				if len(as) < 2 {
					t.Errorf("300 KiB of lines went out in %d batch, want the %d-byte cut to split it", len(as), MaxBatchBytes)
				}
				for _, a := range as {
					if n := proto.Size(a.batch); n > MaxBatchBytes {
						t.Errorf("a batch of %d entries encodes to %d bytes, over %d", len(a.batch.GetEntries()), n, MaxBatchBytes)
					}
				}
			}},
		{"maximal_piece_then_short", func(l *docker.FakeArchiveLog) {
			ts := time.Now().UnixNano()
			l.Append(stdout, ts, line(1, docker.MaxArchivePieceBytes))
			l.Append(stdout, ts+1, line(2, 10))
		}, func(t *testing.T, as []attempt) {
			if len(as) != 2 || len(as[0].batch.GetEntries()) != 1 || len(as[0].batch.GetEntries()[0].GetData()) != docker.MaxArchivePieceBytes {
				t.Errorf("%d batches; want the %d-byte piece alone, then the short line", len(as), docker.MaxArchivePieceBytes)
			}
		}},
		{"idle_log", func(*docker.FakeArchiveLog) {}, func(t *testing.T, as []attempt) {
			if len(as) != 0 {
				t.Errorf("an idle log published %d batches, want none", len(as))
			}
		}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := docker.NewFakeArchiveLog(false, true)
				h := newHarness(t, &fakeTransport{}, nil, listedCtr(cid(1), running, log))
				r.append(log)
				synctest.Wait()
				elapse(10 * time.Second)
				r.check(t, h.tr.snapshot())
				checkBatches(t, h)
			})
		})
	}
}

// T3 — the Nats-Msg-Id is a pure function of the identity and the per-stream key span (AC4; D17).
func TestMsgIDIsDeterministic(t *testing.T) {
	entry := func(st messagingv1.LogEntry_Stream, ts int64, ord uint32) *messagingv1.ArchiveLogEntry {
		return &messagingv1.ArchiveLogEntry{TimestampUnixNano: ts, Stream: st, Ordinal: ord, Data: []byte("x")}
	}
	base := &messagingv1.ArchiveLogBatch{SchemaVersion: 1, HostId: testHost, ContainerId: cid(1), Entries: []*messagingv1.ArchiveLogEntry{
		entry(stdout, 10, 0), entry(stderr, 11, 0), entry(stdout, 12, 1), entry(stderr, 13, 0),
	}}
	edit := func(f func(b *messagingv1.ArchiveLogBatch)) *messagingv1.ArchiveLogBatch {
		b := proto.Clone(base).(*messagingv1.ArchiveLogBatch)
		f(b)
		return b
	}
	same := edit(func(b *messagingv1.ArchiveLogBatch) { b.Entries[0].Data = []byte("other bytes, same key") })
	if msgID(same) != msgID(base) || msgID(proto.Clone(base).(*messagingv1.ArchiveLogBatch)) != msgID(base) {
		t.Error("a clone, or the same keys with other data, changed the id: a retry would not dedupe")
	}
	rows := map[string]*messagingv1.ArchiveLogBatch{
		"stdout_first_key": edit(func(b *messagingv1.ArchiveLogBatch) { b.Entries[0].Ordinal = 1 }),
		"stdout_last_key":  edit(func(b *messagingv1.ArchiveLogBatch) { b.Entries[2].TimestampUnixNano = 14 }),
		"stderr_first_key": edit(func(b *messagingv1.ArchiveLogBatch) { b.Entries[1].TimestampUnixNano = 9 }),
		"stderr_last_key":  edit(func(b *messagingv1.ArchiveLogBatch) { b.Entries[3].Ordinal = 2 }),
		"count": edit(func(b *messagingv1.ArchiveLogBatch) {
			b.Entries = append(b.Entries[:2], entry(stdout, 11, 9), b.Entries[2], b.Entries[3])
		}),
		"container": edit(func(b *messagingv1.ArchiveLogBatch) { b.ContainerId = cid(2) }),
		"host":      edit(func(b *messagingv1.ArchiveLogBatch) { b.HostId = "host_02" }),
	}
	for name, b := range rows {
		if msgID(b) == msgID(base) {
			t.Errorf("%s changed and the id did not", name)
		}
	}
	onlyOut := &messagingv1.ArchiveLogBatch{HostId: testHost, ContainerId: cid(1), Entries: []*messagingv1.ArchiveLogEntry{entry(stdout, 10, 0)}}
	onlyErr := &messagingv1.ArchiveLogBatch{HostId: testHost, ContainerId: cid(1), Entries: []*messagingv1.ArchiveLogEntry{entry(stderr, 10, 0)}}
	if msgID(onlyOut) == msgID(onlyErr) {
		t.Error("a stdout-only and a stderr-only batch at the same key share an id")
	}
	if len(msgID(base)) != 64 { // the domain's shape is no-subject-literals' to check (invariant 4)
		t.Errorf("id %q, want 64 hex characters", msgID(base))
	}

	// A08 D3: a removal marker's id is its container's alone, whatever its time, and never a batch's.
	mark := func(id string, at int64) *messagingv1.ArchiveLogBatch {
		return &messagingv1.ArchiveLogBatch{SchemaVersion: 1, HostId: testHost, ContainerId: id, RemovedUnixNano: at}
	}
	m := msgID(mark(cid(1), 1))
	if _, err := hex.DecodeString(m); err != nil || len(m) != 64 || msgID(mark(cid(1), 2)) != m ||
		m == msgID(base) || m == msgID(mark(cid(2), 1)) {
		t.Errorf("marker id %q: want 64 hex, shared by cid(1)'s markers, unlike cid(2)'s and any batch's", m)
	}
}

// T4 (card 1) — a full stream pauses reading, which resumes with no gap: batch 2 is refused seven
// times, every attempt carries the same bytes and id at 1, 2, 4, 8, 16, 30 and 30 s, the Docker
// read stops for the whole pause, and every line is archived once afterwards (AC4, AC5).
func TestFullStreamPausesReadingAndResumesWithNoGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errRefused := errors.New("stand-in: archive stream refused the batch (10077)")
		var ids []string
		tr := &fakeTransport{}
		tr.fail = func(_ int, b *messagingv1.ArchiveLogBatch) error {
			id := msgID(b)
			if len(ids) == 0 || ids[len(ids)-1] != id {
				ids = append(ids, id)
			}
			if len(ids) == 2 {
				refused := 0
				for _, a := range tr.attempts {
					if a.id == id {
						refused++
					}
				}
				if refused < 7 {
					return fmt.Errorf("wrapped: %w", errRefused)
				}
			}
			return nil
		}
		id := cid(1)
		log := docker.NewFakeArchiveLog(false, true)
		fill(log, time.Now().Add(-time.Minute).UnixNano(), 10, 40, true)
		h := newHarness(t, tr, nil, listedCtr(id, running, log))
		if n := len(tr.snapshot()); n != 1 {
			t.Fatalf("%d batches after the initial drain, want 1", n)
		}
		h.col.mu.Lock()
		cur := h.col.entries[id].cursors
		h.col.mu.Unlock()

		// 520 lines at once: the 500-entry cut flushes batch 2 while the reader is still full.
		fill(log, time.Now().UnixNano(), 520, 40, true)
		synctest.Wait()
		served := log.Served()
		for n := 0; len(tr.snapshot()) < 9 && n < 200; n++ {
			log.Append(stdout, time.Now().UnixNano(), line(5000+n, 40)) // the container keeps writing
			elapse(time.Second)
			if attempts := len(tr.snapshot()); attempts < 9 && log.Served() != served {
				t.Fatalf("Served() moved from %d to %d during the pause: the Docker read did not stop", served, log.Served())
			}
			h.col.mu.Lock()
			moved := h.col.entries[id].cursors != cur
			h.col.mu.Unlock()
			if len(tr.snapshot()) < 9 && moved {
				t.Fatal("the cursor moved while batch 2 was unacknowledged")
			}
		}
		elapse(5 * time.Second)

		as := tr.snapshot()
		var second []attempt
		for _, a := range as {
			if a.id == ids[1] {
				second = append(second, a)
			}
		}
		if len(second) != 8 {
			t.Fatalf("batch 2 was attempted %d times, want 8", len(second))
		}
		gaps := []time.Duration{1, 2, 4, 8, 16, 30, 30}
		for i := 1; i < len(second); i++ {
			if !proto.Equal(second[i].batch, second[0].batch) {
				t.Errorf("attempt %d of batch 2 carries other bytes", i+1)
			}
			if d := second[i].at.Sub(second[i-1].at); d != gaps[i-1]*time.Second {
				t.Errorf("attempt %d came %v after the one before, want %v", i+1, d, gaps[i-1]*time.Second)
			}
		}
		if c := h.col.Counters(); c.PublishRetries != 7 || c.BackpressureSeconds != 91 ||
			h.m.ArchivePublishRetriesTotal.Value() != 7 || h.m.ArchiveBackpressureSecondsTotal.Value() != 91 {
			t.Errorf("retries %d / %d, backpressure %d / %d s; want 7 and 91", c.PublishRetries,
				h.m.ArchivePublishRetriesTotal.Value(), c.BackpressureSeconds, h.m.ArchiveBackpressureSecondsTotal.Value())
		}
		sameEntries(t, "after the pause", tr.archived()[id], want(t, log))
		checkBatches(t, h)
	})
}

// T5 (card 2, unit) — reads open from the state record's cursors; no record or a 404 reads from
// the max-age floor or the first line; a failing or foreign state read is retried at +0, 1, 3 s
// and no Docker read starts before it succeeds (AC3; D5, D20).
func TestResumeFromState(t *testing.T) {
	type rowT struct {
		name      string
		record    func(ref byStream) *messagingv1.ArchiveState_ContainerRecord
		noDoc     bool
		maxAge    time.Duration
		stateErrs int
		foreign   int
		readsAt   []time.Duration
	}
	cursor := func(e *messagingv1.ArchiveLogEntry) *messagingv1.ArchiveState_Cursor {
		return &messagingv1.ArchiveState_Cursor{TimestampUnixNano: e.GetTimestampUnixNano(), Ordinal: e.GetOrdinal()}
	}
	rows := []rowT{
		{name: "both_cursors", record: func(ref byStream) *messagingv1.ArchiveState_ContainerRecord {
			return &messagingv1.ArchiveState_ContainerRecord{Stdout: cursor(ref[0][20]), Stderr: cursor(ref[1][3])}
		}},
		{name: "stdout_only", record: func(ref byStream) *messagingv1.ArchiveState_ContainerRecord {
			return &messagingv1.ArchiveState_ContainerRecord{Stdout: cursor(ref[0][len(ref[0])-2])}
		}},
		{name: "no_record"},
		{name: "no_record_max_age_1h", maxAge: time.Hour},
		{name: "404", noDoc: true},
		{name: "state_fails_twice", stateErrs: 2, readsAt: []time.Duration{0, time.Second, 3 * time.Second}},
		{name: "foreign_host_once", foreign: 1, readsAt: []time.Duration{0, time.Second}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				id := cid(1)
				start := time.Now()
				log := docker.NewFakeArchiveLog(false, false)
				ts := start.Add(-3 * time.Hour)
				for i := range 60 { // every 3 minutes over three hours, both streams, with a tie
					st := stdout
					if i%4 == 3 {
						st = stderr
					}
					log.Append(st, ts.UnixNano(), line(i, 30))
					if i%10 != 9 {
						ts = ts.Add(3 * time.Minute)
					}
				}
				ref := want(t, log)
				tr := &fakeTransport{foreign: r.foreign}
				for range r.stateErrs {
					tr.stateErrs = append(tr.stateErrs, errors.New("stand-in: no responders"))
				}
				var rec *messagingv1.ArchiveState_ContainerRecord
				if !r.noDoc {
					tr.state = &messagingv1.ArchiveState{SchemaVersion: 1, HostId: testHost}
					if r.record != nil {
						rec = r.record(ref)
						rec.ContainerId = id
						tr.state.Containers = append(tr.state.Containers, rec,
							&messagingv1.ArchiveState_ContainerRecord{ContainerId: cid(99)}) // unlisted, unmarked: one startup marker
					}
				}
				h := newHarness(t, tr, func(c *Config) { c.BackfillMaxAge = r.maxAge }, listedCtr(id, exited, log))
				elapse(10 * time.Second)

				var floor int64
				if r.maxAge > 0 {
					floor = start.Add(-r.maxAge).UnixNano()
				}
				exp := byStream{after(ref[0], rec.GetStdout(), floor), after(ref[1], rec.GetStderr(), floor)}
				sameEntries(t, r.name, tr.archived()[id], exp)

				opens := h.opensOf(id)
				if len(opens) != 1 || opens[0].follow {
					t.Fatalf("%d opens, want one drain", len(opens))
				}
				starts := []int64{floor, floor}
				if c := rec.GetStdout(); c != nil {
					starts[0] = c.GetTimestampUnixNano()
				}
				if c := rec.GetStderr(); c != nil {
					starts[1] = c.GetTimestampUnixNano()
				}
				if since := min(starts[0], starts[1]); opens[0].since != since {
					t.Errorf("the daemon was asked since %d, want A06's minimum %d", opens[0].since, since)
				}
				if r.readsAt != nil {
					var at []time.Duration
					for _, a := range tr.stateAt {
						at = append(at, a.Sub(start))
					}
					if fmt.Sprint(at) != fmt.Sprint(r.readsAt) {
						t.Errorf("state reads at %v, want %v", at, r.readsAt)
					}
					if last := tr.stateAt[len(tr.stateAt)-1]; opens[0].at.Before(last) {
						t.Errorf("a Docker read opened at %v, before the state read succeeded at %v", opens[0].at, last)
					}
				}
			})
		})
	}
}

// T6 (card 3) — over the cap: running containers are admitted first, the rest wait as over_cap
// with no read, and a freed slot admits the next running one — including a stopped one that
// started while it waited — before the stopped ones, in order (AC2; D9).
func TestCapAndOverCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c, d, e := cid(0xa), cid(0xb), cid(0xc), cid(0xd), cid(0xe)
		logs := map[string]*docker.FakeArchiveLog{}
		var ctrs []ctr
		for _, id := range []string{a, b, c, d, e} {
			isRunning := id == c || id == d || id == e
			logs[id] = docker.NewFakeArchiveLog(false, isRunning)
			fill(logs[id], time.Now().Add(-time.Hour).UnixNano(), 30, 40, true)
			st := exited
			if isRunning {
				st = running
			}
			ctrs = append(ctrs, listedCtr(id, st, logs[id]))
		}
		h := newHarness(t, &fakeTransport{}, func(cfg *Config) { cfg.MaxContainers = 2 }, ctrs...)
		h.checkGauges([4]int{2, 0, 0, 3})
		order := func() []string {
			var out []string
			seen := map[string]bool{}
			for _, o := range h.openLog() {
				if !seen[o.id] {
					seen[o.id] = true
					out = append(out, o.id[60:])
				}
			}
			return out
		}
		if got := fmt.Sprint(order()); got != fmt.Sprint([]string{c[60:], d[60:]}) && got != fmt.Sprint([]string{d[60:], c[60:]}) {
			t.Fatalf("opened %v first, want only the running c and d", got)
		}
		for _, id := range []string{a, b, e} {
			if f, dr := logs[id].Opens(); f+dr != 0 {
				t.Errorf("over-cap container %s was read", id[60:])
			}
		}

		logs[b].Start()
		h.event(actionStart, b) // b, listed stopped and waiting, now runs: it goes ahead of a
		h.event(actionDie, c)   // c's follow ends: drained, and the slot goes to e (running, first in)
		logs[c].Stop()
		synctest.Wait()
		h.checkGauges([4]int{2, 0, 1, 2})
		h.event(actionDie, d) // then b, running, before a, stopped
		logs[d].Stop()
		synctest.Wait()
		h.checkGauges([4]int{2, 0, 2, 1})
		h.event(actionDie, b) // then a, drained in turn
		logs[b].Stop()
		elapse(time.Second)
		h.checkGauges([4]int{1, 0, 4, 0})
		if got, wantOrder := fmt.Sprint(order()[2:]), fmt.Sprint([]string{e[60:], b[60:], a[60:]}); got != wantOrder {
			t.Errorf("admitted %v after c and d, want %v", got, wantOrder)
		}
		for id, l := range logs {
			sameEntries(t, id[60:], h.tr.archived()[id], want(t, l))
		}
		checkBatches(t, h)
	})
}

// T7 — lifecycle: a start of a drained or unknown container follows with no token while a backlog
// holds it; a replayed start opens nothing; a failed follow reopens after 1 s from the cursor; a
// follow that hits EOF while marked running reopens after reopenDelay, then drains on die (AC2; D8).
func TestLifecycleEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backlog, f := cid(0xb), cid(0xf)
		big := docker.NewFakeArchiveLog(false, false)
		fill(big, time.Now().Add(-time.Hour).UnixNano(), 4096, 1<<10, false) // 4 MiB at 256 KiB/s
		fl := docker.NewFakeArchiveLog(false, true)
		fill(fl, time.Now().Add(-time.Minute).UnixNano(), 5, 40, true)
		h := newHarness(t, &fakeTransport{}, func(cfg *Config) { cfg.BackfillConcurrency, cfg.BackfillRate = 1, 256<<10 },
			listedCtr(backlog, exited, big), ctr{id: f, log: fl})

		h.event(actionStart, f) // unknown: follows from its first line, no token
		elapse(MaxBatchDelay)
		if _, drains := fl.Opens(); drains != 0 || len(h.tr.archived()[f][0]) == 0 {
			t.Fatalf("the unknown container drained %d times or published nothing; want a token-free follow", drains)
		}
		h.checkGauges([4]int{1, 1, 0, 0})

		h.event(actionDie, f)
		fl.Stop()
		synctest.Wait()
		h.checkGauges([4]int{0, 1, 1, 0})
		fl.Start()
		fill(fl, time.Now().UnixNano(), 5, 40, true)
		h.event(actionStart, f) // drained → follows from the in-memory cursor, no token
		h.event(actionStart, f) // a replay opens nothing
		elapse(MaxBatchDelay)
		follows, drains := fl.Opens()
		if follows != 2 || drains != 0 {
			t.Errorf("after die and start (and a replay): %d follows, %d drains; want 2 and 0", follows, drains)
		}

		h.breakSource(f) // the follow fails while running: reopened after 1 s from the cursor
		broke := time.Now()
		elapse(retryMin)
		opens := h.opensOf(f)
		if len(opens) != 3 || opens[2].at.Sub(broke) != retryMin {
			t.Errorf("%d opens; want a third %v after the failure", len(opens), retryMin)
		}
		fill(fl, time.Now().UnixNano(), 5, 40, true)
		elapse(MaxBatchDelay)

		// A quick restart: die and start both land before the old follow ends. It still reopens.
		h.event(actionDie, f)
		h.event(actionStart, f)
		fl.Stop()
		synctest.Wait()
		fl.Start()
		fill(fl, time.Now().UnixNano(), 5, 40, true)
		elapse(reopenDelay + MaxBatchDelay)
		if follows, _ := fl.Opens(); follows != 4 {
			t.Errorf("%d follows after a die and a start before EOF, want a fourth", follows)
		}

		fl.Stop() // EOF while still marked running: reopened after reopenDelay, not hot-looped
		synctest.Wait()
		elapse(reopenDelay)
		if follows, _ := fl.Opens(); follows != 5 {
			t.Errorf("%d follows after an EOF while running, want a fifth after %v", follows, reopenDelay)
		}
		h.event(actionDie, f)
		elapse(reopenDelay)
		h.checkGauges([4]int{0, 1, 1, 0})

		elapse(20 * time.Second) // the backlog finishes
		h.checkGauges([4]int{0, 0, 2, 0})
		sameEntries(t, "follower", h.tr.archived()[f], want(t, fl))
		sameEntries(t, "backlog", h.tr.archived()[backlog], want(t, big))
		checkBatches(t, h)
	})
}

// T8 (card 5) — a container destroyed while behind is counted, once, by D8/D9; one destroyed after
// its read ended cleanly is not. Every row frees its slot (AC6). A container with a record or an
// archived line gets one removal marker, behind or not; one with neither gets none (A08 D5).
func TestRemovedBehindIsCounted(t *testing.T) {
	rows := []struct {
		name    string
		want    uint64 // removed behind
		markers int
		run     func(t *testing.T) *harness
	}{
		{"mid_drain", 1, 1, func(t *testing.T) *harness {
			id := cid(1)
			l := docker.NewFakeArchiveLog(false, false)
			fill(l, time.Now().Add(-time.Hour).UnixNano(), 2048, 1<<10, false)
			h := newHarness(t, &fakeTransport{}, func(c *Config) { c.BackfillRate = 256 << 10 }, listedCtr(id, exited, l))
			elapse(2 * time.Second)
			l.Remove()
			h.event(actionDestroy, id)
			elapse(time.Second)
			if n := len(h.tr.archived()[id][0]); n == 0 {
				t.Error("the entries read before the removal were not published")
			}
			return h
		}},
		{"waiting_for_a_token", 1, 0, func(t *testing.T) *harness {
			x, y := cid(1), cid(2)
			lx, ly := docker.NewFakeArchiveLog(false, false), docker.NewFakeArchiveLog(false, false)
			fill(lx, time.Now().Add(-time.Hour).UnixNano(), 2048, 1<<10, false)
			fill(ly, time.Now().Add(-time.Hour).UnixNano(), 2048, 1<<10, false)
			h := newHarness(t, &fakeTransport{}, func(c *Config) { c.BackfillConcurrency, c.BackfillRate = 1, 256<<10 },
				listedCtr(x, exited, lx), listedCtr(y, exited, ly))
			waiting := y
			if _, d := ly.Opens(); d == 1 {
				waiting = x
			}
			h.event(actionDestroy, waiting)
			return h
		}},
		{"drained", 0, 1, func(t *testing.T) *harness {
			id := cid(1)
			l := docker.NewFakeArchiveLog(false, false)
			fill(l, time.Now().Add(-time.Hour).UnixNano(), 10, 40, true)
			h := newHarness(t, &fakeTransport{}, nil, listedCtr(id, exited, l))
			h.event(actionDestroy, id)
			return h
		}},
		{"after_a_clean_follow_eof", 0, 1, func(t *testing.T) *harness {
			id := cid(1)
			l := docker.NewFakeArchiveLog(false, true)
			fill(l, time.Now().Add(-time.Hour).UnixNano(), 10, 40, true)
			h := newHarness(t, &fakeTransport{}, nil, listedCtr(id, running, l))
			l.Stop() // EOF before the die: the worker waits reopenDelay, holding no read
			synctest.Wait()
			h.event(actionDestroy, id)
			return h
		}},
		{"over_cap_with_a_record", 1, 1, overCapRow(true)},
		{"over_cap_without_a_record", 0, 0, overCapRow(false)},
		{"listed_but_gone_with_a_record", 1, 1, func(t *testing.T) *harness {
			id := cid(1)
			tr := &fakeTransport{state: &messagingv1.ArchiveState{SchemaVersion: 1, HostId: testHost,
				Containers: []*messagingv1.ArchiveState_ContainerRecord{{ContainerId: id}}}}
			return newHarness(t, tr, nil, ctr{id: id, state: exited, log: docker.NewFakeArchiveLog(false, false), listed: true, noMeta: true})
		}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := r.run(t)
				elapse(time.Second)
				if got := h.col.Counters().RemovedBehind; got != r.want || h.m.ArchiveContainerRemovedBehindTotal.Value() != r.want {
					t.Errorf("removed behind %d (metric %d), want %d", got, h.m.ArchiveContainerRemovedBehindTotal.Value(), r.want)
				}
				if r.want > 0 && !strings.Contains(h.out.String(), `"msg":"archive container removed behind"`) {
					t.Error("no \"archive container removed behind\" line")
				}
				c := h.col.Counters()
				h.checkGauges([4]int{c.Following, c.Backfilling, c.Drained, c.OverCap})
				h.col.mu.Lock()
				left := len(h.col.entries)
				h.col.mu.Unlock()
				if left != c.Following+c.Backfilling+c.Drained+c.OverCap || c.Following+c.Backfilling > 1 {
					t.Errorf("%d entries left with %+v: the destroyed container still holds a slot", left, c)
				}
				if got := len(markersOf(t, h)); got != r.markers {
					t.Errorf("%d removal markers, want %d", got, r.markers)
				}
			})
		})
	}
}

// overCapRow: cap 1, a running container holds the slot and a stopped one waits, then is destroyed.
func overCapRow(record bool) func(t *testing.T) *harness {
	return func(t *testing.T) *harness {
		y, z := cid(1), cid(2)
		ly, lz := docker.NewFakeArchiveLog(false, true), docker.NewFakeArchiveLog(false, false)
		fill(lz, time.Now().Add(-time.Hour).UnixNano(), 10, 40, true)
		tr := &fakeTransport{state: &messagingv1.ArchiveState{SchemaVersion: 1, HostId: testHost}}
		if record {
			tr.state.Containers = []*messagingv1.ArchiveState_ContainerRecord{{ContainerId: z}}
		}
		h := newHarness(t, tr, func(c *Config) { c.MaxContainers = 1 }, listedCtr(y, running, ly), listedCtr(z, exited, lz))
		h.checkGauges([4]int{1, 0, 0, 1})
		h.event(actionDestroy, z)
		return h
	}
}

// T13 (A08) — a destroyed container, live or while the agent was stopped, gets exactly one removal
// marker on its own subject, after its last acknowledged batch, at the destroy event's time or the
// list time; a refused marker retries like a batch; the queue is bounded (AC1–AC3; D2–D9).
func TestRemovalMarker(t *testing.T) {
	errRefused := errors.New("stand-in: archive stream refused the publish (10077)")
	stopped := func(n int) *docker.FakeArchiveLog {
		l := docker.NewFakeArchiveLog(false, false)
		fill(l, time.Now().Add(-time.Hour).UnixNano(), n, 40, true)
		return l
	}
	unmarked := func(ids ...string) *fakeTransport {
		st := &messagingv1.ArchiveState{SchemaVersion: 1, HostId: testHost}
		for _, id := range ids {
			st.Containers = append(st.Containers, &messagingv1.ArchiveState_ContainerRecord{ContainerId: id})
		}
		return &fakeTransport{state: st}
	}
	rows := []struct {
		name    string
		dropped int
		run     func(t *testing.T) (*harness, map[string]int64) // the markers expected, by container
	}{
		{"after_a_drain", 0, func(t *testing.T) (*harness, map[string]int64) {
			id, l := cid(1), stopped(10)
			h := newHarness(t, &fakeTransport{}, nil, listedCtr(id, exited, l))
			elapse(time.Second)
			at := h.event(actionDestroy, id)
			sameEntries(t, "before the marker", h.tr.archived()[id], want(t, l))
			return h, map[string]int64{id: at}
		}},
		{"during_a_follow", 0, func(t *testing.T) (*harness, map[string]int64) {
			id := cid(1)
			l := docker.NewFakeArchiveLog(false, true)
			fill(l, time.Now().Add(-time.Minute).UnixNano(), 5, 40, true)
			live, refused := time.Now().UnixNano(), 0
			tr := &fakeTransport{fail: func(_ int, b *messagingv1.ArchiveLogBatch) error {
				if es := b.GetEntries(); len(es) > 0 && es[0].GetTimestampUnixNano() >= live && refused < 2 {
					refused++
					return errRefused
				}
				return nil
			}}
			h := newHarness(t, tr, nil, listedCtr(id, running, l))
			fill(l, live, 5, 40, true) // the final batch: refused at +0 and +1 s, acked at +3 s
			l.Stop()
			elapse(1500 * time.Millisecond)
			at := h.event(actionDestroy, id) // the read is still open, its flush retrying
			elapse(5 * time.Second)
			sameEntries(t, "before the marker", tr.archived()[id], want(t, l))
			if c := h.col.Counters(); c.RemovedBehind != 0 || c.PublishRetries != 2 {
				t.Errorf("removed behind %d, retries %d; want 0 and 2", c.RemovedBehind, c.PublishRetries)
			}
			return h, map[string]int64{id: at}
		}},
		{"while_pending", 0, func(t *testing.T) (*harness, map[string]int64) {
			y, z := cid(1), cid(2)
			h := newHarness(t, unmarked(z), func(c *Config) { c.MaxContainers = 1 },
				listedCtr(y, running, docker.NewFakeArchiveLog(false, true)), listedCtr(z, exited, stopped(10)))
			at := h.event(actionDestroy, z)
			if n := len(h.opensOf(z)); n != 0 {
				t.Errorf("the pending container was opened %d times, want never", n)
			}
			return h, map[string]int64{z: at}
		}},
		{"at_start", 0, func(t *testing.T) (*harness, map[string]int64) {
			a, b, c := cid(0xa), cid(0xb), cid(0xc)
			tr := unmarked(a, b, c)
			tr.state.Containers[1].RemovedUnixNano = 42 // already marked: never re-sent
			listed := time.Now().UnixNano()
			h := newHarness(t, tr, nil, ctr{id: a, log: stopped(3)}, ctr{id: b, log: stopped(3)}, listedCtr(c, exited, stopped(10)))
			if n := len(h.opensOf(a)) + len(h.opensOf(b)); n != 0 {
				t.Errorf("the unlisted containers were opened %d times, want never", n)
			}
			return h, map[string]int64{a: listed}
		}},
		{"refused_and_retried", 0, func(t *testing.T) (*harness, map[string]int64) {
			id, refused := cid(1), 0
			tr := &fakeTransport{fail: func(_ int, b *messagingv1.ArchiveLogBatch) error {
				if len(b.GetEntries()) == 0 && refused < 3 {
					refused++
					return errRefused
				}
				return nil
			}}
			h := newHarness(t, tr, nil, listedCtr(id, exited, stopped(10)))
			at := h.event(actionDestroy, id)
			elapse(10 * time.Second)
			var ms []attempt
			for _, a := range tr.snapshot() {
				if len(a.batch.GetEntries()) == 0 {
					ms = append(ms, a)
				}
			}
			if len(ms) != 4 {
				t.Fatalf("the marker was attempted %d times, want 4", len(ms))
			}
			for i := 1; i < len(ms); i++ {
				if !proto.Equal(ms[i].batch, ms[0].batch) || ms[i].id != ms[0].id {
					t.Errorf("attempt %d of the marker carries other bytes or another id", i+1)
				}
				if d := ms[i].at.Sub(ms[i-1].at); d != time.Second<<(i-1) {
					t.Errorf("attempt %d came %v after the one before, want %v", i+1, d, time.Second<<(i-1))
				}
			}
			if c := h.col.Counters(); c.PublishRetries != 3 || h.m.ArchivePublishRetriesTotal.Value() != 3 || c.BackpressureSeconds != 0 {
				t.Errorf("retries %d / %d, backpressure %d s; want 3 and 0", c.PublishRetries,
					h.m.ArchivePublishRetriesTotal.Value(), c.BackpressureSeconds)
			}
			return h, map[string]int64{id: at}
		}},
		{"queue_full", 1, func(t *testing.T) (*harness, map[string]int64) { // D9's negative control
			ids := make([]string, maxPendingMarkers+1)
			for i := range ids {
				ids[i] = cid(0x10000 + i)
			}
			listed := time.Now().UnixNano()
			h := newHarness(t, unmarked(ids...), nil)
			exp := map[string]int64{}
			for _, id := range ids {
				exp[id] = listed
			}
			return h, exp
		}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, exp := r.run(t)
				elapse(time.Second)
				got := markersOf(t, h)
				for id, at := range got {
					if w, ok := exp[id]; !ok || at != w {
						t.Fatalf("container %s: a marker at %d, want %v (expected: %t)", id[60:], at, w, ok)
					}
				}
				drops := strings.Count(h.out.String(), `"msg":"archive removal marker dropped"`)
				dropped := uint64(r.dropped) //nolint:gosec // G115: a row's literal 0 or 1
				if c := h.col.Counters(); len(got) != len(exp)-r.dropped || c.MarkersDropped != dropped || drops != r.dropped {
					t.Errorf("%d markers, %d dropped, %d drop lines; want %d, %d and %d",
						len(got), c.MarkersDropped, drops, len(exp)-r.dropped, r.dropped, r.dropped)
				}
			})
		})
	}
}

// T9 — the backfill throttle: at most BackfillConcurrency drains are open at once and drained
// bytes stay within burst + rate × t, while a follower is never throttled (AC5; D8, D23).
func TestBackfillThrottle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rate = 256 << 10
		var ctrs []ctr
		var drains []string
		logs := map[string]*docker.FakeArchiveLog{}
		for i := range 4 {
			id := cid(i + 1)
			logs[id] = docker.NewFakeArchiveLog(false, false)
			fill(logs[id], time.Now().Add(-time.Hour).UnixNano(), 1024, 1<<10, false) // 1 MiB each
			ctrs = append(ctrs, listedCtr(id, exited, logs[id]))
			drains = append(drains, id)
		}
		follower := cid(9)
		fl := docker.NewFakeArchiveLog(false, true)
		ctrs = append(ctrs, ctr{id: follower, log: fl})
		start := time.Now()
		h := newHarness(t, &fakeTransport{}, func(c *Config) { c.BackfillConcurrency, c.BackfillRate = 2, rate }, ctrs...)
		h.event(actionStart, follower)

		drained := func() int64 {
			var n int64
			got := h.tr.archived()
			for _, id := range drains {
				for _, es := range got[id] {
					for _, e := range es {
						n += int64(len(e.GetData()))
					}
				}
			}
			return n
		}
		peak := 0
		var doneAt time.Duration
		for step := 0; step < 400; step++ {
			if doneAt == 0 && drained() == 4<<20 {
				doneAt = time.Since(start)
			}
			open := 0
			for _, id := range drains {
				now, _ := logs[id].Open()
				open += now
			}
			peak = max(peak, open)
			if limit := int64(rate) + int64(time.Since(start).Seconds()*rate); drained() > limit {
				t.Fatalf("%d drained bytes after %v, over burst + rate × t = %d", drained(), time.Since(start), limit)
			}
			if step%20 == 0 {
				fl.Append(stdout, time.Now().UnixNano(), line(step, 20))
				appended := time.Now()
				elapse(MaxBatchDelay)
				if n := len(h.tr.archived()[follower][0]); n != step/20+1 {
					t.Fatalf("the follower's line appended at %v was not published within %v", appended.Sub(start), MaxBatchDelay)
				}
				continue
			}
			elapse(100 * time.Millisecond)
		}
		if peak == 0 || peak > 2 {
			t.Errorf("peak concurrent drains %d, want 1..2", peak)
		}
		for _, id := range drains {
			sameEntries(t, id[60:], h.tr.archived()[id], want(t, logs[id]))
		}
		if doneAt == 0 {
			t.Fatalf("the four drains never finished: %d of %d bytes", drained(), 4<<20)
		}
		t.Logf("4 MiB drained in %v at %d B/s (burst %d), peak %d drains open", doneAt, rate, rate, peak)
	})
}

// T10 — a backwards step within one read is dropped and counted as archive_out_of_order_total;
// the inclusive-since overlap after a resume is only skipped_total in the counters line (AC6; D4).
func TestOutOfOrderCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := cid(1)
		log := docker.NewFakeArchiveLog(false, false)
		t1 := time.Now().Add(-time.Hour).UnixNano()
		ms := int64(time.Millisecond)
		for _, ts := range []int64{t1, t1 + 2*ms, t1 + 3*ms, t1 + 2*ms + ms/2, t1 + 4*ms} {
			log.Append(stdout, ts, []byte(fmt.Sprint(ts)))
		}
		h := newHarness(t, &fakeTransport{}, nil, listedCtr(id, exited, log))
		got := h.tr.archived()[id][0]
		if h.m.ArchiveOutOfOrderTotal.Value() != 1 || h.col.Counters().OutOfOrder != 1 || len(got) != 4 {
			t.Errorf("out of order %d, %d lines archived; want 1 and 4", h.m.ArchiveOutOfOrderTotal.Value(), len(got))
		}
		for _, e := range got {
			if e.GetTimestampUnixNano() == t1+2*ms+ms/2 {
				t.Error("the line stamped t2.5 after t3 was published")
			}
		}

		tr := &fakeTransport{state: &messagingv1.ArchiveState{SchemaVersion: 1, HostId: testHost,
			Containers: []*messagingv1.ArchiveState_ContainerRecord{{ContainerId: id,
				Stdout: &messagingv1.ArchiveState_Cursor{TimestampUnixNano: t1}}}}}
		resumed := newHarness(t, tr, nil, listedCtr(id, exited, log))
		elapse(countersLogInterval)
		if c := resumed.col.Counters(); c.Skipped != 1 || !strings.Contains(resumed.out.String(), `"skipped_total":1`) {
			t.Errorf("skipped %d after a resume over t1; want 1 in the counters line\n%s", c.Skipped, resumed.out)
		}
	})
}

// T11 — observability and shutdown: the gauges track Counters(); the counters line comes once a
// minute and only on change; no line content reaches a log; Close abandons a pending batch, leaves
// no read open, and is idempotent (AC6; D3, D19).
func TestCountersAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const secret = "SECRET-LINE-CONTENT-7f3a"
		id := cid(1)
		log := docker.NewFakeArchiveLog(false, true)
		log.Append(stdout, time.Now().Add(-time.Minute).UnixNano(), []byte(secret))
		tr := &fakeTransport{fail: func(n int, _ *messagingv1.ArchiveLogBatch) error {
			if n == 1 {
				return errors.New("stand-in: no responders") // a paused line is logged
			}
			return nil
		}}
		h := newHarness(t, tr, nil, listedCtr(id, running, log))
		h.checkGauges([4]int{0, 1, 0, 0})
		elapse(retryMin)
		h.checkGauges([4]int{1, 0, 0, 0})

		lines := func() int { return strings.Count(h.out.String(), `"msg":"archive collector"`) }
		elapse(countersLogInterval)
		if n := lines(); n != 1 {
			t.Errorf("%d counters lines after a minute, want 1", n)
		}
		elapse(countersLogInterval)
		if n := lines(); n != 1 {
			t.Errorf("%d counters lines after an unchanged minute, want still 1", n)
		}
		log.Append(stdout, time.Now().UnixNano(), []byte(secret+" again"))
		elapse(countersLogInterval)
		if n := lines(); n != 2 {
			t.Errorf("%d counters lines after a changed minute, want 2", n)
		}
		if strings.Contains(h.out.String(), secret) {
			t.Errorf("line content reached an operational log:\n%s", h.out)
		}

		log.Append(stdout, time.Now().UnixNano(), []byte("never published"))
		synctest.Wait() // read and batched; the 1 s delay has not fired
		before := len(tr.snapshot())
		if err := h.col.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		elapse(5 * time.Second)
		if n := len(tr.snapshot()); n != before {
			t.Errorf("%d publishes after Close, want none: the pending batch is abandoned", n-before)
		}
		if now, _ := log.Open(); now != 0 {
			t.Errorf("%d sources open after Close, want 0", now)
		}
		closed := make(chan struct{})
		go func() { _ = h.col.Close(); close(closed) }()
		synctest.Wait()
		select {
		case <-closed:
		default:
			t.Error("a second Close did not return at once")
		}
		if err := h.col.Start(t.Context()); err == nil {
			t.Error("Start after Close succeeded")
		}
	})
}

// T12 — New refuses a config it cannot run with, before anything starts (AC7).
func TestNewRejectsInvalidConfig(t *testing.T) {
	valid := Config{HostID: testHost, Engine: &docker.Fake{}, Transport: &fakeTransport{}, Metrics: metrics.NewAgent(),
		MaxContainers: 64, BackfillConcurrency: 2, BackfillRate: 4 << 20}
	if _, err := New(valid); err != nil {
		t.Fatalf("New(valid): %v", err)
	}
	rows := map[string]func(c *Config){
		"empty_host":      func(c *Config) { c.HostID = " " },
		"nil_engine":      func(c *Config) { c.Engine = nil },
		"nil_transport":   func(c *Config) { c.Transport = nil },
		"nil_metrics":     func(c *Config) { c.Metrics = nil },
		"cap_0":           func(c *Config) { c.MaxContainers = 0 },
		"cap_513":         func(c *Config) { c.MaxContainers = 513 },
		"concurrency_0":   func(c *Config) { c.BackfillConcurrency = 0 },
		"concurrency_17":  func(c *Config) { c.BackfillConcurrency = 17 },
		"rate_below":      func(c *Config) { c.BackfillRate = 256<<10 - 1 },
		"rate_above":      func(c *Config) { c.BackfillRate = 64<<20 + 1 },
		"negative_maxage": func(c *Config) { c.BackfillMaxAge = -time.Second },
	}
	for name, edit := range rows {
		cfg := valid
		edit(&cfg)
		if c, err := New(cfg); c != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: New = %v, %v; want nil and ErrInvalidConfig", name, c, err)
		}
	}
}
