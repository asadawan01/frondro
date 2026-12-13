package natsclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/archive"
	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The Done-when legs in process (spec L1-M8-A07 T16, T17): the real collector behind the real
// ArchivePublisher, under the agent's committed grants, against an in-process JetStream that is
// stopped and restarted on the same port and store, or filled, or outlived by a killed agent. They
// live here because natsclient may import internal/archive and not the reverse (spec D16). Real
// sockets mean real time, so these are not synctest cases (spec §7 N6).

const backlogContainer = "c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7c7"

// gate passes publishes through to the real ArchivePublisher and signals once when says yes to the
// lines acknowledged so far, per container. With a release channel it then holds every later publish until release is closed or
// the publish's ctx ends, so a case can stop NATS, or kill the agent, with batches in flight.
type gate struct {
	inner   archive.Transport
	when    func(acks map[string]int) bool
	release chan struct{} // nil: never holds

	mu      sync.Mutex
	acks    map[string]int // acknowledged lines per container
	refused int
	held    bool
	reached chan struct{}
}

func newGate(inner archive.Transport, when func(map[string]int) bool, hold bool) *gate {
	g := &gate{inner: inner, when: when, acks: map[string]int{}, reached: make(chan struct{})}
	if hold {
		g.release = make(chan struct{})
	}
	return g
}

func (g *gate) Publish(ctx context.Context, b *messagingv1.ArchiveLogBatch, msgID string) error {
	g.mu.Lock()
	held := g.held
	g.mu.Unlock()
	if held {
		select {
		case <-g.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	err := g.inner.Publish(ctx, b, msgID)
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case err == nil:
		g.acks[b.GetContainerId()] += len(b.GetEntries())
		if !g.held && g.when(g.acks) {
			g.held = g.release != nil
			close(g.reached)
			g.when = func(map[string]int) bool { return false }
		}
	case errors.Is(err, ErrArchiveRefused):
		g.refused++
	}
	return err
}

func (g *gate) ReadState(ctx context.Context) (*messagingv1.ArchiveState, error) {
	return g.inner.ReadState(ctx)
}

func (g *gate) refusals() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.refused
}

func (g *gate) wait(t *testing.T, within time.Duration, logs *syncBuffer) {
	t.Helper()
	select {
	case <-g.reached:
	case <-time.After(within):
		t.Fatalf("the gate's ack condition was not met within %v\n%s", within, logs)
	}
}

// fixture is the Docker side: a running container written to every 10 ms and a stopped one with a
// 3,000-line backlog, both streams, through docker.Fake and FakeArchiveLog (spec D21).
type fixture struct {
	fake *docker.Fake
	logs map[string]*docker.FakeArchiveLog
	stop func() // stops the writer; idempotent
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	live := docker.NewFakeArchiveLog(false, true)
	backlog := docker.NewFakeArchiveLog(false, false)
	ts := time.Now().Add(-time.Hour).UnixNano()
	for i := range 3000 {
		backlog.Append(streamOf(i), ts+int64(i)*int64(time.Millisecond), outageLine("backlog", i, 400))
	}
	fx := &fixture{logs: map[string]*docker.FakeArchiveLog{testContainer: live, backlogContainer: backlog}}
	fx.fake = &docker.Fake{
		Containers: []*messagingv1.ContainerDetail{
			{Container: &messagingv1.ContainerSummary{ContainerId: testContainer, State: messagingv1.ContainerState_CONTAINER_STATE_RUNNING}},
			{Container: &messagingv1.ContainerSummary{ContainerId: backlogContainer, State: messagingv1.ContainerState_CONTAINER_STATE_EXITED}},
		},
		ArchiveMeta: map[string]*messagingv1.ArchiveContainer{
			testContainer: {Name: "live", Image: "busybox:1"}, backlogContainer: {Name: "backlog", Image: "busybox:1"},
		},
		ArchiveSourceFor: func(id string, since int64, follow bool) io.ReadCloser { return fx.logs[id].Source(since, follow) },
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				live.Append(streamOf(i), time.Now().UnixNano(), outageLine("live", i, 120))
			}
		}
	}()
	fx.stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(fx.stop)
	return fx
}

func streamOf(i int) messagingv1.LogEntry_Stream {
	if i%3 == 2 {
		return messagingv1.LogEntry_STREAM_STDERR
	}
	return messagingv1.LogEntry_STREAM_STDOUT
}

func outageLine(who string, i, size int) []byte {
	b := []byte(fmt.Sprintf("%s %06d ", who, i))
	for len(b) < size {
		b = append(b, byte('a'+len(b)%26))
	}
	return b
}

func newCollector(t *testing.T, fx *fixture, tr archive.Transport, rate int, logs *syncBuffer) (*archive.Collector, *metrics.Agent) {
	t.Helper()
	m := metrics.NewAgent()
	col, err := archive.New(archive.Config{
		HostID: testHost, Engine: fx.fake, Transport: tr, Metrics: m,
		MaxContainers: 4, BackfillConcurrency: 2, BackfillRate: rate, Logger: logging.New(logs, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("archive.New: %v", err)
	}
	if err := col.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = col.Close() })
	return col, m
}

type entries [2][]*messagingv1.ArchiveLogEntry // stdout, stderr

// reference is every key A06's keyer yields from each log read whole from nil cursors.
func (fx *fixture) reference(t *testing.T) map[string]entries {
	t.Helper()
	out := map[string]entries{}
	for id, log := range fx.logs {
		f := &docker.Fake{ArchiveMeta: map[string]*messagingv1.ArchiveContainer{id: {}},
			ArchiveSourceFor: func(_ string, since int64, follow bool) io.ReadCloser { return log.Source(since, follow) }}
		s, err := f.DrainArchiveLogs(context.Background(), docker.ArchiveReadOptions{ContainerID: id})
		if err != nil {
			t.Fatalf("reference drain: %v", err)
		}
		var es entries
		for e := range s.Entries() {
			i := idx(e.GetStream())
			es[i] = append(es[i], e)
		}
		_ = s.Close()
		out[id] = es
	}
	return out
}

func idx(st messagingv1.LogEntry_Stream) int {
	if st == messagingv1.LogEntry_STREAM_STDERR {
		return 1
	}
	return 0
}

// readArchive decodes OBS_ARCHIVE's messages with sequence ≥ from, in order, checking each one's
// subject names its batch's host and container (invariant 8). It returns the next sequence.
func readArchive(t *testing.T, st jetstream.Stream, from uint64) ([]*messagingv1.ArchiveLogBatch, uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	var out []*messagingv1.ArchiveLogBatch
	for seq := max(from, info.State.FirstSeq); seq <= info.State.LastSeq && info.State.Msgs > 0; seq++ {
		raw, err := st.GetMsg(ctx, seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			t.Fatalf("reading seq %d: %v", seq, err)
		}
		var b messagingv1.ArchiveLogBatch
		if err := proto.Unmarshal(raw.Data, &b); err != nil {
			t.Fatalf("seq %d does not decode: %v", seq, err)
		}
		subject, err := subjects.ArchiveLogs(b.GetHostId(), b.GetContainerId())
		if err != nil || subject != raw.Subject || b.GetHostId() != testHost {
			t.Fatalf("seq %d on %q carries host %q container %q", seq, raw.Subject, b.GetHostId(), b.GetContainerId())
		}
		out = append(out, &b)
	}
	return out, max(from, info.State.LastSeq+1)
}

// flatten is every entry per container and stream, in sequence order; dedupe drops each key at or
// below its (container, stream) high-water mark first, which is B25's rule (spec D1).
func flatten(batches []*messagingv1.ArchiveLogBatch, dedupe bool) map[string]entries {
	out := map[string]entries{}
	for _, b := range batches {
		es := out[b.GetContainerId()]
		for _, e := range b.GetEntries() {
			i := idx(e.GetStream())
			if n := len(es[i]); dedupe && n > 0 && !keyAbove(e, es[i][n-1]) {
				continue
			}
			es[i] = append(es[i], e)
		}
		out[b.GetContainerId()] = es
	}
	return out
}

func keyAbove(e, than *messagingv1.ArchiveLogEntry) bool {
	return e.GetTimestampUnixNano() > than.GetTimestampUnixNano() ||
		(e.GetTimestampUnixNano() == than.GetTimestampUnixNano() && e.GetOrdinal() > than.GetOrdinal())
}

// diff is "" when got holds exactly want, entry for entry, in order.
func diff(got, want map[string]entries) string {
	var b strings.Builder
	for id, w := range want {
		for i, name := range []string{"stdout", "stderr"} {
			g := got[id][i]
			if len(g) != len(w[i]) {
				fmt.Fprintf(&b, "%s %s: %d entries, want %d; ", id[:4], name, len(g), len(w[i]))
				continue
			}
			for j := range g {
				if !proto.Equal(g[j], w[i][j]) {
					fmt.Fprintf(&b, "%s %s: entry %d differs; ", id[:4], name, j)
					break
				}
			}
		}
	}
	return b.String()
}

// waitArchived polls OBS_ARCHIVE until it holds want (after dedupe when asked), returning every
// message read; purge, when set, plays the archiver by removing what was read.
func waitArchived(t *testing.T, st jetstream.Stream, fx *fixture, dedupe, purge bool, logs *syncBuffer) []*messagingv1.ArchiveLogBatch {
	t.Helper()
	fx.stop()
	want := fx.reference(t)
	var all []*messagingv1.ArchiveLogBatch
	next := uint64(1)
	var last string
	for deadline := time.Now().Add(90 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		batch, n := readArchive(t, st, next)
		all, next = append(all, batch...), n
		if purge && len(batch) > 0 {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := st.Purge(ctx, jetstream.WithPurgeSequence(next))
			cancel()
			if err != nil {
				t.Fatalf("purging below %d: %v", next, err)
			}
		}
		if last = diff(flatten(all, dedupe), want); last == "" {
			return all
		}
		if time.Now().After(deadline) {
			t.Fatalf("OBS_ARCHIVE never held every line: %s\n%s", last, logs)
		}
	}
}

// L1-M8-A07 T16 (the Done-when, NATS leg) — with NATS stopped and restarted mid-backfill, or with
// OBS_ARCHIVE full until the archiver drains it, the collector pauses its Docker reads (Served is
// constant), retries the same batches, and the stream ends up holding every line of both
// containers exactly once, in order: no repeat, no gap (AC1, AC4, AC5).
func TestArchiveSurvivesNATSOutage(t *testing.T) {
	for _, row := range []string{"nats_restart", "stream_full"} {
		t.Run(row, func(t *testing.T) {
			n := newArchiveNATS(t)
			_, js := n.admin(t)
			size := int64(8 << 20)
			if row == "stream_full" {
				size = 1 << 20 // the backlog alone is 1.2 MB
			}
			st := createArchiveStreams(t, js, size, true)
			logs := &syncBuffer{}
			c := n.agent(t, logs)
			pub, err := NewArchivePublisher(c, testHost)
			if err != nil {
				t.Fatalf("NewArchivePublisher: %v", err)
			}
			fx := newFixture(t)
			midDrain := func(acks map[string]int) bool { return acks[backlogContainer] >= 1500 } // 3 of 6 batches
			g := newGate(pub, midDrain, row == "nats_restart")
			col, m := newCollector(t, fx, g, 64<<20, logs)

			if row == "stream_full" {
				eventually(t, 30*time.Second, "a 10077 refusal", func() bool { return g.refusals() > 0 })
				all := waitArchived(t, st, fx, false, true, logs)
				t.Logf("stream_full: %d batches through a 1 MiB OBS_ARCHIVE, %d refusals, %d retries, %d s of backpressure",
					len(all), g.refusals(), m.ArchivePublishRetriesTotal.Value(), m.ArchiveBackpressureSecondsTotal.Value())
				return
			}

			g.wait(t, 30*time.Second, logs)
			n.stop()
			eventually(t, 5*time.Second, "the agent noticing the outage", func() bool { return !c.Connected() })
			close(g.release)
			eventually(t, 10*time.Second, "a retry during the outage", func() bool { return col.Counters().PublishRetries > 0 })
			time.Sleep(200 * time.Millisecond) // the readers fill their channels and stop
			served := [2]int64{fx.logs[testContainer].Served(), fx.logs[backlogContainer].Served()}
			retries := col.Counters().PublishRetries
			time.Sleep(2500 * time.Millisecond)
			if now := [2]int64{fx.logs[testContainer].Served(), fx.logs[backlogContainer].Served()}; now != served {
				t.Errorf("Served() moved from %v to %v during the outage: the Docker reads did not stop", served, now)
			}
			if got := col.Counters().PublishRetries; got <= retries {
				t.Errorf("publish retries %d, then %d 2.5 s later: want them rising during the outage", retries, got)
			}

			n.start(t) // the same port and store: OBS_ARCHIVE and its dedupe state survive (N1)
			eventually(t, 20*time.Second, "the agent reconnecting", c.Connected)
			_, js = n.admin(t) // the handle taken before the outage belongs to a dropped connection
			if st, err = js.Stream(context.Background(), streamArchive); err != nil {
				t.Fatalf("opening %s after the restart: %v", streamArchive, err)
			}
			all := waitArchived(t, st, fx, false, false, logs)
			t.Logf("nats_restart: %d batches, %d retries, %d s of backpressure, reads paused at %v bytes served",
				len(all), m.ArchivePublishRetriesTotal.Value(), m.ArchiveBackpressureSecondsTotal.Value(), served)
		})
	}
}

// L1-M8-A07 T17 (card 2, the Done-when, agent leg) — an agent killed mid-backfill and started again
// resumes from OBS_ARCHIVE_STATE. With state current nothing repeats; with state lagging, exactly
// the keys in (state cursor, newest held] repeat; after B25's high-water-mark rule the stream holds
// every line once, in order (AC1, AC3; D1).
func TestArchiveResumesAcrossAgentRestart(t *testing.T) {
	for _, row := range []string{"state_current", "state_lagging"} {
		t.Run(row, func(t *testing.T) {
			n := newArchiveNATS(t)
			_, js := n.admin(t)
			st := createArchiveStreams(t, js, 8<<20, true)
			logs := &syncBuffer{}
			c := n.agent(t, logs)
			pub, err := NewArchivePublisher(c, testHost)
			if err != nil {
				t.Fatalf("NewArchivePublisher: %v", err)
			}
			fx := newFixture(t)
			both := func(acks map[string]int) bool { return acks[testContainer] >= 50 && acks[backlogContainer] >= 1 }
			g := newGate(pub, both, true) // held for good: the agent is killed with batches in flight
			first, _ := newCollector(t, fx, g, 256<<10, logs)
			g.wait(t, 30*time.Second, logs)
			_ = first.Close()

			held, _ := readArchive(t, st, 1)
			heldKeys := flatten(held, false)
			if got := len(heldKeys[backlogContainer][0]) + len(heldKeys[backlogContainer][1]); got == 0 || got >= 3000 {
				t.Fatalf("the backlog had %d of 3000 lines archived at the kill: not mid-backfill", got)
			}
			doc := &messagingv1.ArchiveState{SchemaVersion: 1, HostId: testHost}
			cursors := map[string][2]*messagingv1.ArchiveState_Cursor{}
			for id, es := range heldKeys {
				var cur [2]*messagingv1.ArchiveState_Cursor
				for i := range es {
					switch {
					case len(es[i]) == 0:
					case row == "state_current":
						cur[i] = cursorOf(es[i][len(es[i])-1])
					default:
						cur[i] = laggingCursor(t, held, id, i)
					}
				}
				cursors[id] = cur
				doc.Containers = append(doc.Containers, &messagingv1.ArchiveState_ContainerRecord{
					ContainerId: id, Stdout: cur[0], Stderr: cur[1]})
			}
			putState(t, js, testHost, doc)

			second, _ := newCollector(t, fx, pub, 256<<10, logs)
			time.Sleep(time.Second)
			all := waitArchived(t, st, fx, true, false, logs)
			_ = second.Close()

			seen := map[string]int{}
			for id, es := range flatten(all, false) {
				for i := range es {
					for _, e := range es[i] {
						seen[fmt.Sprintf("%s/%d/%d/%d", id[:4], i, e.GetTimestampUnixNano(), e.GetOrdinal())]++
					}
				}
			}
			var repeated []string
			for k, n := range seen {
				if n > 1 {
					repeated = append(repeated, k)
				}
			}
			expected := map[string]bool{}
			for id, es := range heldKeys {
				for i := range es {
					for _, e := range es[i] {
						if cur := cursors[id][i]; cur != nil && keyAbove(e, &messagingv1.ArchiveLogEntry{
							TimestampUnixNano: cur.GetTimestampUnixNano(), Ordinal: cur.GetOrdinal()}) {
							expected[fmt.Sprintf("%s/%d/%d/%d", id[:4], i, e.GetTimestampUnixNano(), e.GetOrdinal())] = true
						}
					}
				}
			}
			mismatch := len(repeated) != len(expected)
			for _, k := range repeated {
				mismatch = mismatch || !expected[k]
			}
			if mismatch {
				t.Errorf("%d keys repeated in the raw stream, want exactly the %d in (state cursor, newest held]",
					len(repeated), len(expected))
			}
			if row == "state_lagging" && len(expected) == 0 {
				t.Error("the lagging state left no overlap to check")
			}
			t.Logf("%s: %d batches held at the kill, %d in all, %d keys repeated", row, len(held), len(all), len(repeated))
		})
	}
}

func cursorOf(e *messagingv1.ArchiveLogEntry) *messagingv1.ArchiveState_Cursor {
	return &messagingv1.ArchiveState_Cursor{TimestampUnixNano: e.GetTimestampUnixNano(), Ordinal: e.GetOrdinal()}
}

// laggingCursor is the state an archiver lagging behind JetStream would write: a key in the first
// half of the held messages, and never a batch's last key for the stream, so a re-read cannot
// rebuild a stored batch byte for byte and be absorbed by the duplicate window (D17).
func laggingCursor(t *testing.T, held []*messagingv1.ArchiveLogBatch, id string, stream int) *messagingv1.ArchiveState_Cursor {
	t.Helper()
	pick := func(list []*messagingv1.ArchiveLogBatch) *messagingv1.ArchiveState_Cursor {
		var cur *messagingv1.ArchiveState_Cursor
		for _, b := range list {
			if b.GetContainerId() != id {
				continue
			}
			var es []*messagingv1.ArchiveLogEntry
			for _, e := range b.GetEntries() {
				if idx(e.GetStream()) == stream {
					es = append(es, e)
				}
			}
			if len(es) >= 2 {
				cur = cursorOf(es[len(es)-2])
			}
		}
		return cur
	}
	if cur := pick(held[:max(1, len(held)/2)]); cur != nil {
		return cur
	}
	if cur := pick(held); cur != nil {
		return cur
	}
	t.Fatalf("fixture: no held batch of %s carries two entries of stream %d", id[:4], stream)
	return nil
}
