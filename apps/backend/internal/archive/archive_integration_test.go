//go:build integration

package archive

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore/logstoretest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The integration store: the pinned VictoriaLogs with a 1 s in-memory flush. The ack rule's wait
// is 6 s, not §11.12's 3 s: on this rig rows 3 s past their 2xx were lost to a kill and 4 s
// survived (docs/issues/archive-durable-wait-too-short.md). A missing Docker or image skips as
// blocked, not passed.

var itStore struct {
	once    sync.Once
	s       *logstoretest.Store
	blocked string
	err     error
}

func TestMain(m *testing.M) {
	code := m.Run()
	if itStore.s != nil {
		itStore.s.Remove()
	}
	os.Exit(code)
}

// docker drives the CLI for logstoretest from a test file (docker-sdk-only Rule C).
func docker(timeout time.Duration, args ...string) (string, error) {
	if _, err := exec.LookPath("docker"); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: a fixed docker argv in a test
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out.String(), nil
}

type realStore struct {
	s *logstoretest.Store
	w logstore.Writer
	r logstore.Reader
	p logstore.Prober
}

func storeFor(t *testing.T) *realStore {
	t.Helper()
	itStore.once.Do(func() {
		itStore.s, itStore.blocked, itStore.err = logstoretest.Start(docker, "b25-archive-it", "-inmemoryDataFlushInterval=1s")
	})
	switch {
	case itStore.blocked != "":
		t.Skip("blocked: " + itStore.blocked)
	case itStore.err != nil:
		t.Fatalf("starting the store: %v", itStore.err)
	}
	cfg, err := logstore.FromEnv(itStore.s.Env(""))
	if err != nil {
		t.Fatal(err)
	}
	rs := &realStore{s: itStore.s}
	if rs.w, err = logstore.NewWriter(cfg); err != nil {
		t.Fatal(err)
	}
	if rs.r, err = logstore.NewReader(cfg); err != nil {
		t.Fatal(err)
	}
	if rs.p, err = logstore.NewProber(cfg); err != nil {
		t.Fatal(err)
	}
	return rs
}

func itConfig() Config {
	return Config{HTTPAddr: "127.0.0.1:0", MaxAckPending: 2048, PullMaxMessages: 256, FlushBytes: 4 << 20,
		AckWait: 12 * time.Second, DurableWait: 6 * time.Second, FlushInterval: 100 * time.Millisecond, StateInterval: 500 * time.Millisecond}
}

func (h *harness) startReal(cfg Config, rs *realStore) *running {
	h.t.Helper()
	r := &running{m: metrics.NewArchiver(), nc: h.archiverConn(nil), log: &logBuf{}}
	a, err := New(cfg, Deps{Conn: r.nc, Writer: rs.w, Reader: rs.r, Store: rs.p, Metrics: r.m,
		Logger: slog.New(slog.NewJSONHandler(r.log, &slog.HandlerOptions{Level: slog.LevelInfo}))})
	if err != nil {
		h.t.Fatal(err)
	}
	if err := a.Start(h.t.Context()); err != nil {
		h.t.Fatal(err)
	}
	r.a = a
	h.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = a.Stop(ctx)
	})
	return r
}

// walk returns one stream's stored keys, ascending, by following After cursors from the start.
func (rs *realStore) walk(t *testing.T, host, container, stream string) []logstore.Entry {
	t.Helper()
	req := logstore.PageRequest{Caller: "it", Scope: logstore.Scope{HostID: host, ContainerID: container}, Limit: 1000,
		Filter: logstore.Filter{Stream: stream}, After: &logstore.Cursor{Key: logstore.Key{Stream: "stderr"}}}
	var all []logstore.Entry
	for pages := 0; pages < 500; pages++ {
		p, err := rs.r.Page(t.Context(), req)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		all = append(all, p.Entries...)
		if p.ReachedEnd {
			return all
		}
		req.After = p.Newer
	}
	t.Fatal("more than 500 pages")
	return nil
}

// publisher publishes continuously for one host's containers, retrying through a NATS outage
// with a Nats-Msg-Id so a retried publish is not a second message.
type published struct {
	mu   sync.Mutex
	keys map[string][]logstore.Key // host/container → stdout keys, in order
	n    int
}

func (h *harness) load(ctx context.Context, hosts []string, containers int, p *published) *sync.WaitGroup {
	var wg sync.WaitGroup
	base := time.Now().Add(-time.Hour).UnixNano()
	for hi, host := range hosts {
		for c := 1; c <= containers; c++ {
			wg.Add(1)
			go func() { //nolint:gosec // G118: each publish has its own short timeout, so a retry outlives the run's cancel
				defer wg.Done()
				id := cid(hi*100 + c)
				subj, _ := subjects.ArchiveLogs(host, id)
				for i := 0; ctx.Err() == nil; i++ {
					es := entries(base+int64(i)*1000, 5, stdout)
					data, _ := proto.Marshal(batch(host, id, es))
					for ctx.Err() == nil {
						pctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
						_, err := h.js.Publish(pctx, subj, data, natsjs.WithMsgID(fmt.Sprintf("%s-%s-%d", host, id, i)))
						cancel()
						if err == nil {
							p.mu.Lock()
							p.keys[host+"/"+id] = append(p.keys[host+"/"+id], keysOf(es)...)
							p.n += len(es)
							p.mu.Unlock()
							break
						}
						time.Sleep(50 * time.Millisecond)
					}
					time.Sleep(15 * time.Millisecond)
				}
			}()
		}
	}
	return &wg
}

// I1 (AC1; the Done-when) — two hosts × three containers publish continuously while the store,
// NATS and the archiver are each killed and restarted. Afterwards every published key is in the
// store exactly once and in order, the last state document is not ahead of the store, and
// nothing was rejected.
func TestKillsUnderLoad(t *testing.T) {
	for _, kill := range []string{"store", "nats", "archiver"} {
		t.Run(kill, func(t *testing.T) {
			rs := storeFor(t)
			h := newHarness(t, nil)
			run := logstoretest.RandomHex(3)
			hosts := []string{"i1_" + kill + "_a_" + run, "i1_" + kill + "_b_" + run}
			d := h.watchDocs()
			runs := []*running{h.startReal(itConfig(), rs)}
			p := &published{keys: map[string][]logstore.Key{}}
			ctx, stop := context.WithTimeout(t.Context(), 16*time.Second)
			defer stop()
			wg := h.load(ctx, hosts, 3, p)
			time.Sleep(10 * time.Second) // some batches are acked by now
			switch kill {
			case "store":
				if err := rs.s.Kill(); err != nil {
					t.Fatal(err)
				}
				time.Sleep(1500 * time.Millisecond)
				if err := rs.s.Restart(); err != nil {
					t.Fatal(err)
				}
			case "nats":
				h.restart(time.Second)
			case "archiver":
				runs[0].crash()
				time.Sleep(500 * time.Millisecond)
				runs = append(runs, h.startReal(itConfig(), rs))
			}
			wg.Wait()
			await(t, 90*time.Second, "the durable to drain", func() bool {
				info := h.consumerInfo()
				return info.NumPending == 0 && info.NumAckPending == 0
			})
			time.Sleep(time.Second) // the last document
			if err := rs.s.ForceFlush(t.Context()); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
			p.mu.Lock()
			defer p.mu.Unlock()
			for key, want := range p.keys {
				host, container, _ := strings.Cut(key, "/")
				var got []logstore.Key
				for _, e := range rs.walk(t, host, container, "stdout") {
					got = append(got, e.Key)
				}
				exactlyOnceInOrder(t, key, got, want)
				newest, ok, err := rs.r.Newest(t.Context(), "it", logstore.Scope{HostID: host, ContainerID: container}, "stdout")
				rec := recordOf(d.last(host), container)
				if err != nil || !ok || rec == nil || keyLess(newest, logstore.Key{TimeUnixNano: rec.GetStdout().GetTimestampUnixNano(), Ord: logstore.OrdOf(rec.GetStdout().GetOrdinal(), 0)}) {
					t.Errorf("%s: the last document's cursor %v is ahead of the store's newest %+v (%v, %v)", key, rec.GetStdout(), newest, ok, err)
				}
			}
			for _, r := range runs {
				var text bytes.Buffer
				_ = r.m.Registry.WriteText(&text)
				for _, line := range strings.Split(text.String(), "\n") {
					if strings.HasPrefix(line, metrics.ArchiveRejectedTotal+"{") {
						t.Errorf("rejected: %s", line)
					}
				}
				if n := r.m.ExpiredUnarchivedTotal.Value(); n != 0 {
					t.Errorf("%d batches counted expired; none expired", n)
				}
			}
			t.Logf("%s: %d entries across %d streams, each stored once in order", kill, p.n, len(p.keys))
		})
	}
}

// I3 (AC5; D10) — a 4-piece line whose pieces 0–1 the store already holds: the archiver sends
// pieces 2–3 only, and the store's pieces rejoin to the line, each once.
func TestPartiallyStoredLineIsCompleted(t *testing.T) {
	rs := storeFor(t)
	h := newHarness(t, nil)
	host := "i3_" + logstoretest.RandomHex(3)
	target, scratch := cid(31), cid(32)
	ts := time.Now().Add(-time.Hour).UnixNano()
	line := "INFO " + strings.Repeat("0123456789abcdef", 60_000) // ~960 KB: 4 pieces
	b := batch(host, target, []*messagingv1.ArchiveLogEntry{{TimestampUnixNano: ts, Stream: stdout, Ordinal: 7, Data: []byte(line)}})
	row := entryRow(host, scratch, b.GetContainer(), b.GetEntries()[0])
	if err := rs.w.Write(t.Context(), []logstore.Row{row}); err != nil {
		t.Fatal(err)
	}
	visible := func(container string, n int) []logstore.Entry {
		var es []logstore.Entry
		await(t, 30*time.Second, fmt.Sprintf("%d pieces of %s", n, container[60:]), func() bool {
			_ = rs.s.ForceFlush(t.Context())
			es = rs.walk(t, host, container, "stdout")
			return len(es) >= n
		})
		return es
	}
	pieces := visible(scratch, 4)
	if len(pieces) != 4 {
		t.Fatalf("the scratch line has %d pieces; want 4", len(pieces))
	}
	prefix := row
	prefix.ContainerID, prefix.Message, prefix.Level = target, pieces[0].Message+pieces[1].Message, loglevel.Of(line)
	if err := rs.w.Write(t.Context(), []logstore.Row{prefix}); err != nil {
		t.Fatal(err)
	}
	stored := visible(target, 2)
	if len(stored) != 2 || stored[1].Key.Sub() != 1 {
		t.Fatalf("the prefix stored as %d pieces; want sub 0 and 1", len(stored))
	}

	r := h.startReal(itConfig(), rs)
	h.send(b)
	await(t, 30*time.Second, "the line acked", func() bool { return h.consumerInfo().NumAckPending == 0 && r.settled(host) == 1 })
	got := visible(target, 4)
	var subs []uint16
	var joined strings.Builder
	for _, e := range got {
		subs = append(subs, e.Key.Sub())
		joined.WriteString(e.Message)
	}
	if !slices.Equal(subs, []uint16{0, 1, 2, 3}) || joined.String() != line {
		t.Errorf("stored subs %v rejoining to %d bytes; want 0-3 each once rejoining to the %d-byte line", subs, joined.Len(), len(line))
	}
}
