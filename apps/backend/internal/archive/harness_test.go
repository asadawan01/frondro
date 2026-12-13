package archive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The unit harness (spec §10): an embedded operator-mode nats-server holding OBS_ARCHIVE and
// KV_OBS_ARCHIVE_STATE as committed, the archiver connected with the committed users.archiver
// grants, an admin publisher, and an in-memory store fake.

const repoRoot = "../../../../"

func cid(n int) string { return fmt.Sprintf("%064x", n) }

// ---- the store fake

type postedLine struct {
	host string
	mk   markKey
	key  logstore.Key
	at   time.Time
}

// fakeStore implements logstore.Writer, Newest and logstore.Prober over an in-memory key set.
// Every row is one piece. It records every line ever posted, to find duplicates.
type fakeStore struct {
	mu       sync.Mutex
	stored   map[string]map[markKey][]postedLine // host → stream → stored lines, post order
	posted   []postedLine
	ops      []string // "write:<host>", "newest:<host>"
	newest   map[string]int
	epoch    int64
	readOnly bool
	down     bool                                      // Write, Newest and Status fail
	probeErr bool                                      // Status fails
	writeErr func(host string) (store bool, err error) // an injected write outcome
	gates    map[string]chan struct{}                  // a shut host's Write waits for its gate
	onWrite  func(host string)                         // called before a write is applied
	pieces   func(r logstore.Row) int                  // nil: one piece per row
	kinds    map[logstore.Key]string                   // gap rows
}

func newFakeStore() *fakeStore {
	return &fakeStore{stored: map[string]map[markKey][]postedLine{}, newest: map[string]int{}, epoch: 1000, gates: map[string]chan struct{}{},
		kinds: map[logstore.Key]string{}}
}

func (f *fakeStore) Write(ctx context.Context, rows []logstore.Row) error {
	if len(rows) == 0 {
		return nil
	}
	host := rows[0].HostID
	f.mu.Lock()
	gate := f.gates[host]
	f.ops = append(f.ops, "write:"+host)
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onWrite != nil {
		f.onWrite(host)
	}
	if f.down {
		return fmt.Errorf("%w: insert: connection refused", logstore.ErrUnavailable)
	}
	store, err := true, error(nil)
	if f.writeErr != nil {
		store, err = f.writeErr(host)
	}
	if store {
		now := time.Now()
		for _, r := range rows {
			n := 1
			if f.pieces != nil {
				n = f.pieces(r)
			}
			for sub := int(r.FromSub); sub < n; sub++ {
				k := logstore.Key{TimeUnixNano: r.TimeUnixNano, Stream: r.Stream, Ord: logstore.OrdOf(r.Ordinal, uint16(sub))} //nolint:gosec // G115: sub < 1000
				l := postedLine{host: r.HostID, mk: markKey{r.ContainerID, r.Stream}, key: k, at: now}
				f.posted = append(f.posted, l)
				if f.stored[r.HostID] == nil {
					f.stored[r.HostID] = map[markKey][]postedLine{}
				}
				f.stored[r.HostID][l.mk] = append(f.stored[r.HostID][l.mk], l)
				if r.Kind != "" {
					f.kinds[k] = r.Kind
				}
			}
		}
	}
	return err
}

func (f *fakeStore) Newest(ctx context.Context, caller string, scope logstore.Scope, stream string) (logstore.Key, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops = append(f.ops, "newest:"+scope.HostID)
	f.newest[scope.HostID+"/"+scope.ContainerID+"/"+stream]++
	if f.down {
		return logstore.Key{}, false, fmt.Errorf("%w: query: connection refused", logstore.ErrUnavailable)
	}
	if caller != "archiver:"+scope.HostID {
		return logstore.Key{}, false, fmt.Errorf("%w: caller %q", logstore.ErrInvalidRequest, caller)
	}
	var best logstore.Key
	ok := false
	for _, l := range f.stored[scope.HostID][markKey{scope.ContainerID, stream}] {
		if !ok || keyLess(best, l.key) {
			best, ok = l.key, true
		}
	}
	return best, ok, nil
}

func (f *fakeStore) Status(context.Context) (logstore.StoreStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down || f.probeErr {
		return logstore.StoreStatus{}, fmt.Errorf("%w: status: connection refused", logstore.ErrUnavailable)
	}
	return logstore.StoreStatus{StartUnix: f.epoch, ReadOnly: f.readOnly}, nil
}

// Page serves the reconcile's After walk over one stream; nothing else is supported.
func (f *fakeStore) Page(_ context.Context, req logstore.PageRequest) (logstore.Page, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops = append(f.ops, "page:"+req.Scope.HostID)
	if f.down {
		return logstore.Page{}, fmt.Errorf("%w: query: connection refused", logstore.ErrUnavailable)
	}
	if req.After == nil || req.Filter.Stream == "" {
		return logstore.Page{}, errors.New("fake: only an After walk of one stream")
	}
	var keys []logstore.Key
	for _, l := range f.stored[req.Scope.HostID][markKey{req.Scope.ContainerID, req.Filter.Stream}] {
		if keyLess(req.After.Key, l.key) || (req.After.TimeUnixNano < l.key.TimeUnixNano) {
			keys = append(keys, l.key)
		}
	}
	slices.SortFunc(keys, func(a, b logstore.Key) int {
		switch {
		case keyLess(a, b):
			return -1
		case keyLess(b, a):
			return 1
		}
		return 0
	})
	p := logstore.Page{ReachedEnd: len(keys) <= req.Limit}
	for _, k := range keys[:min(len(keys), req.Limit)] {
		p.Entries = append(p.Entries, logstore.Entry{Key: k})
	}
	if !p.ReachedEnd {
		p.Newer = &logstore.Cursor{Key: keys[req.Limit-1], ContainerID: req.Scope.ContainerID}
	}
	return p, nil
}

func (f *fakeStore) Histogram(context.Context, logstore.HistogramRequest) (logstore.Histogram, error) {
	return logstore.Histogram{}, errors.New("fake: no Histogram")
}

func (f *fakeStore) Export(context.Context, logstore.ExportRequest, func(logstore.Entry) error) (int, bool, error) {
	return 0, false, errors.New("fake: no Export")
}

// crash is a store restart: a new epoch, and the lines posted in the last lose are gone.
func (f *fakeStore) crash(lose time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.epoch++
	cut := time.Now().Add(-lose)
	for h, byKey := range f.stored {
		for mk, ls := range byKey {
			f.stored[h][mk] = slices.DeleteFunc(ls, func(l postedLine) bool { return l.at.After(cut) })
		}
	}
}

func (f *fakeStore) set(fn func(f *fakeStore)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeStore) shut(host string) {
	f.set(func(f *fakeStore) { f.gates[host] = make(chan struct{}) })
}

func (f *fakeStore) open(host string) {
	f.set(func(f *fakeStore) {
		if g := f.gates[host]; g != nil {
			close(g)
			delete(f.gates, host)
		}
	})
}

// postedKeys is every line ever posted for one stream, in post order.
func (f *fakeStore) postedKeys(host string, mk markKey) []logstore.Key {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []logstore.Key
	for _, l := range f.posted {
		if l.host == host && l.mk == mk {
			out = append(out, l.key)
		}
	}
	return out
}

func (f *fakeStore) postedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.posted)
}

func (f *fakeStore) storedNewest(host string, mk markKey) (logstore.Key, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var best logstore.Key
	ok := false
	for _, l := range f.stored[host][mk] {
		if !ok || keyLess(best, l.key) {
			best, ok = l.key, true
		}
	}
	return best, ok
}

func keyLess(a, b logstore.Key) bool {
	if a.TimeUnixNano != b.TimeUnixNano {
		return a.TimeUnixNano < b.TimeUnixNano
	}
	return a.Ord < b.Ord
}

// ---- NATS

type harness struct {
	t       *testing.T
	opts    *server.Options
	srv     *server.Server
	op      *natstest.Operator
	admin   *nats.Conn
	js      natsjs.JetStream
	grants  natsgrants.Grants
	violate *violations
}

type violations struct {
	mu sync.Mutex
	n  int
}

func (v *violations) count() int { v.mu.Lock(); defer v.mu.Unlock(); return v.n }

// newHarness starts the server and provisions the two committed streams; tweak edits a stream
// definition before it is created.
func newHarness(t *testing.T, tweak func(*natsjs.StreamConfig)) *harness {
	t.Helper()
	h := &harness{t: t, op: natstest.NewOperator(t), opts: natstest.Options(t), violate: &violations{}}
	h.op.Configure(h.opts)
	h.srv = natstest.Start(t, h.opts)
	file, err := natsgrants.Load(repoRoot + natsgrants.Path)
	if err != nil {
		t.Fatal(err)
	}
	h.grants = file.Users["archiver"]
	h.admin = h.connect("admin", nil, "")
	if h.js, err = natsjs.New(h.admin); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"OBS_ARCHIVE", "KV_OBS_ARCHIVE_STATE"} {
		cfg := committedStream(t, name)
		if tweak != nil {
			tweak(&cfg)
		}
		if _, err := h.js.CreateStream(t.Context(), cfg); err != nil {
			t.Fatalf("creating %s: %v", name, err)
		}
	}
	return h
}

func (h *harness) connect(name string, g *natsgrants.Grants, inbox string) *nats.Conn {
	h.t.Helper()
	opts := []nats.Option{nats.UserCredentials(h.op.Creds(h.t, name, g)), nats.MaxReconnects(-1),
		nats.ReconnectWait(50 * time.Millisecond), nats.ReconnectBufSize(-1),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				h.violate.mu.Lock()
				h.violate.n++
				h.violate.mu.Unlock()
			}
		})}
	if inbox != "" {
		opts = append(opts, nats.CustomInboxPrefix(inbox))
	}
	nc, err := nats.Connect(h.srv.ClientURL(), opts...)
	if err != nil {
		h.t.Fatalf("connecting %s: %v", name, err)
	}
	h.t.Cleanup(nc.Close)
	return nc
}

// archiverConn is the archiver's own connection under the committed grants (or g).
func (h *harness) archiverConn(g *natsgrants.Grants) *nats.Conn {
	if g == nil {
		g = &h.grants
	}
	return h.connect("archiver", g, "_INBOX_archiver")
}

// restart stops the server and starts it again on the same port and store directory (gotcha 6).
func (h *harness) restart(down time.Duration) {
	h.t.Helper()
	port := h.srv.Addr().(*net.TCPAddr).Port
	h.srv.Shutdown()
	h.srv.WaitForShutdown()
	time.Sleep(down)
	o := &server.Options{Host: "127.0.0.1", Port: port, NoLog: true, NoSigs: true, JetStream: true, StoreDir: h.opts.StoreDir}
	h.op.Configure(o) // NewServer filled the old options in, so they are not reusable
	h.opts, h.srv = o, natstest.Start(h.t, o)
}

func committedStream(t *testing.T, name string) natsjs.StreamConfig {
	t.Helper()
	raw, err := os.ReadFile(repoRoot + "deploy/nats/streams/" + name + ".json") //nolint:gosec // G304: a committed stream file
	if err != nil {
		t.Fatal(err)
	}
	var d struct {
		Name                 string   `json:"name"`
		Subjects             []string `json:"subjects"`
		Discard              string   `json:"discard"`
		DiscardNewPerSubject bool     `json:"discard_new_per_subject"`
		AllowDirect          bool     `json:"allow_direct"`
		AllowRollup          bool     `json:"allow_rollup_hdrs"`
		DenyDelete           bool     `json:"deny_delete"`
		MaxAge               string   `json:"max_age"`
		MaxBytes             string   `json:"max_bytes"`
		MaxMsgsPerSubject    int64    `json:"max_msgs_per_subject"`
		DuplicateWindow      string   `json:"duplicate_window"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	maxAge, err1 := time.ParseDuration(d.MaxAge)
	dup, err2 := time.ParseDuration(d.DuplicateWindow)
	maxBytes, err3 := logstore.ParseBytes(d.MaxBytes)
	if err := errors.Join(err1, err2, err3); err != nil || d.Discard != "new" {
		t.Fatalf("%s: %v (discard %q)", name, err, d.Discard)
	}
	return natsjs.StreamConfig{Name: d.Name, Subjects: d.Subjects, Storage: natsjs.FileStorage, Retention: natsjs.LimitsPolicy,
		Discard: natsjs.DiscardNew, DiscardNewPerSubject: d.DiscardNewPerSubject, AllowDirect: d.AllowDirect,
		AllowRollup: d.AllowRollup, DenyDelete: d.DenyDelete, MaxAge: maxAge, MaxBytes: maxBytes,
		MaxMsgsPerSubject: d.MaxMsgsPerSubject, Duplicates: dup, Replicas: 1}
}

// ---- batches

// entries builds n stdout lines from (t0, 0) on, one per nanosecond.
func entries(t0 int64, n int, stream messagingv1.LogEntry_Stream) []*messagingv1.ArchiveLogEntry {
	var out []*messagingv1.ArchiveLogEntry
	for i := range n {
		out = append(out, &messagingv1.ArchiveLogEntry{TimestampUnixNano: t0 + int64(i), Stream: stream,
			Data: []byte(fmt.Sprintf("line %d at %d", i, t0+int64(i)))})
	}
	return out
}

func batch(host, container string, es []*messagingv1.ArchiveLogEntry) *messagingv1.ArchiveLogBatch {
	return &messagingv1.ArchiveLogBatch{SchemaVersion: 1, HostId: host, ContainerId: container,
		Container: &messagingv1.ArchiveContainer{Name: "c-" + container[60:], Image: "busybox:1", ComposeProject: "p", ComposeService: "s", ComposeNumber: 1},
		Entries:   es}
}

func marker(host, container string, removed int64) *messagingv1.ArchiveLogBatch {
	return &messagingv1.ArchiveLogBatch{SchemaVersion: 1, HostId: host, ContainerId: container, RemovedUnixNano: removed}
}

// publish sends b on its own subject (subject host and container from b unless overridden).
func (h *harness) publish(subject string, b proto.Message) {
	h.t.Helper()
	data, err := proto.Marshal(b)
	if err != nil {
		h.t.Fatal(err)
	}
	h.publishRaw(subject, data)
}

func (h *harness) publishRaw(subject string, data []byte) {
	h.t.Helper()
	if _, err := h.js.Publish(context.Background(), subject, data); err != nil {
		h.t.Fatalf("publishing: %v", err)
	}
}

func (h *harness) send(b *messagingv1.ArchiveLogBatch) {
	h.t.Helper()
	subj, err := subjects.ArchiveLogs(b.GetHostId(), b.GetContainerId())
	if err != nil {
		h.t.Fatal(err)
	}
	h.publish(subj, b)
}

func (h *harness) consumerInfo() *natsjs.ConsumerInfo {
	h.t.Helper()
	c, err := h.js.Consumer(context.Background(), StreamArchive, ConsumerArchiver)
	if err != nil {
		h.t.Fatal(err)
	}
	info, err := c.Info(context.Background())
	if err != nil {
		h.t.Fatal(err)
	}
	return info
}

// ---- the archiver

func testConfig() Config {
	return Config{HTTPAddr: "127.0.0.1:0", MaxAckPending: 2048, PullMaxMessages: 256, FlushBytes: 4 << 20,
		AckWait: 3 * time.Second, DurableWait: 200 * time.Millisecond, FlushInterval: 50 * time.Millisecond, StateInterval: 100 * time.Millisecond}
}

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) { l.mu.Lock(); defer l.mu.Unlock(); return l.b.Write(p) }
func (l *logBuf) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), s)
}

type running struct {
	a   *Archiver
	m   *metrics.Archiver
	nc  *nats.Conn
	log *logBuf
}

// start builds and starts an archiver on its own connection; cleanup stops it.
func (h *harness) start(cfg Config, store *fakeStore, edit func(a *Archiver)) *running {
	h.t.Helper()
	r := &running{m: metrics.NewArchiver(), nc: h.archiverConn(nil), log: &logBuf{}}
	a, err := New(cfg, Deps{Conn: r.nc, Writer: store, Reader: store, Store: store, Metrics: r.m,
		Logger: slog.New(slog.NewJSONHandler(r.log, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	if err != nil {
		h.t.Fatal(err)
	}
	if edit != nil {
		edit(a)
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

// settled is the host's acked entries: written, or dropped as already stored.
func (r *running) settled(host string) uint64 {
	return r.m.LinesWrittenTotal.With(host).Value() + r.m.DuplicatesDroppedTotal.With(host).Value()
}

// crash abandons the archiver and closes its connection: no drain, no ack.
func (r *running) crash() {
	r.a.abandon()
	r.nc.Close()
}

func await(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", within, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// exactlyOnceInOrder checks a stream's posted keys equal want, each once, ascending.
func exactlyOnceInOrder(t *testing.T, what string, got, want []logstore.Key) {
	t.Helper()
	if !slices.Equal(got, want) {
		dups := 0
		seen := map[logstore.Key]bool{}
		for _, k := range got {
			if seen[k] {
				dups++
			}
			seen[k] = true
		}
		t.Fatalf("%s: %d keys posted (%d duplicates), want %d each once in order", what, len(got), dups, len(want))
	}
}

func keysOf(es []*messagingv1.ArchiveLogEntry) []logstore.Key {
	var out []logstore.Key
	for _, e := range es {
		out = append(out, logstore.Key{TimeUnixNano: e.GetTimestampUnixNano(), Stream: streamName(e.GetStream()), Ord: logstore.OrdOf(e.GetOrdinal(), 0)})
	}
	return out
}

// errUnavailable429 is what the Writer returns for a read-only store's 429 (X15 H4).
var errUnavailable429 = fmt.Errorf("%w: insert: status 429", logstore.ErrUnavailable)
