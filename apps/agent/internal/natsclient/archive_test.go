package natsclient

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/internal/natstest"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The archive transport's fixture: an in-process, TLS-required JetStream server in operator mode,
// the agent minted from the committed agent_template rendered for testHost (so a stray subject is
// a real permissions violation, invariant 7), an unrestricted admin, and OBS_ARCHIVE and
// KV_OBS_ARCHIVE_STATE built from their committed definitions with max_bytes overridden (G1).
// The outage and restart cases restart it on the same port and store.

const (
	streamArchive = "OBS_ARCHIVE"
	streamState   = "KV_OBS_ARCHIVE_STATE"
	archiveAdmin  = "admin"
)

type archiveNATS struct {
	srv        *server.Server
	op         *natstest.Operator
	pki        natstest.PKI
	storeDir   string
	port       int
	agentCreds string
	adminCreds string
}

func newArchiveNATS(t *testing.T) *archiveNATS {
	t.Helper()
	f, err := natsgrants.Load("../../../../" + natsgrants.Path)
	if err != nil {
		t.Fatalf("loading the committed grants: %v", err)
	}
	g, err := f.RenderAgent(testHost)
	if err != nil {
		t.Fatalf("rendering the agent grants: %v", err)
	}
	n := &archiveNATS{op: natstest.NewOperator(t), pki: natstest.NewPKI(t), storeDir: t.TempDir(), port: -1}
	n.agentCreds = n.op.Creds(t, "agent-"+testHost, &g)
	n.adminCreds = n.op.Creds(t, archiveAdmin, nil)
	n.start(t)
	return n
}

// start runs the server on n.port (-1 at first) and n.storeDir. A same-port rebind can briefly
// fail on Windows, so it retries for up to 5 s (the startServer precedent).
func (n *archiveNATS) start(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		o := &server.Options{Host: "127.0.0.1", Port: n.port, NoLog: true, NoSigs: true, JetStream: true, StoreDir: n.storeDir}
		n.op.Configure(o)
		natstest.RequireTLS(t, o, n.pki)
		s, err := server.NewServer(o)
		if err != nil {
			t.Fatalf("nats-server options: %v", err)
		}
		go s.Start()
		if s.ReadyForConnections(5 * time.Second) {
			t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
			n.srv, n.port = s, serverPortOf(t, s)
			return
		}
		s.Shutdown()
		if time.Now().After(deadline) {
			t.Fatalf("nats-server did not start on port %d", n.port)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func serverPortOf(t *testing.T, s *server.Server) int {
	t.Helper()
	return serverPort(t, &authServer{Server: s})
}

func (n *archiveNATS) stop() {
	n.srv.Shutdown()
	n.srv.WaitForShutdown()
}

// admin connects the unrestricted admin over verified TLS.
func (n *archiveNATS) admin(t *testing.T) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(natstest.URL(n.srv, "tls"), nats.UserCredentials(n.adminCreds), nats.RootCAs(n.pki.CAFile))
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("admin jetstream: %v", err)
	}
	return nc, js
}

// agent connects as the agent the way production does: tls://, the CA, the minted .creds.
func (n *archiveNATS) agent(t *testing.T, logs *syncBuffer) *Client {
	t.Helper()
	c, err := Connect(context.Background(), Options{
		URLs: []string{natstest.URL(n.srv, "tls")}, CredsFile: n.agentCreds, TLSCA: n.pki.CAFile, TLSRequired: true,
		HostID: testHost, Logger: logging.New(logs, slog.LevelDebug),
		ReconnectBase: 100 * time.Millisecond, ReconnectCap: 100 * time.Millisecond, DrainTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	eventually(t, 5*time.Second, "agent Connected()", c.Connected)
	return c
}

// committedStream decodes the fields of deploy/nats/streams/<name>.json the agent's cases use.
func committedStream(t *testing.T, name string, maxBytes int64) jetstream.StreamConfig {
	t.Helper()
	data, err := os.ReadFile("../../../../deploy/nats/streams/" + name + ".json") //nolint:gosec // G304: a committed definition named by the test
	if err != nil {
		t.Fatalf("reading the committed %s: %v", name, err)
	}
	var def struct {
		Name                 string   `json:"name"`
		Subjects             []string `json:"subjects"`
		Discard              string   `json:"discard"`
		DiscardNewPerSubject bool     `json:"discard_new_per_subject"`
		MaxAge               string   `json:"max_age"`
		MaxMsgsPerSubject    int64    `json:"max_msgs_per_subject"`
		DuplicateWindow      string   `json:"duplicate_window"`
		AllowDirect          bool     `json:"allow_direct"`
		AllowRollup          bool     `json:"allow_rollup_hdrs"`
		DenyDelete           bool     `json:"deny_delete"`
	}
	if err := json.Unmarshal(data, &def); err != nil {
		t.Fatalf("decoding the committed %s: %v", name, err)
	}
	maxAge, err1 := time.ParseDuration(def.MaxAge)
	dupes, err2 := time.ParseDuration(def.DuplicateWindow)
	if err := errors.Join(err1, err2); err != nil || def.Discard != "new" {
		t.Fatalf("the committed %s: durations %v, discard %q (want new)", name, err, def.Discard)
	}
	return jetstream.StreamConfig{
		Name: def.Name, Subjects: def.Subjects, Storage: jetstream.FileStorage, Retention: jetstream.LimitsPolicy,
		Discard: jetstream.DiscardNew, DiscardNewPerSubject: def.DiscardNewPerSubject, MaxAge: maxAge,
		MaxBytes: maxBytes, MaxMsgsPerSubject: def.MaxMsgsPerSubject, Duplicates: dupes,
		AllowDirect: def.AllowDirect, AllowRollup: def.AllowRollup, DenyDelete: def.DenyDelete,
	}
}

// createArchiveStreams provisions OBS_ARCHIVE at archiveBytes and, when withState, the state bucket at 1 MiB.
func createArchiveStreams(t *testing.T, js jetstream.JetStream, archiveBytes int64, withState bool) jetstream.Stream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := js.CreateOrUpdateStream(ctx, committedStream(t, streamArchive, archiveBytes))
	if err != nil {
		t.Fatalf("creating %s: %v", streamArchive, err)
	}
	if withState {
		if _, err := js.CreateOrUpdateStream(ctx, committedStream(t, streamState, 1<<20)); err != nil {
			t.Fatalf("creating %s: %v", streamState, err)
		}
	}
	return st
}

// putState writes doc as host's OBS_ARCHIVE_STATE document, as the archiver does.
func putState(t *testing.T, js jetstream.JetStream, host string, doc *messagingv1.ArchiveState) {
	t.Helper()
	subject, err := subjects.ArchiveStateSubject(host)
	if err != nil {
		t.Fatalf("state subject: %v", err)
	}
	data, err := proto.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.Publish(ctx, subject, data); err != nil {
		t.Fatalf("writing the state document: %v", err)
	}
}

func archiveBatch(container string, n int) *messagingv1.ArchiveLogBatch {
	b := &messagingv1.ArchiveLogBatch{SchemaVersion: 1, HostId: testHost, ContainerId: container,
		Container: &messagingv1.ArchiveContainer{Name: "logger", Image: "busybox:1"}}
	for i := range n {
		b.Entries = append(b.Entries, &messagingv1.ArchiveLogEntry{
			TimestampUnixNano: int64(1_000 + i), Stream: messagingv1.LogEntry_STREAM_STDOUT, Data: []byte("line"),
		})
	}
	return b
}

func msgCount(t *testing.T, st jetstream.Stream) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	return info.State.Msgs
}

// L1-M8-A07 T14 — the archive publish under the agent's committed grants: one acked message on
// ArchiveLogs(host, container) carrying the id; the same id again is a duplicate, not a second
// message; a full OBS_ARCHIVE is ErrArchiveRefused with 10077; another host's batch or an empty id
// sends nothing; a done ctx is ctx.Err() (AC4; invariants 6, 7, 8).
func TestArchivePublisherPublishes(t *testing.T) {
	n := newArchiveNATS(t)
	_, js := n.admin(t)
	st := createArchiveStreams(t, js, 1<<20, false)
	logs := &syncBuffer{}
	c := n.agent(t, logs)
	pub, err := NewArchivePublisher(c, testHost)
	if err != nil {
		t.Fatalf("NewArchivePublisher: %v", err)
	}
	ctx := context.Background()

	b := archiveBatch(testContainer, 3)
	const id = "b6f0c1d2e3f4a5b60718293a4b5c6d7e8f90b1c2d3e4f5a60718293a4b5c6d7e"
	if err := pub.Publish(ctx, b, id); err != nil {
		t.Fatalf("Publish: %v\n%s", err, logs)
	}
	raw, err := st.GetMsg(ctx, 1)
	if err != nil {
		t.Fatalf("reading the stored batch: %v", err)
	}
	var stored messagingv1.ArchiveLogBatch
	wantSubject, _ := subjects.ArchiveLogs(testHost, testContainer)
	if err := proto.Unmarshal(raw.Data, &stored); err != nil || !proto.Equal(&stored, b) ||
		raw.Subject != wantSubject || raw.Header.Get(jetstream.MsgIDHeader) != id {
		t.Errorf("stored %q (%s=%q, decodes %v, equal %v); want %q with the id", raw.Subject, jetstream.MsgIDHeader,
			raw.Header.Get(jetstream.MsgIDHeader), err, proto.Equal(&stored, b), wantSubject)
	}
	if err := pub.Publish(ctx, b, id); err != nil || msgCount(t, st) != 1 {
		t.Errorf("a republish under the same id: %v, %d messages; want nil and still 1", err, msgCount(t, st))
	}

	foreign := archiveBatch(testContainer, 1)
	foreign.HostId = "host_02"
	for name, call := range map[string]func() error{
		"other_host":  func() error { return pub.Publish(ctx, foreign, id+"1") },
		"empty_id":    func() error { return pub.Publish(ctx, b, "") },
		"nil_batch":   func() error { return pub.Publish(ctx, nil, id) },
		"bad_subject": func() error { return pub.Publish(ctx, archiveBatch("not-hex", 1), id+"2") },
	} {
		if err := call(); !errors.Is(err, ErrBatchMismatch) {
			t.Errorf("%s: %v, want ErrBatchMismatch", name, err)
		}
	}
	done, cancel := context.WithCancel(ctx)
	cancel()
	if err := pub.Publish(done, archiveBatch(testContainer, 1), id+"3"); !errors.Is(err, context.Canceled) {
		t.Errorf("a done ctx: %v, want context.Canceled", err)
	}
	if got := msgCount(t, st); got != 1 {
		t.Errorf("%d messages after the refused calls, want 1: something was sent", got)
	}

	// Fill OBS_ARCHIVE (1 MiB, discard new) as the admin, down to messages smaller than the
	// agent's batch, then the agent's next batch is refused.
	filler, _ := subjects.ArchiveLogs("host_02", testContainer)
	for _, size := range []int{64 << 10, 1 << 10, 8} {
		for i := 0; ; i++ {
			if _, err := js.Publish(ctx, filler, make([]byte, size)); err != nil {
				break
			}
			if i > 1<<12 {
				t.Fatalf("%d publishes of %d B into a 1 MiB OBS_ARCHIVE were all acked; want a refusal", i, size)
			}
		}
	}
	err = pub.Publish(ctx, archiveBatch(testContainer, 2), id+"4")
	var apiErr *jetstream.APIError
	if !errors.Is(err, ErrArchiveRefused) || !errors.As(err, &apiErr) || apiErr.ErrorCode != 10077 {
		t.Errorf("a publish into a full OBS_ARCHIVE: %v, want ErrArchiveRefused wrapping err_code 10077", err)
	}
	assertNoFatal(t, c)
}

// L1-M8-A07 T15 — the raw direct get of the agent's own state key: no bucket is an error that is
// neither fatal nor fatal to the connection; an empty bucket is (nil, nil); a document comes back
// whole; another host's document is ErrArchiveStateMismatch (AC3; I11 H1).
func TestArchivePublisherReadsState(t *testing.T) {
	n := newArchiveNATS(t)
	_, js := n.admin(t)
	createArchiveStreams(t, js, 8<<20, false)
	logs := &syncBuffer{}
	c := n.agent(t, logs)
	pub, err := NewArchivePublisher(c, testHost)
	if err != nil {
		t.Fatalf("NewArchivePublisher: %v", err)
	}
	ctx := context.Background()

	if doc, err := pub.ReadState(ctx); err == nil || doc != nil {
		t.Errorf("ReadState with no bucket = %v, %v; want an error", doc, err)
	}
	if err := pub.Publish(ctx, archiveBatch(testContainer, 1), strings.Repeat("a", 64)); err != nil {
		t.Errorf("the connection does not publish after a state read with no bucket: %v", err)
	}
	assertNoFatal(t, c)

	createArchiveStreams(t, js, 8<<20, true)
	if doc, err := pub.ReadState(ctx); err != nil || doc != nil {
		t.Errorf("ReadState of an empty bucket = %v, %v; want (nil, nil): a 404 is no document", doc, err)
	}
	doc := &messagingv1.ArchiveState{SchemaVersion: 1, HostId: testHost, UpdatedUnixNano: 42,
		Containers: []*messagingv1.ArchiveState_ContainerRecord{{
			ContainerId: testContainer, Stdout: &messagingv1.ArchiveState_Cursor{TimestampUnixNano: 7, Ordinal: 2},
		}}}
	putState(t, js, testHost, doc)
	if got, err := pub.ReadState(ctx); err != nil || !proto.Equal(got, doc) {
		t.Errorf("ReadState = %v, %v; want the document written", got, err)
	}
	putState(t, js, testHost, &messagingv1.ArchiveState{SchemaVersion: 1, HostId: "other"})
	if got, err := pub.ReadState(ctx); got != nil || !errors.Is(err, ErrArchiveStateMismatch) {
		t.Errorf("ReadState of another host's document = %v, %v; want ErrArchiveStateMismatch", got, err)
	}
	assertNoFatal(t, c)
}
