package natsclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/internal/natsgrants"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Every case here runs an in-process JetStream nats-server with the agent's real grants
// (deploy/nats/permissions.json agent_template) — logs publish and inbox subscribe, and
// deliberately no $JS.API grant, since a JetStream publish is answered on the connection's own
// inbox. No compose, no Docker and no network (spec MVP-M2-A07 §10).
const (
	adminUser     = "admin"
	deniedUser    = "denied"
	streamLogs    = "OBS_LOGS"
	dedupeWindow  = 2 * time.Minute // deploy/nats/streams/OBS_LOGS.json duplicate_window
	testContainer = "b1c2d3e4f5a60718293a4b5c6d7e8f90b1c2d3e4f5a60718293a4b5c6d7e8f90"
)

func logsSubject(t *testing.T, container string) string {
	t.Helper()
	s, err := subjects.TelemetryLogs(testHost, container)
	if err != nil {
		t.Fatalf("building the logs subject: %v", err)
	}
	return s
}

// startLogJetStream runs the JetStream server the publisher cases share. maxPayload of 0
// leaves the server default; a small value reproduces the oversize path without a 1 MiB
// fixture.
func startLogJetStream(t *testing.T, maxPayload int32) *authServer {
	t.Helper()
	logsWildcard := strings.TrimSuffix(logsSubject(t, testContainer), testContainer) + ">"
	inbox := []string{inboxGrant(t, testHost)}
	resp := &natsgrants.Responses{Max: 1, TTL: 2 * time.Minute}
	ids := mintIdentities(t, map[string]*natsgrants.Grants{
		agentUser:  {Publish: []string{logsWildcard}, Subscribe: inbox, Responses: resp},
		deniedUser: {Publish: []string{heartbeatSubject(t, testHost)}, Subscribe: inbox, Responses: resp},
		adminUser:  nil,
	})
	opts := &server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir(),
		MaxPayload: maxPayload,
	}
	ids.op.Configure(opts)
	s, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("nats-server options: %v", err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() }) // before TempDir removal
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server did not start")
	}
	return &authServer{Server: s, ids: ids}
}

// createLogsStream provisions OBS_LOGS as deploy/nats/streams/OBS_LOGS.json does and returns
// an unrestricted handle for the assertions.
func createLogsStream(t *testing.T, s *authServer) jetstream.Stream {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL(), nats.UserCredentials(s.creds(adminUser)))
	if err != nil {
		t.Fatalf("admin connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("admin jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: streamLogs, Subjects: []string{subjects.TelemetryLogsAll},
		MaxBytes: 1 << 20, Duplicates: dedupeWindow,
	})
	if err != nil {
		t.Fatalf("creating %s: %v", streamLogs, err)
	}
	return st
}

func streamMsgs(t *testing.T, st jetstream.Stream) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	return info.State.Msgs
}

// publisher connects as user and builds a LogPublisher for testContainer over it.
func publisher(t *testing.T, s *authServer, user string, timeout, reconnect time.Duration) (*LogPublisher, *metrics.Agent, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	c, err := Connect(context.Background(), Options{
		URLs: []string{s.ClientURL()}, CredsFile: s.creds(user), HostID: testHost,
		Logger:        logging.New(logs, slog.LevelDebug),
		ReconnectBase: reconnect, ReconnectCap: reconnect, DrainTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	for deadline := time.Now().Add(5 * time.Second); !c.Connected(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("client did not connect")
		}
	}
	m := metrics.NewAgent()
	p, err := NewLogPublisher(c, LogPublisherConfig{
		HostID: testHost, ContainerID: testContainer, StreamGeneration: "gen-01",
		Metrics: m, PublishTimeout: timeout, Logger: logging.New(logs, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewLogPublisher: %v", err)
	}
	return p, m, logs
}

// batch builds a LogBatch of n entries of size bytes each, as the batcher would emit it.
func batch(id string, n, size int) *messagingv1.LogBatch {
	b := &messagingv1.LogBatch{
		SchemaVersion: 1, BatchId: id, HostId: testHost, ContainerId: testContainer,
		StreamGeneration: "gen-01", FirstSequence: 0, LastSequence: uint64(n - 1), //nolint:gosec // G115: test fixture
		IngestTimestampUnixNano: time.Unix(1_700_000_000, 0).UnixNano(),
	}
	for i := 0; i < n; i++ {
		b.Entries = append(b.Entries, &messagingv1.LogEntry{
			Sequence: uint64(i), ContainerId: testContainer, //nolint:gosec // G115: test fixture
			TimestampUnixNano: time.Unix(1_700_000_000, int64(i)).UnixNano(),
			Stream:            messagingv1.LogEntry_STREAM_STDOUT,
			Data:              []byte(strings.Repeat("x", size)),
		})
	}
	return b
}

// records returns the decoded JSON log lines whose msg is want.
func records(t *testing.T, logs *syncBuffer, want string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var r map[string]any
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		if msg, _ := r["msg"].(string); msg == want {
			out = append(out, r)
		}
	}
	return out
}

// T1 — the constructor rejects before it touches the connection: it needs a client and
// metrics, and a container id that is not subject-safe fails there rather than producing a
// written subject (invariant 4; spec MVP-M2-A07 §6).
func TestNewLogPublisherValidation(t *testing.T) {
	m := metrics.NewAgent()
	rows := []struct {
		name   string
		client *Client
		cfg    LogPublisherConfig
		want   error
	}{
		{"nil_client_or_metrics", nil, LogPublisherConfig{HostID: testHost, ContainerID: testContainer}, nil},
		{"container_id_not_subject_safe", &Client{},
			LogPublisherConfig{HostID: testHost, ContainerID: "not a container id", Metrics: m},
			subjects.ErrInvalidContainerID},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			p, err := NewLogPublisher(r.client, r.cfg)
			if err == nil || p != nil {
				t.Fatalf("NewLogPublisher = %v, %v; want nil and an error", p, err)
			}
			if r.want != nil && !errors.Is(err, r.want) {
				t.Errorf("error %q does not match %v", err, r.want)
			}
		})
	}
}

// T2 — the Done when clause's first half: a published batch reaches OBS_LOGS on the subject
// packages/subjects builds, carries batch_id as its Nats-Msg-Id dedupe header, decodes back
// to the batch that was sent, and its ack is tracked — all under the agent's real grants,
// with no $JS.API grant anywhere (AC1).
func TestPublishStoresDecodableBatch(t *testing.T) {
	s := startLogJetStream(t, 0)
	st := createLogsStream(t, s)
	p, m, logs := publisher(t, s, agentUser, 5*time.Second, 50*time.Millisecond)

	sent := batch("b0000000000000000000000000000001", 3, 8)
	if err := p.Publish(context.Background(), sent); err != nil {
		t.Fatalf("Publish: %v\n%s", err, logs)
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != 0 {
		t.Errorf("jetstream_publish_errors_total = %d after a good publish, want 0", got)
	}

	acked := records(t, logs, "log batch published")
	if len(acked) != 1 {
		t.Fatalf("got %d ack records, want 1\n%s", len(acked), logs)
	}
	if acked[0]["stream"] != streamLogs || acked[0]["seq"] != float64(1) || acked[0]["duplicate"] != false {
		t.Errorf("ack %v, want stream %s, seq 1 and duplicate false", acked[0], streamLogs)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw, err := st.GetMsg(ctx, 1)
	if err != nil {
		t.Fatalf("GetMsg: %v", err)
	}
	if raw.Subject != logsSubject(t, testContainer) {
		t.Errorf("stored subject %q, want %q", raw.Subject, logsSubject(t, testContainer))
	}
	if got := raw.Header.Get(jetstream.MsgIDHeader); got != sent.GetBatchId() {
		t.Errorf("%s header %q, want the batch_id %q", jetstream.MsgIDHeader, got, sent.GetBatchId())
	}
	var stored messagingv1.LogBatch
	if err := proto.Unmarshal(raw.Data, &stored); err != nil {
		t.Fatalf("stored message does not decode: %v", err)
	}
	if !proto.Equal(&stored, sent) {
		t.Errorf("stored batch %v does not round-trip the published one", &stored)
	}
	if stored.GetBatchId() != sent.GetBatchId() || stored.GetFirstSequence() != 0 || stored.GetLastSequence() != 2 ||
		len(stored.GetEntries()) != 3 || string(stored.GetEntries()[0].GetData()) != strings.Repeat("x", 8) {
		t.Errorf("stored batch lost ids, sequence bounds or entry bytes: %v", &stored)
	}
}

// T3 — the Done when clause's dedupe half, read per D6: inside OBS_LOGS' duplicate_window a
// republished batch_id is acknowledged as a duplicate and adds no second message. Nothing is
// claimed past the window (R1) (AC1).
func TestRepublishSameBatchIDIsDeduplicated(t *testing.T) {
	s := startLogJetStream(t, 0)
	st := createLogsStream(t, s)
	p, m, logs := publisher(t, s, agentUser, 5*time.Second, 50*time.Millisecond)

	b := batch("b0000000000000000000000000000002", 2, 8)
	for i := 0; i < 2; i++ {
		if err := p.Publish(context.Background(), b); err != nil {
			t.Fatalf("Publish %d: %v\n%s", i, err, logs)
		}
	}
	acked := records(t, logs, "log batch published")
	if len(acked) != 2 {
		t.Fatalf("got %d ack records, want 2\n%s", len(acked), logs)
	}
	if acked[0]["duplicate"] != false || acked[1]["duplicate"] != true {
		t.Errorf("duplicate flags %v then %v, want false then true", acked[0]["duplicate"], acked[1]["duplicate"])
	}
	if got := streamMsgs(t, st); got != 1 {
		t.Errorf("%s holds %d messages after a republish within %v, want 1", streamLogs, got, dedupeWindow)
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != 0 {
		t.Errorf("jetstream_publish_errors_total = %d after a duplicate, want 0: a duplicate is not a failure", got)
	}
}

// T4 — the failure taxonomy of D4/D5: every transport failure is counted exactly once,
// warned once with the ids, counts and sizes an operator needs, and then swallowed so the
// batcher survives it. Nothing reaches the stream (AC1, AC2).
func TestPublishTransportFailureCountsAndContinues(t *testing.T) {
	reasons := map[string]bool{
		reasonMarshal: true, reasonMaxPayload: true, reasonReconnectBuffer: true,
		reasonNoStreamResponse: true, reasonStalled: true, reasonDeadline: true, reasonOther: true,
	}
	rows := []struct {
		name       string
		maxPayload int32
		user       string
		stopServer bool
		entryBytes int
		wantReason string
	}{
		// ReconnectBufSize(-1) buffers nothing, so a stopped server is refused at once and
		// costs no memory; a denied grant is answered by silence and runs to the deadline.
		{"server_stopped_mid_stream", 0, agentUser, true, 8, reasonReconnectBuffer},
		{"batch_over_server_max_payload", 1024, agentUser, false, 4096, reasonMaxPayload},
		{"publish_grant_denied", 0, deniedUser, false, 8, reasonDeadline},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			s := startLogJetStream(t, r.maxPayload)
			st := createLogsStream(t, s)
			p, m, logs := publisher(t, s, r.user, 500*time.Millisecond, 10*time.Second)
			if r.stopServer {
				s.Shutdown()
				s.WaitForShutdown()
				for deadline := time.Now().Add(5 * time.Second); connectedPublisher(p); time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatal("the client never noticed the server was gone")
					}
				}
			}

			b := batch("b0000000000000000000000000000003", 1, r.entryBytes)
			if err := p.Publish(context.Background(), b); err != nil {
				t.Fatalf("Publish returned %v, want nil so the batcher continues", err)
			}
			if got := m.JetStreamPublishErrorsTotal.Value(); got != 1 {
				t.Errorf("jetstream_publish_errors_total = %d, want exactly 1\n%s", got, logs)
			}
			warned := records(t, logs, "log batch publish failed")
			if len(warned) != 1 {
				t.Fatalf("got %d warn records, want exactly 1\n%s", len(warned), logs)
			}
			w := warned[0]
			reason, _ := w["reason"].(string)
			if !reasons[reason] || reason != r.wantReason {
				t.Errorf("reason %q, want the publishReason value %q", reason, r.wantReason)
			}
			if w["level"] != "WARN" || w[logging.KeyBatchID] != b.GetBatchId() ||
				w["entry_count"] != float64(1) || w["batch_bytes"] == nil {
				t.Errorf("warn record %v lacks WARN, batch_id, entry_count or batch_bytes", w)
			}
			if !r.stopServer {
				if got := streamMsgs(t, st); got != 0 {
					t.Errorf("%s holds %d messages after a failed publish, want 0", streamLogs, got)
				}
			}
		})
	}
}

// connectedPublisher reports whether the publisher's connection is still established. The
// publisher holds no client handle, so the JetStream context's connection is asked directly.
func connectedPublisher(p *LogPublisher) bool { return p.js.Conn().IsConnected() }

// T5 — invariant 5, the bound this task exists to hold (D3). With NATS stopped, a thousand
// consecutive publishes start no goroutine, hold no unacknowledged payload beyond the one in
// flight, count exactly one failure each and each return inside PublishTimeout. The rejected
// alternative, PublishAsync, would retain 4000 batches and an unowned goroutine (AC3, AC1).
func TestPublishBoundIsOnePerStream(t *testing.T) {
	const publishes = 1000
	const timeout = 500 * time.Millisecond
	s := startLogJetStream(t, 0)
	createLogsStream(t, s)
	// A 10 s reconnect delay keeps the library's own reconnect attempts out of the window
	// the goroutine reading brackets, so the delta measures this package alone.
	p, m, logs := publisher(t, s, agentUser, timeout, 10*time.Second)

	if err := p.Publish(context.Background(), batch("b0000000000000000000000000000004", 1, 8)); err != nil {
		t.Fatalf("priming publish: %v\n%s", err, logs)
	}
	s.Shutdown()
	s.WaitForShutdown()
	for deadline := time.Now().Add(5 * time.Second); connectedPublisher(p); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the client never noticed the server was gone")
		}
	}
	// Let the library's disconnect handling settle before the reading is taken.
	for stable, last := 0, -1; stable < 3; time.Sleep(50 * time.Millisecond) {
		if n := runtime.NumGoroutine(); n == last {
			stable++
		} else {
			stable, last = 0, n
		}
	}

	before := runtime.NumGoroutine()
	var worst time.Duration
	for i := 0; i < publishes; i++ {
		start := time.Now()
		err := p.Publish(context.Background(), batch(fmt.Sprintf("b%031x", i+5), 1, 8))
		if elapsed := time.Since(start); elapsed > worst {
			worst = elapsed
		}
		if err != nil {
			t.Fatalf("publish %d returned %v, want nil: a transport failure is swallowed", i, err)
		}
	}
	after := runtime.NumGoroutine()

	if after > before {
		t.Errorf("goroutines went from %d to %d over %d publishes, want no growth", before, after, publishes)
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != publishes {
		t.Errorf("jetstream_publish_errors_total = %d, want exactly %d", got, publishes)
	}
	if worst > timeout {
		t.Errorf("slowest publish took %v, want at most PublishTimeout %v", worst, timeout)
	}
	t.Logf("%d publishes against a stopped server: goroutines %d→%d, slowest call %v (PublishTimeout %v)",
		publishes, before, after, worst, timeout)
}

// T6 — the two error classes that publish nothing and count nothing (D9). A batch that is
// not this publisher's is a bug, not a blip: it is returned so the batcher stops. A cancelled
// parent context is shutdown, not a failure: it is returned too, and must not inflate the
// counter that exists to count transport failures (AC2).
func TestPublishCallerErrorsDoNotPublish(t *testing.T) {
	s := startLogJetStream(t, 0)
	st := createLogsStream(t, s)
	p, m, logs := publisher(t, s, agentUser, 5*time.Second, 50*time.Millisecond)

	foreign := batch("b0000000000000000000000000000006", 1, 8)
	foreign.ContainerId = strings.Repeat("f", 64)
	empty := batch("", 1, 8)
	rows := []struct {
		name      string
		b         *messagingv1.LogBatch
		cancelled bool
		want      error
	}{
		{"nil_batch", nil, false, ErrBatchMismatch},
		{"foreign_container_id", foreign, false, ErrBatchMismatch},
		{"empty_batch_id", empty, false, ErrBatchMismatch},
		{"cancelled_parent_context", batch("b0000000000000000000000000000007", 1, 8), true, context.Canceled},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if r.cancelled {
				cancel()
			}
			err := p.Publish(ctx, r.b)
			if !errors.Is(err, r.want) {
				t.Fatalf("Publish = %v, want %v\n%s", err, r.want, logs)
			}
			if got := m.JetStreamPublishErrorsTotal.Value(); got != 0 {
				t.Errorf("jetstream_publish_errors_total = %d, want 0: neither class is a transport failure", got)
			}
			if got := streamMsgs(t, st); got != 0 {
				t.Errorf("%s holds %d messages, want 0: neither class publishes", streamLogs, got)
			}
		})
	}
}

// MVP-M3-A11 T13 — D7 closes MVP-M2-A07 R4 as *counted, not warned*. A batch the transport
// refused is abandoned, so its entries are dropped before JetStream accepted them, which is
// exactly what telemetry.proto:105 defines log_entries_dropped_total as. Publish still
// returns nil and still counts one publish error; queue_overflow_total is untouched, because
// this is a publish that failed rather than a queue that overflowed — the two populations
// stay disjoint and nothing is counted twice (AC1).
func TestLogPublisherCountsDroppedEntries(t *testing.T) {
	const entries = 7
	s := startLogJetStream(t, 0)
	createLogsStream(t, s)
	p, m, logs := publisher(t, s, agentUser, 500*time.Millisecond, 10*time.Second)

	s.Shutdown()
	s.WaitForShutdown()
	for deadline := time.Now().Add(5 * time.Second); connectedPublisher(p); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the client never noticed the server was gone")
		}
	}

	if err := p.Publish(context.Background(), batch("b0000000000000000000000000000008", entries, 8)); err != nil {
		t.Fatalf("Publish returned %v, want nil: a transport failure is still swallowed\n%s", err, logs)
	}
	if got := m.LogEntriesDroppedTotal.Value(); got != entries {
		t.Errorf("log_entries_dropped_total = %d after one refused batch of %d, want %d", got, entries, entries)
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != 1 {
		t.Errorf("jetstream_publish_errors_total = %d, want exactly 1", got)
	}
	if got := m.QueueOverflowTotal.Value(); got != 0 {
		t.Errorf("queue_overflow_total = %d, want 0: a refused publish is not a queue overflow", got)
	}

	// A caller error is a bug, not a drop: nothing is counted on either metric.
	foreign := batch("b0000000000000000000000000000009", 3, 8)
	foreign.ContainerId = strings.Repeat("f", 64)
	if err := p.Publish(context.Background(), foreign); !errors.Is(err, ErrBatchMismatch) {
		t.Fatalf("Publish = %v, want ErrBatchMismatch", err)
	}
	if got := m.LogEntriesDroppedTotal.Value(); got != entries {
		t.Errorf("log_entries_dropped_total = %d after a mismatched batch, want it unchanged at %d", got, entries)
	}
}
