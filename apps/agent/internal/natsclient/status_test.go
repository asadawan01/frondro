package natsclient

import (
	"context"
	"errors"
	"log/slog"
	"net"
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

// The status publisher and the outage case share the fixture below: an in-process JetStream
// server with the agent's real grants (deploy/nats/permissions.json agent_template), carrying
// both OBS_LOGS and OBS_EVENTS. No compose, no Docker and no network beyond loopback.

const streamEvents = "OBS_EVENTS"

func statusSubject(t *testing.T, container string) string {
	t.Helper()
	s, err := subjects.TelemetryStreamStatus(testHost, container)
	if err != nil {
		t.Fatalf("building the stream status subject: %v", err)
	}
	return s
}

// startAgentJetStream runs the server both OBS_LOGS and OBS_EVENTS cases use. ids nil mints
// the agent and an unrestricted admin; port -1 takes a random one. A restart on the same data,
// which is what the outage case does, reuses ids and storeDir verbatim (spec L1-M1-X04 G7).
func startAgentJetStream(t *testing.T, ids *identities, port int, storeDir string) *authServer {
	t.Helper()
	if ids == nil {
		logsWildcard := strings.TrimSuffix(logsSubject(t, testContainer), testContainer) + ">"
		statusWildcard := strings.TrimSuffix(statusSubject(t, testContainer), testContainer) + ">"
		ids = mintIdentities(t, map[string]*natsgrants.Grants{
			agentUser: {
				Publish:   []string{logsWildcard, statusWildcard, statsWildcard(t, testHost), eventsSubject(t)},
				Subscribe: []string{inboxGrant(t, testHost)},
				Responses: &natsgrants.Responses{Max: 1, TTL: 2 * time.Minute},
			},
			adminUser: nil,
		})
	}
	opts := &server.Options{
		Host: "127.0.0.1", Port: port, NoLog: true, NoSigs: true, JetStream: true, StoreDir: storeDir,
	}
	ids.op.Configure(opts)
	s, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("nats-server options: %v", err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server did not start")
	}
	return &authServer{Server: s, ids: ids}
}

// serverPort is the port the fixture actually bound, so a restart can reuse it.
func serverPort(t *testing.T, s *authServer) int {
	t.Helper()
	addr, ok := s.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("server address is %T, want *net.TCPAddr", s.Addr())
	}
	return addr.Port
}

// createEventsStream provisions OBS_EVENTS as deploy/nats/streams/OBS_EVENTS.json does.
func createEventsStream(t *testing.T, s *authServer) jetstream.Stream {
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
	st, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     streamEvents,
		Subjects: []string{subjects.TelemetryEventsAll, subjects.TelemetryStreamStatusAll},
		MaxBytes: 8 << 20, Duplicates: dedupeWindow, Storage: jetstream.FileStorage,
	})
	if err != nil {
		t.Fatalf("creating %s: %v", streamEvents, err)
	}
	return st
}

// openStream returns an admin handle to an existing stream on s. A restarted server needs a
// fresh connection: the handle taken before the outage belongs to a connection that was
// dropped with it.
func openStream(t *testing.T, s *authServer, name string) jetstream.Stream {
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := js.Stream(ctx, name)
	if err != nil {
		t.Fatalf("opening %s: %v", name, err)
	}
	return st
}

// agentClient connects to s as the agent user with the reconnect policy the case wants.
func agentClient(t *testing.T, s *authServer, reconnect time.Duration, logs *syncBuffer) *Client {
	t.Helper()
	c, err := Connect(context.Background(), Options{
		URLs: []string{s.ClientURL()}, CredsFile: s.creds(agentUser), HostID: testHost,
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
	return c
}

func newStatusPublisher(t *testing.T, c *Client, timeout time.Duration, logs *syncBuffer) (*StatusPublisher, *metrics.Agent) {
	t.Helper()
	m := metrics.NewAgent()
	p, err := NewStatusPublisher(c, StatusPublisherConfig{
		HostID: testHost, ContainerID: testContainer, StreamGeneration: "gen-01",
		Metrics: m, PublishTimeout: timeout, Logger: logging.New(logs, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewStatusPublisher: %v", err)
	}
	return p, m
}

// warningStatus is the message the bounded publish queue emits: reason MESSAGES_DROPPED with
// the sequence span it lost. On the wire the field is dropped_entries, never the browser
// envelope's `count` (spec MVP-M3-A11 D1).
func warningStatus(statusID string, dropped, first, last uint64) *messagingv1.StreamStatus {
	return &messagingv1.StreamStatus{
		SchemaVersion: 1, StatusId: statusID, HostId: testHost, ContainerId: testContainer,
		StreamType: "logs", StreamGeneration: "gen-01",
		TimestampUnixNano: time.Unix(1_700_000_000, 0).UTC().UnixNano(),
		Kind: &messagingv1.StreamStatus_Warning{Warning: &messagingv1.StreamWarning{
			Reason:               messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED,
			DroppedEntries:       dropped,
			FirstDroppedSequence: first,
			LastDroppedSequence:  last,
		}},
	}
}

// MVP-M3-A11 T11 — the first agent-side StreamStatus publisher (D3). A warning reaches
// OBS_EVENTS on the subject packages/subjects builds (invariant 4), through JetStream alone
// (invariant 6), carrying status_id as its Nats-Msg-Id — which is what makes the queue's
// retry idempotent: a repeat inside duplicate_window is acknowledged and stored once. A
// status belonging to another stream is a bug and publishes nothing (AC3).
func TestStatusPublisherPublishesStreamStatus(t *testing.T) {
	s := startAgentJetStream(t, nil, -1, t.TempDir())
	st := createEventsStream(t, s)
	logs := &syncBuffer{}
	p, m := newStatusPublisher(t, agentClient(t, s, 50*time.Millisecond, logs), 5*time.Second, logs)

	sent := warningStatus("s0000000000000000000000000000001", 12, 40, 51)
	for i := 0; i < 2; i++ {
		if err := p.Publish(context.Background(), sent); err != nil {
			t.Fatalf("Publish %d: %v\n%s", i, err, logs)
		}
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != 0 {
		t.Errorf("jetstream_publish_errors_total = %d after two good publishes, want 0", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if info.State.Msgs != 1 {
		t.Errorf("%s holds %d messages after a republish within %v, want 1: status_id must dedupe",
			streamEvents, info.State.Msgs, dedupeWindow)
	}
	raw, err := st.GetMsg(ctx, 1)
	if err != nil {
		t.Fatalf("GetMsg: %v", err)
	}
	if raw.Subject != statusSubject(t, testContainer) {
		t.Errorf("stored subject %q, want %q", raw.Subject, statusSubject(t, testContainer))
	}
	if got := raw.Header.Get(jetstream.MsgIDHeader); got != sent.GetStatusId() {
		t.Errorf("%s header %q, want the status_id %q", jetstream.MsgIDHeader, got, sent.GetStatusId())
	}
	var stored messagingv1.StreamStatus
	if err := proto.Unmarshal(raw.Data, &stored); err != nil {
		t.Fatalf("stored message does not decode: %v", err)
	}
	if !proto.Equal(&stored, sent) {
		t.Errorf("stored status %v does not round-trip the published one", &stored)
	}
	if stored.GetWarning().GetDroppedEntries() != 12 || stored.GetWarning().GetFirstDroppedSequence() != 40 ||
		stored.GetWarning().GetLastDroppedSequence() != 51 ||
		stored.GetWarning().GetReason() != messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED {
		t.Errorf("stored warning lost its reason or its dropped span: %v", stored.GetWarning())
	}

	t.Run("rejects_a_status_it_does_not_own", func(t *testing.T) {
		foreignHost := warningStatus("s0000000000000000000000000000002", 1, 0, 0)
		foreignHost.HostId = "host_02"
		foreignContainer := warningStatus("s0000000000000000000000000000003", 1, 0, 0)
		foreignContainer.ContainerId = strings.Repeat("f", 64)
		rows := []struct {
			name string
			s    *messagingv1.StreamStatus
		}{
			{"nil_status", nil},
			{"empty_status_id", warningStatus("", 1, 0, 0)},
			{"foreign_host_id", foreignHost},
			{"foreign_container_id", foreignContainer},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				if err := p.Publish(context.Background(), r.s); !errors.Is(err, ErrStatusMismatch) {
					t.Fatalf("Publish = %v, want ErrStatusMismatch", err)
				}
			})
		}
		after, err := st.Info(ctx)
		if err != nil {
			t.Fatalf("stream info: %v", err)
		}
		if after.State.Msgs != 1 {
			t.Errorf("%s holds %d messages, want 1: a mismatched status publishes nothing", streamEvents, after.State.Msgs)
		}
		if got := m.JetStreamPublishErrorsTotal.Value(); got != 0 {
			t.Errorf("jetstream_publish_errors_total = %d, want 0: a caller error is not a transport failure", got)
		}
	})
}

// MVP-M3-A11 T12 — the seam that makes "retry until delivered" possible (D8). Where
// LogPublisher swallows a transport failure and returns nil, this publisher counts it once
// and *returns* it, inside its own timeout, so the queue knows the warning has not landed. A
// cancelled parent is shutdown, not a failure: returned uncounted (AC3).
func TestStatusPublisherReturnsTransportFailure(t *testing.T) {
	const timeout = 500 * time.Millisecond
	s := startAgentJetStream(t, nil, -1, t.TempDir())
	createEventsStream(t, s)
	logs := &syncBuffer{}
	c := agentClient(t, s, 10*time.Second, logs)
	p, m := newStatusPublisher(t, c, timeout, logs)

	s.Shutdown()
	s.WaitForShutdown()
	for deadline := time.Now().Add(5 * time.Second); c.Connected(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the client never noticed the server was gone")
		}
	}

	start := time.Now()
	err := p.Publish(context.Background(), warningStatus("s0000000000000000000000000000004", 7, 1, 7))
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("Publish returned nil against a stopped server; the queue would clear its accounting\n%s", logs)
	}
	if elapsed > timeout+time.Second {
		t.Errorf("Publish took %v, want it bounded by PublishTimeout %v", elapsed, timeout)
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != 1 {
		t.Errorf("jetstream_publish_errors_total = %d, want exactly 1\n%s", got, logs)
	}
	warned := records(t, logs, "stream status publish failed")
	if len(warned) != 1 {
		t.Fatalf("got %d warn records, want exactly 1\n%s", len(warned), logs)
	}
	if warned[0]["level"] != "WARN" || warned[0]["status_id"] != "s0000000000000000000000000000004" ||
		warned[0]["reason"] == nil {
		t.Errorf("warn record %v lacks WARN, status_id or reason", warned[0])
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.Publish(ctx, warningStatus("s0000000000000000000000000000005", 7, 1, 7)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Publish with a cancelled parent = %v, want context.Canceled", err)
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != 1 {
		t.Errorf("jetstream_publish_errors_total = %d after a cancelled publish, want it unchanged at 1", got)
	}
	t.Logf("status publish against a stopped server returned %v in %v (PublishTimeout %v)", err, elapsed, timeout)
}
