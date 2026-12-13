//go:build integration

package centrifugo

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This case runs the backend half of the log path in one process against an in-process
// JetStream server and a fake Centrifugo: no compose, no Docker, no network beyond loopback.

// everyHost is a registry that holds every host: membership is not under test here (spec
// L1-M1-B03 D3).
type everyHost struct{}

func (everyHost) Registered(context.Context, string) (bool, error) { return true, nil }

func startJetStream(t *testing.T) *server.Server {
	t.Helper()
	s, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("nats-server options: %v", err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() }) // before TempDir removal
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server did not start")
	}
	return s
}

// T14 — end to end on the backend side: a LogBatch published to OBS_LOGS is consumed,
// converted and published to logs:<host_id>:<container_id> as a §40 envelope, and the message
// acks. The same batch delivered twice publishes once: B06's guard wraps this handler, and a
// suppression acks rather than redelivering until MaxDeliver (spec AC1; MVP-M2-B06 D1, D12).
func TestLogsConsumerPublishesEnvelope(t *testing.T) {
	s := startJetStream(t)
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := natsjs.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, natsjs.StreamConfig{
		Name: jetstream.StreamLogs, Subjects: []string{subjects.TelemetryLogsAll}, MaxBytes: 1 << 20,
	}); err != nil {
		t.Fatalf("creating %s: %v", jetstream.StreamLogs, err)
	}

	cf := newPublishServer(t)
	m := metrics.NewBackend()
	client := cf.client("ok", testKey)
	client.PublishErrors = m.CentrifugoPublishErrorsTotal
	guard, err := jetstream.NewDedupe(jetstream.DedupeConfig{
		Next: NewLogBatchHandler(client, nil), MaxEntries: 128, Window: time.Minute,
	})
	if err != nil {
		t.Fatalf("NewDedupe: %v", err)
	}
	consumer, err := jetstream.NewLogsConsumer(nc, jetstream.LogsConsumerConfig{
		Handler: guard.Handler(), Metrics: m, Pending: jetstream.NewPendingTracker(m.JetStreamConsumerPending),
		Rejections:    admission.NewRejections(admission.RejectionsConfig{}),
		Membership:    everyHost{},
		MaxAckPending: 16, PullMaxMessages: 8, AckWait: 500 * time.Millisecond,
		HostLanes: 8, MaxDeliver: 20, NakDelay: 200 * time.Millisecond, // required since L1-M2-B09 D18
	})
	if err != nil {
		t.Fatalf("NewLogsConsumer: %v", err)
	}
	if err := consumer.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer scancel()
		if err := consumer.Stop(sctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})

	batch := protoBatch(
		protoEntry(101, time.Date(2026, 9, 7, 6, 49, 18, 100_000_000, time.UTC).UnixNano(),
			messagingv1.LogEntry_STREAM_STDOUT, []byte("request started")),
		protoEntry(102, 0, messagingv1.LogEntry_STREAM_STDERR, []byte{'x', 0xFF}))
	data, err := proto.Marshal(batch)
	if err != nil {
		t.Fatalf("marshalling the batch: %v", err)
	}
	subject, err := subjects.TelemetryLogs(testHostID, testContainerID)
	if err != nil {
		t.Fatalf("building the logs subject: %v", err)
	}
	// Distinct Nats-Msg-Ids, so the stream's own duplicate window cannot mask the guard.
	for _, msgID := range []string{"publish-1", "publish-2"} {
		if _, err := js.Publish(ctx, subject, data, natsjs.WithMsgID(msgID)); err != nil {
			t.Fatalf("publishing %s: %v", msgID, err)
		}
	}

	for deadline := time.Now().Add(15 * time.Second); cf.count() == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("nothing published to Centrifugo within 15s")
		}
	}
	call := cf.last(t)
	if want := LogsChannel(testHostID, testContainerID); call.channel != want {
		t.Errorf("published to %q, want %q", call.channel, want)
	}
	want, err := json.Marshal(LogBatchEnvelope(batch))
	if err != nil {
		t.Fatalf("marshalling the envelope: %v", err)
	}
	if string(call.data) != string(want) {
		t.Errorf("payload = %s, want %s", call.data, want)
	}

	// Three AckWait windows: an unacked or naked message would come back as a second publish,
	// and a suppressed duplicate that naked would come back forever.
	time.Sleep(1500 * time.Millisecond)
	if n := cf.count(); n != 1 {
		t.Errorf("%d publishes, want exactly 1 for the same batch_id delivered twice", n)
	}
	if got := m.CentrifugoPublishErrorsTotal.Value(); got != 0 {
		t.Errorf("centrifugo_publish_errors_total = %d, want 0", got)
	}
}
