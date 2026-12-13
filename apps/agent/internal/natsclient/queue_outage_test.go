package natsclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// This case lives here rather than in internal/stream because it needs both packages, and
// natsclient is the one that may import stream — the reverse edge is forbidden (spec
// MVP-M3-A11 D2, MVP-M3-A08 D10). It is the whole Done when clause in process: a real
// JetStream server, stopped and restarted on the same port and store, with the real
// LogPublisher and StatusPublisher behind the real queue.

// MVP-M3-A11 T14 — with NATS stopped and a chatty stream, memory stays bounded,
// log_entries_dropped_total and queue_overflow_total rise, the producer is never blocked, and
// a StreamWarning with a non-zero dropped_entries is delivered to OBS_EVENTS once NATS comes
// back (AC1, AC3; D1's wire field, D4's delivery boundary).
func TestBoundedQueueSurvivesNATSOutage(t *testing.T) {
	const maxBytes = 32 << 10
	const batches = 300

	storeDir := t.TempDir()
	s := startAgentJetStream(t, nil, -1, storeDir)
	port := serverPort(t, s)
	createLogsStream(t, s)
	createEventsStream(t, s)

	logs := &syncBuffer{}
	c := agentClient(t, s, 100*time.Millisecond, logs)
	m := metrics.NewAgent()
	logPub, err := NewLogPublisher(c, LogPublisherConfig{
		HostID: testHost, ContainerID: testContainer, StreamGeneration: "gen-01",
		Metrics: m, PublishTimeout: 500 * time.Millisecond, Logger: logging.New(logs, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewLogPublisher: %v", err)
	}
	statusPub, err := NewStatusPublisher(c, StatusPublisherConfig{
		HostID: testHost, ContainerID: testContainer, StreamGeneration: "gen-01",
		Metrics: m, PublishTimeout: 500 * time.Millisecond, Logger: logging.New(logs, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewStatusPublisher: %v", err)
	}

	q, err := stream.NewPublishQueue(stream.PublishQueueConfig{
		Key:      stream.Key{HostID: testHost, ContainerID: testContainer, StreamGeneration: "gen-01"},
		MaxBytes: maxBytes, Sink: logPub.Publish, Warn: statusPub.Publish,
		Metrics: m, WarnRetry: 50 * time.Millisecond, Logger: logging.New(logs, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewPublishQueue: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pump := make(chan error, 1)
	go func() { pump <- q.Run(ctx) }()

	// The outage. ReconnectBufSize(-1) means a publish on a dead connection is refused at
	// once, so the queue fills from the producer side, never from buffered library state.
	s.Shutdown()
	s.WaitForShutdown()
	for deadline := time.Now().Add(5 * time.Second); c.Connected(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the client never noticed the server was gone")
		}
	}

	var worst, peak int
	var slowest time.Duration
	for i := 0; i < batches; i++ {
		b := batch(fmt.Sprintf("b%031x", i+100), 4, 64)
		b.FirstSequence, b.LastSequence = uint64(i)*4, uint64(i)*4+3 //nolint:gosec // G115: test fixture
		size := proto.Size(b)
		start := time.Now()
		if err := q.Enqueue(ctx, b); err != nil {
			t.Fatalf("enqueue %d during the outage: %v\n%s", i, err, logs)
		}
		if d := time.Since(start); d > slowest {
			slowest = d
		}
		if held := q.Bytes(); held > peak {
			peak, worst = held, size
		}
		if q.Bytes() > maxBytes+size {
			t.Fatalf("queue holds %d bytes after enqueue %d, want at most the bound %d plus one batch",
				q.Bytes(), i, maxBytes)
		}
	}
	dropped, overflows := q.Dropped()
	if dropped == 0 || overflows == 0 {
		t.Fatalf("nothing was dropped over %d batches against a stopped broker: the bound did not hold", batches)
	}
	if m.LogEntriesDroppedTotal.Value() < dropped || m.QueueOverflowTotal.Value() != overflows {
		t.Errorf("log_entries_dropped_total/queue_overflow_total = %d/%d, want at least %d and exactly %d",
			m.LogEntriesDroppedTotal.Value(), m.QueueOverflowTotal.Value(), dropped, overflows)
	}
	t.Logf("%d batches through a stopped broker: peak %d bytes held (bound %d, largest batch %d), "+
		"%d entries dropped over %d overflows, slowest Enqueue %v",
		batches, peak, maxBytes, worst, dropped, overflows, slowest)

	// NATS returns: same port, same JetStream store, so OBS_EVENTS is the stream that was
	// there before rather than a fresh one the warning could never reach.
	restarted := startAgentJetStream(t, s.ids, port, storeDir)
	for deadline := time.Now().Add(20 * time.Second); !c.Connected(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the client never reconnected after the server came back\n%s", logs)
		}
	}
	events := openStream(t, restarted, streamEvents)

	var stored *messagingv1.StreamStatus
	for deadline := time.Now().Add(30 * time.Second); stored == nil; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no stream_warning reached %s within 30s of NATS returning\n%s", streamEvents, logs)
		}
		ictx, icancel := context.WithTimeout(context.Background(), 2*time.Second)
		info, err := events.Info(ictx)
		icancel()
		if err != nil || info.State.Msgs == 0 {
			continue
		}
		gctx, gcancel := context.WithTimeout(context.Background(), 2*time.Second)
		raw, err := events.GetMsg(gctx, info.State.FirstSeq)
		gcancel()
		if err != nil {
			continue
		}
		var msg messagingv1.StreamStatus
		if err := proto.Unmarshal(raw.Data, &msg); err != nil {
			t.Fatalf("the stored status does not decode: %v", err)
		}
		if raw.Subject != statusSubject(t, testContainer) {
			t.Fatalf("stored subject %q, want %q", raw.Subject, statusSubject(t, testContainer))
		}
		if got := raw.Header.Get(jetstream.MsgIDHeader); got != msg.GetStatusId() {
			t.Fatalf("%s header %q, want the status_id %q", jetstream.MsgIDHeader, got, msg.GetStatusId())
		}
		stored = &msg
	}

	warning := stored.GetWarning()
	if warning == nil {
		t.Fatalf("the delivered status carries %T, want a StreamWarning", stored.GetKind())
	}
	if warning.GetReason() != messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED ||
		warning.GetDroppedEntries() == 0 {
		t.Errorf("warning %v, want reason MESSAGES_DROPPED with a non-zero dropped_entries", warning)
	}
	if stored.GetHostId() != testHost || stored.GetContainerId() != testContainer ||
		stored.GetStreamGeneration() != "gen-01" || stored.GetStreamType() != "logs" {
		t.Errorf("the warning does not carry the source's identity: %v", stored)
	}
	if warning.GetLastDroppedSequence() < warning.GetFirstDroppedSequence() {
		t.Errorf("dropped sequence span %d..%d is inverted",
			warning.GetFirstDroppedSequence(), warning.GetLastDroppedSequence())
	}
	t.Logf("after NATS returned: stream_warning %s carried dropped_entries=%d over sequences %d..%d",
		stored.GetStatusId(), warning.GetDroppedEntries(),
		warning.GetFirstDroppedSequence(), warning.GetLastDroppedSequence())

	cancel()
	if err := <-pump; !errors.Is(err, context.Canceled) {
		t.Errorf("the pump returned %v on a cancelled context, want context.Canceled", err)
	}
}
