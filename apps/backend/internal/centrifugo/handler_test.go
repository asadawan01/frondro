package centrifugo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// srcOf is the verified subject identity a consumer hands a handler for the fixtures' host and
// container (spec L1-M1-B02 D3). An events subject carries no container.
func srcOf(kind subjects.Kind) subjects.Telemetry {
	src := subjects.Telemetry{Kind: kind, HostID: testHostID, ContainerID: testContainerID}
	if kind == subjects.KindEvents {
		src.ContainerID = ""
	}
	return src
}

// T1 (spec L1-M1-B02) — D3: each of the four handlers publishes on the channel of the src it is
// handed. src is host_02's and every payload names host_01, so a handler that still read the
// payload's ids would publish into host_01's channel (AC3).
func TestHandlersRouteBySubjectIdentity(t *testing.T) {
	const host2 = "host_02"
	c2 := strings.Repeat("2", 64)
	src := func(kind subjects.Kind, containerID string) subjects.Telemetry {
		return subjects.Telemetry{Kind: kind, HostID: host2, ContainerID: containerID}
	}
	stopped := messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED
	for _, tc := range []struct {
		name               string
		publish            func(context.Context, *Client) error
		subject, byPayload string
	}{
		{"log_batch", func(ctx context.Context, c *Client) error {
			return NewLogBatchHandler(c, nil)(ctx, src(subjects.KindLogs, c2),
				protoBatch(protoEntry(1, 0, messagingv1.LogEntry_STREAM_STDOUT, []byte("line"))), testMetadata())
		}, LogsChannel(host2, c2), LogsChannel(testHostID, testContainerID)},
		{"docker_event", func(ctx context.Context, c *Client) error {
			return NewDockerEventHandler(c, nil)(ctx, src(subjects.KindEvents, ""), protoEvent("die"), testMetadata())
		}, EventsChannel(host2), EventsChannel(testHostID)},
		{"stats_stream_status", func(ctx context.Context, c *Client) error {
			return NewStreamStatusHandler(c, nil)(ctx, src(subjects.KindStreamStatus, c2),
				withStreamType(protoState(stopped), "stats"), testMetadata())
		}, StatsChannel(host2, c2), StatsChannel(testHostID, testContainerID)},
		{"stats_sample", func(ctx context.Context, c *Client) error {
			return NewStatsHandler(c, nil)(ctx, src(subjects.KindStats, c2), protoStats(rate(0.33), nil, nil))
		}, StatsChannel(host2, c2), StatsChannel(testHostID, testContainerID)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newPublishServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := tc.publish(ctx, srv.client("ok", testKey)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			if n := srv.count(); n != 1 {
				t.Fatalf("%d publishes, want exactly 1", n)
			}
			if got := srv.last(t).channel; got != tc.subject {
				t.Errorf("published to %q, want the subject's %q, never the payload's %q", got, tc.subject, tc.byPayload)
			}
		})
	}
}

// testMetadata is the JetStream metadata the consumer hands the handler. Nothing reachable
// from it may enter a browser payload (D10, invariant 2).
func testMetadata() *natsjs.MsgMetadata {
	return &natsjs.MsgMetadata{
		Sequence: natsjs.SequencePair{Stream: 987654321, Consumer: 42}, NumDelivered: 2,
		Timestamp: time.Now(), Stream: "OBS_LOGS", Consumer: "backend-realtime-logs",
	}
}

// T11 — the handler is the value the consumer's ack decision reads: nil after the batch
// reached Centrifugo on its own channel, an error when the budget is exhausted so the message
// naks and B06's guard records nothing (spec AC1, AC4; MVP_SCOPE.md:263).
func TestLogBatchHandlerAckSemantics(t *testing.T) {
	b := protoBatch(
		protoEntry(101, time.Now().UnixNano(), messagingv1.LogEntry_STREAM_STDOUT, []byte("request started")),
		protoEntry(102, 0, messagingv1.LogEntry_STREAM_STDERR, []byte{0xFF}))

	srv := newPublishServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := NewLogBatchHandler(srv.client("ok", testKey), nil)(ctx, srcOf(subjects.KindLogs), b, testMetadata()); err != nil {
		t.Fatalf("handler on a successful publish: %v, want nil so the consumer acks", err)
	}
	call := srv.last(t)
	if want := LogsChannel(testHostID, testContainerID); call.channel != want {
		t.Errorf("published to %q, want %q", call.channel, want)
	}
	want, err := json.Marshal(LogBatchEnvelope(b))
	if err != nil {
		t.Fatalf("marshalling the envelope: %v", err)
	}
	if string(call.data) != string(want) {
		t.Errorf("payload = %s, want the §40 envelope %s", call.data, want)
	}
	// The metadata is accepted and never read: the stream sequence must not be in the payload.
	if strings.Contains(string(call.data), "987654321") {
		t.Errorf("payload carries the JetStream stream sequence: %s", call.data)
	}

	failing := newPublishServer(t)
	if err := NewLogBatchHandler(failing.client("server_error", testKey), nil)(ctx, srcOf(subjects.KindLogs), b, testMetadata()); err == nil {
		t.Error("handler on an exhausted budget returned nil: the batch would ack unpublished")
	}
}

// T12 — a batch redelivery can never repair is terminal, not transient: it is logged once and
// acked without a publish, because an error would spend every delivery of the bounded
// BACKEND_JETSTREAM_MAX_DELIVER for nothing (spec AC4, D12). The identity rows empty src, the
// subject's, since L1-M1-B02 D5.
func TestLogBatchHandlerTerminalBatch(t *testing.T) {
	full := protoBatch(protoEntry(1, 0, messagingv1.LogEntry_STREAM_STDOUT, []byte("line")))
	for _, tc := range []struct {
		name string
		mut  func(*subjects.Telemetry, *messagingv1.LogBatch)
	}{
		{"empty_subject_host", func(src *subjects.Telemetry, _ *messagingv1.LogBatch) { src.HostID = "" }},
		{"empty_subject_container", func(src *subjects.Telemetry, _ *messagingv1.LogBatch) { src.ContainerID = "" }},
		{"no_batch_id", func(_ *subjects.Telemetry, b *messagingv1.LogBatch) { b.BatchId = "" }},
		{"no_entries", func(_ *subjects.Telemetry, b *messagingv1.LogBatch) { b.Entries = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := protoBatch(full.GetEntries()...)
			b.HostId, b.ContainerId, b.BatchId = full.GetHostId(), full.GetContainerId(), full.GetBatchId()
			src := srcOf(subjects.KindLogs)
			tc.mut(&src, b)

			srv := newPublishServer(t)
			c := srv.client("ok", testKey)
			m := metrics.NewBackend()
			c.PublishErrors = m.CentrifugoPublishErrorsTotal
			var logged bytes.Buffer

			err := NewLogBatchHandler(c, logging.New(&logged, slog.LevelDebug))(
				context.Background(), src, b, testMetadata())
			switch {
			case err != nil:
				t.Errorf("handler returned %v, want nil so the message acks", err)
			case srv.count() != 0:
				t.Errorf("%d publish requests, want none", srv.count())
			case m.CentrifugoPublishErrorsTotal.Value() != 0:
				t.Errorf("centrifugo_publish_errors_total = %d, want 0: nothing was attempted",
					m.CentrifugoPublishErrorsTotal.Value())
			case strings.Count(logged.String(), `"level":"ERROR"`) != 1:
				t.Errorf("want exactly one Error line, got: %s", logged.String())
			}
		})
	}
}

// C2 (spec L1-M2-B09) — the three JetStream handlers carry Centrifugo's refusal to the durable as
// jetstream.ErrTerminal, and nothing else does: a refused publish (code 102) is ErrTerminal and
// still ErrAPI, while a 5xx comes back after the whole retry budget without ErrTerminal, so the
// durable retries it (AC5; D8).
func TestHandlersMarkRejectedPublishesTerminal(t *testing.T) {
	ended := messagingv1.StreamState_STREAM_STATE_ENDED
	for _, tc := range []struct {
		name    string
		publish func(context.Context, *Client) error
	}{
		{"log_batch", func(ctx context.Context, c *Client) error {
			return NewLogBatchHandler(c, nil)(ctx, srcOf(subjects.KindLogs),
				protoBatch(protoEntry(1, 0, messagingv1.LogEntry_STREAM_STDOUT, []byte("line"))), testMetadata())
		}},
		{"docker_event", func(ctx context.Context, c *Client) error {
			return NewDockerEventHandler(c, nil)(ctx, srcOf(subjects.KindEvents), protoEvent("die"), testMetadata())
		}},
		{"stream_status", func(ctx context.Context, c *Client) error {
			return NewStreamStatusHandler(c, nil)(ctx, srcOf(subjects.KindStreamStatus),
				withStreamType(protoState(ended), "logs"), testMetadata())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			refused := newPublishServer(t)
			if err := tc.publish(ctx, refused.client("api_error", testKey)); !errors.Is(err, jetstream.ErrTerminal) || !errors.Is(err, ErrAPI) {
				t.Errorf("refused publish returned %v, want jetstream.ErrTerminal and ErrAPI", err)
			}
			failing := newPublishServer(t)
			if err := tc.publish(ctx, failing.client("server_error", testKey)); err == nil ||
				errors.Is(err, jetstream.ErrTerminal) || failing.count() != DefaultPublishAttempts {
				t.Errorf("5xx publish returned %v after %d requests, want a retryable error after %d",
					err, failing.count(), DefaultPublishAttempts)
			}
		})
	}
}
