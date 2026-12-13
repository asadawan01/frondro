package jetstream

import (
	"context"
	"errors"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// J6 (spec L1-M2-B09) — MaxDeliver is applied in place: both durables already exist, as an earlier
// backend left them (logs unlimited, events 5), and the logs durable has consumed and acked one
// batch. Start under the backend grant upserts MaxDeliver 20 into both, and each keeps its
// creation time and the logs durable its stored position: the acked batch never comes back
// (AC6; D12).
func TestMaxDeliverAppliedToExistingDurable(t *testing.T) {
	s := startJetStream(t, true)
	js := admin(t, s)
	createStream(t, js, StreamLogs, subjects.TelemetryLogsAll)
	createStream(t, js, StreamEvents, subjects.TelemetryEventsAll, subjects.TelemetryStreamStatusAll)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	info := func(stream, consumer string) *natsjs.ConsumerInfo {
		t.Helper()
		cons, err := js.Consumer(ctx, stream, consumer)
		if err != nil {
			t.Fatalf("looking up %s: %v", consumer, err)
		}
		i, err := cons.Info(ctx)
		if err != nil {
			t.Fatalf("%s info: %v", consumer, err)
		}
		return i
	}
	durables := []struct {
		stream, consumer string
		before           int
	}{{StreamLogs, ConsumerLogs, -1}, {StreamEvents, ConsumerEvents, 5}}
	for _, d := range durables {
		if _, err := js.CreateOrUpdateConsumer(ctx, d.stream, natsjs.ConsumerConfig{
			Durable: d.consumer, AckPolicy: natsjs.AckExplicitPolicy, AckWait: DefaultAckWait,
			MaxAckPending: 16, MaxDeliver: d.before,
		}); err != nil {
			t.Fatalf("pre-creating %s: %v", d.consumer, err)
		}
	}
	publishBatch(t, js, "acked-before-the-update", 1)
	cons, err := js.Consumer(ctx, StreamLogs, ConsumerLogs)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := cons.Fetch(1, natsjs.FetchMaxWait(5*time.Second))
	if err != nil {
		t.Fatalf("fetching the pre-update batch: %v", err)
	}
	for m := range batch.Messages() {
		if err := m.DoubleAck(ctx); err != nil {
			t.Fatalf("acking the pre-update batch: %v", err)
		}
	}
	before := map[string]*natsjs.ConsumerInfo{ConsumerLogs: info(StreamLogs, ConsumerLogs), ConsumerEvents: info(StreamEvents, ConsumerEvents)}
	if before[ConsumerLogs].AckFloor.Stream != 1 {
		t.Fatalf("precondition: the logs durable's ack floor is %d, want 1", before[ConsumerLogs].AckFloor.Stream)
	}

	conn := backendConn(t, s, backendUser)
	m := metrics.NewBackend()
	rej, pending := admission.NewRejections(admission.RejectionsConfig{}), NewPendingTracker(m.JetStreamConsumerPending)
	seen := make(chan string, 4)
	logs, err := NewLogsConsumer(conn, LogsConsumerConfig{
		Handler: func(_ context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
			seen <- b.GetBatchId()
			return nil
		},
		Rejections: rej, Membership: registeredOnly(), Metrics: m, Pending: pending,
		MaxAckPending: 16, PullMaxMessages: 8, HostLanes: 8, MaxDeliver: 20, NakDelay: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	events, err := NewEventsConsumer(conn, EventsConsumerConfig{
		Events: func(context.Context, subjects.Telemetry, *messagingv1.DockerEvent, *natsjs.MsgMetadata) error {
			return nil
		},
		Status: func(context.Context, subjects.Telemetry, *messagingv1.StreamStatus, *natsjs.MsgMetadata) error {
			return nil
		},
		Rejections: rej, Membership: registeredOnly(), Metrics: m, Pending: pending,
		MaxAckPending: 16, PullMaxMessages: 8, HostLanes: 8, MaxDeliver: 20, NakDelay: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	startConsumer(t, logs)
	defer stopConsumer(t, logs)
	startEvents(t, events)

	for _, d := range durables {
		after := info(d.stream, d.consumer)
		if after.Config.MaxDeliver != 20 || !after.Created.Equal(before[d.consumer].Created) {
			t.Errorf("%s after Start: max_deliver %d, created %v; want 20 applied in place to the durable created %v",
				d.consumer, after.Config.MaxDeliver, after.Created, before[d.consumer].Created)
		}
	}
	publishBatch(t, js, "after-the-update", 1)
	if id := receive(t, seen, 10*time.Second, "the first batch after the update"); id != "after-the-update" {
		t.Errorf("the handler saw %q first, want after-the-update: the durable lost its stored position", id)
	}
}

// J7 (spec L1-M2-B09) — Stop is bounded by its ctx. With a handler that returns only when its
// context ends and two batches queued behind it on the host's lane, Stop(500ms) stops waiting for
// the lane, cancels the in-flight call, leaves the two never-started batches unsettled, and still
// joins every consumer and lane goroutine before returning (AC7; D17). The drain half, queued
// batches settled before Stop returns, is T11's.
func TestStopDrainsLanesThenJoins(t *testing.T) {
	entered, sawErr := make(chan string, 8), make(chan error, 1)
	c, _, js, _ := harness(t, LogsConsumerConfig{
		Handler: func(ctx context.Context, _ subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
			entered <- b.GetBatchId()
			<-ctx.Done()
			sawErr <- ctx.Err()
			return ctx.Err()
		},
	})
	terms := termAdvisories(t, js, StreamLogs, ConsumerLogs)
	startConsumer(t, c)
	publishBatch(t, js, "in-flight", 1)
	receive(t, entered, 10*time.Second, "the in-flight call")
	publishBatch(t, js, "queued-1", 1)
	publishBatch(t, js, "queued-2", 1)
	awaitInfo(t, js, 10*time.Second, "both queued batches delivered behind the blocked one", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 3 && i.NumPending == 0
	})

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Stop(ctx)
	if elapsed := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || elapsed > 2*time.Second {
		t.Errorf("Stop returned %v after %v, want an error wrapping DeadlineExceeded within 2s", err, elapsed)
	}
	if got := receive(t, sawErr, 2*time.Second, "the in-flight call's context error"); !errors.Is(got, context.Canceled) {
		t.Errorf("the in-flight call saw %v, want context.Canceled", got)
	}
	if n := ownedGoroutines(); n != 0 {
		t.Errorf("%d consumer or lane goroutines still running after Stop returned, want 0", n)
	}
	if extra := drain(entered); len(extra) != 0 {
		t.Errorf("queued batches %v reached the handler after the run context was cancelled", extra)
	}
	if i := consumerInfo(t, js); i.AckFloor.Stream != 0 || len(drain(terms)) != 0 {
		t.Errorf("ack floor %d after Stop, want 0 and no Term: nothing is acked or terminated on a cancelled shutdown", i.AckFloor.Stream)
	}
}
