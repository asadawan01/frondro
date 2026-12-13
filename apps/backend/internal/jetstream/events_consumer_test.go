package jetstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// These cases run the in-process JetStream server of probe_test.go under the real backend grant,
// which is what makes the empty FilterSubject a tested constraint rather than a comment: a
// filtered CREATE would be denied silently and surface as a deadline (spec MVP-M3-B13 D2).

func eventsSubject(t *testing.T) string {
	t.Helper()
	s, err := subjects.TelemetryEvents(testHost)
	if err != nil {
		t.Fatalf("building the events subject: %v", err)
	}
	return s
}

func statusSubject(t *testing.T) string {
	t.Helper()
	s, err := subjects.TelemetryStreamStatus(testHost, testContainer)
	if err != nil {
		t.Fatalf("building the stream status subject: %v", err)
	}
	return s
}

func dockerEvent(id, action string) *messagingv1.DockerEvent {
	return &messagingv1.DockerEvent{
		SchemaVersion: 1, EventId: id, HostId: testHost, ContainerId: testContainer,
		Action: action, TimestampUnixNano: time.Unix(1_700_000_000, 0).UnixNano(),
		ContainerName: "api", Image: "nginx:1.27",
	}
}

func streamState(id string, state messagingv1.StreamState) *messagingv1.StreamStatus {
	return &messagingv1.StreamStatus{
		SchemaVersion: 1, StatusId: id, HostId: testHost, ContainerId: testContainer,
		StreamType: "logs", StreamGeneration: "gen-01",
		TimestampUnixNano: time.Unix(1_700_000_001, 0).UnixNano(),
		Kind:              &messagingv1.StreamStatus_State{State: state},
	}
}

func publishOn(t *testing.T, js natsjs.JetStream, subject string, data []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.Publish(ctx, subject, data); err != nil {
		t.Fatalf("publishing to %s: %v", subject, err)
	}
}

func publishProto(t *testing.T, js natsjs.JetStream, subject string, m proto.Message) {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("marshalling: %v", err)
	}
	publishOn(t, js, subject, data)
}

// eventsHarness starts the server, provisions OBS_EVENTS with both real subject filters and
// builds an EventsConsumer over the backend grant. Zero-valued cfg fields take test defaults.
func eventsHarness(t *testing.T, cfg EventsConsumerConfig) (*EventsConsumer, *metrics.Backend, natsjs.JetStream, *syncBuffer) {
	t.Helper()
	s := startJetStream(t, true)
	js := admin(t, s)
	createStream(t, js, StreamEvents, subjects.TelemetryEventsAll, subjects.TelemetryStreamStatusAll)

	m, logs := metrics.NewBackend(), &syncBuffer{}
	if cfg.Events == nil {
		cfg.Events = func(context.Context, subjects.Telemetry, *messagingv1.DockerEvent, *natsjs.MsgMetadata) error {
			return nil
		}
	}
	if cfg.Status == nil {
		cfg.Status = func(context.Context, subjects.Telemetry, *messagingv1.StreamStatus, *natsjs.MsgMetadata) error {
			return nil
		}
	}
	if cfg.MaxAckPending == 0 {
		cfg.MaxAckPending = 16
	}
	if cfg.PullMaxMessages == 0 {
		cfg.PullMaxMessages = 8
	}
	laneDefaults(&cfg.HostLanes, &cfg.MaxDeliver, &cfg.NakDelay)
	cfg.Metrics, cfg.Pending = m, NewPendingTracker(m.JetStreamConsumerPending)
	cfg.Logger = logging.New(logs, slog.LevelDebug)
	cfg.Rejections = admission.NewRejections(admission.RejectionsConfig{Logger: cfg.Logger})
	if cfg.Membership == nil {
		cfg.Membership = registeredOnly()
	}
	c, err := NewEventsConsumer(backendConn(t, s, backendUser), cfg)
	if err != nil {
		t.Fatalf("NewEventsConsumer: %v", err)
	}
	return c, m, js, logs
}

func startEvents(t *testing.T, c *EventsConsumer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := c.Stop(sctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
}

func eventsInfo(t *testing.T, js natsjs.JetStream) *natsjs.ConsumerInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cons, err := js.Consumer(ctx, StreamEvents, ConsumerEvents)
	if err != nil {
		t.Fatalf("consumer lookup: %v", err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	return info
}

func awaitEventsInfo(t *testing.T, js natsjs.JetStream, within time.Duration, what string, ok func(*natsjs.ConsumerInfo) bool) {
	t.Helper()
	var last *natsjs.ConsumerInfo
	for deadline := time.Now().Add(within); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if last = eventsInfo(t, js); ok(last) {
			return
		}
	}
	t.Fatalf("%s: not true within %v (num_pending %d, num_ack_pending %d)", what, within, last.NumPending, last.NumAckPending)
}

// C1 — the durable exists under the real six-token grant with explicit ack, both invariant-5
// bounds and an EMPTY FilterSubject, and a DockerEvent on the events subject reaches the event
// handler and is acked (spec AC1, AC3, D2).
func TestEventsConsumerDurableAndDelivery(t *testing.T) {
	seen := make(chan string, 8)
	c, _, js, _ := eventsHarness(t, EventsConsumerConfig{
		MaxAckPending: 32, PullMaxMessages: 4,
		Events: func(_ context.Context, _ subjects.Telemetry, e *messagingv1.DockerEvent, _ *natsjs.MsgMetadata) error {
			seen <- e.GetEventId()
			return nil
		},
	})
	startEvents(t, c)

	info := eventsInfo(t, js)
	switch {
	case info.Config.Durable != ConsumerEvents || info.Config.AckPolicy != natsjs.AckExplicitPolicy:
		t.Errorf("durable %q ack policy %v, want %q with explicit ack", info.Config.Durable, info.Config.AckPolicy, ConsumerEvents)
	case info.Config.MaxAckPending != 32:
		t.Errorf("max_ack_pending %d, want 32 (invariant 5: never unlimited)", info.Config.MaxAckPending)
	case info.Config.FilterSubject != "" || len(info.Config.FilterSubjects) != 0:
		t.Errorf("filter %q/%v, want both empty: a filter makes CREATE seven tokens and the grant denies it (D2)",
			info.Config.FilterSubject, info.Config.FilterSubjects)
	case info.Config.AckWait != DefaultAckWait:
		t.Errorf("ack_wait %v, want the explicit default %v", info.Config.AckWait, DefaultAckWait)
	}

	publishProto(t, js, eventsSubject(t), dockerEvent("evt-start-1", "start"))
	if id := receive(t, seen, 10*time.Second, "the lifecycle event"); id != "evt-start-1" {
		t.Errorf("handler saw %q, want evt-start-1", id)
	}
	awaitEventsInfo(t, js, 10*time.Second, "the event acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
}

// C2 — routing is by SUBJECT, never by trial decode. Both roots begin
// `uint32 schema_version = 1; string <id> = 2;`, so unmarshalling a StreamStatus into a
// DockerEvent succeeds and yields a garbage event; only the subject can tell them apart, now through
// the parsed subjects.Kind (spec AC3, D15, §7 gotcha 1; L1-M1-B02 D16).
func TestEventsConsumerRoutesBySubject(t *testing.T) {
	type call struct{ root, id string }
	calls := make(chan call, 8)
	c, _, js, _ := eventsHarness(t, EventsConsumerConfig{
		Events: func(_ context.Context, _ subjects.Telemetry, e *messagingv1.DockerEvent, _ *natsjs.MsgMetadata) error {
			calls <- call{"event", e.GetEventId()}
			return nil
		},
		Status: func(_ context.Context, _ subjects.Telemetry, s *messagingv1.StreamStatus, _ *natsjs.MsgMetadata) error {
			calls <- call{"status", s.GetStatusId()}
			return nil
		},
	})
	startEvents(t, c)

	for _, tc := range []struct {
		name, subject, id, wantRoot string
		payload                     proto.Message
	}{
		{"status_subject_reaches_the_status_handler", statusSubject(t), "status-1", "status",
			streamState("status-1", messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED)},
		{"events_subject_reaches_the_event_handler", eventsSubject(t), "evt-die-1", "event",
			dockerEvent("evt-die-1", "die")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			publishProto(t, js, tc.subject, tc.payload)
			got := receive(t, calls, 10*time.Second, tc.name)
			if got.root != tc.wantRoot || got.id != tc.id {
				t.Errorf("%s handler saw %q, want the %s handler to see %q", got.root, got.id, tc.wantRoot, tc.id)
			}
		})
	}
	awaitEventsInfo(t, js, 10*time.Second, "both messages acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
}

// C3 — a retryable handler error is redelivered as delivery 2 no sooner than NakDelay after the
// failure returned (spec L1-M2-B09 AC1, AC4), which is what makes "ack only after the Centrifugo
// publish succeeds" survive a publish failure; the redelivery acks and the redelivery counter
// moves once (spec AC1, AC3).
func TestEventsHandlerErrorRedelivers(t *testing.T) {
	const nakDelay = 500 * time.Millisecond
	type delivery struct {
		id      string
		n       uint64
		entered time.Time
	}
	deliveries := make(chan delivery, 8)
	var calls atomic.Int32
	var firstReturned atomic.Int64
	c, m, js, _ := eventsHarness(t, EventsConsumerConfig{
		AckWait: 5 * time.Second, NakDelay: nakDelay,
		Events: func(_ context.Context, _ subjects.Telemetry, e *messagingv1.DockerEvent, md *natsjs.MsgMetadata) error {
			deliveries <- delivery{e.GetEventId(), md.NumDelivered, time.Now()}
			if calls.Add(1) == 1 {
				firstReturned.Store(time.Now().UnixNano())
				return errors.New("centrifugo unavailable for the first publish")
			}
			return nil
		},
	})
	startEvents(t, c)

	publishProto(t, js, eventsSubject(t), dockerEvent("evt-redelivered", "restart"))
	first := receive(t, deliveries, 10*time.Second, "the first delivery")
	second := receive(t, deliveries, 10*time.Second, "the redelivery")
	if first.id != "evt-redelivered" || first.n != 1 || second.id != first.id || second.n != 2 {
		t.Errorf("deliveries %+v then %+v, want the same event_id with num_delivered 1 then 2", first, second)
	}
	if gap := second.entered.Sub(time.Unix(0, firstReturned.Load())); gap < nakDelay-50*time.Millisecond {
		t.Errorf("the redelivery entered %v after the failure returned, want at least NakDelay %v", gap, nakDelay)
	}
	awaitEventsInfo(t, js, 10*time.Second, "the redelivery acked", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
	if got := m.JetStreamConsumerRedeliveriesTotal.Value(); got != 1 {
		t.Errorf("jetstream_consumer_redeliveries_total = %d, want exactly 1", got)
	}
}

// C4 — the terminal branch this task builds: a payload that is not its subject's root is
// Termed, never reaches a handler and never redelivers, so a poison message never spends the
// durable's deliveries (spec AC3).
func TestUndecodableEventIsTerminated(t *testing.T) {
	seen := make(chan string, 8)
	c, _, js, logs := eventsHarness(t, EventsConsumerConfig{
		AckWait: 500 * time.Millisecond,
		Events: func(_ context.Context, _ subjects.Telemetry, e *messagingv1.DockerEvent, _ *natsjs.MsgMetadata) error {
			seen <- e.GetEventId()
			return nil
		},
	})
	startEvents(t, c)

	publishOn(t, js, eventsSubject(t), []byte{0xff, 0xff, 0xff, 0xff, 0xff}) // the tag varint overflows
	publishProto(t, js, eventsSubject(t), dockerEvent("evt-after-poison", "stop"))

	if id := receive(t, seen, 10*time.Second, "the event after the poison message"); id != "evt-after-poison" {
		t.Fatalf("handler saw %q, want only evt-after-poison", id)
	}
	// Two AckWait windows: a Term that did not take would have redelivered and logged again.
	time.Sleep(1500 * time.Millisecond)
	if n := records(logs, "undecodable OBS_EVENTS payload terminated"); n != 1 {
		t.Errorf("%d undecodable-payload error records after two AckWait windows, want exactly 1", n)
	}
	select {
	case id := <-seen:
		t.Errorf("handler was called again with %q; an undecodable payload must never reach it", id)
	default:
	}
	awaitEventsInfo(t, js, 10*time.Second, "the stream fully consumed", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
}

// C5 — invariant 5's enforcement point: the constructor refuses an unbounded or unreachable
// pair, and refuses a missing collaborator, before any I/O happens (spec AC3).
func TestNewEventsConsumerRejectsUnboundedConfig(t *testing.T) {
	nc := backendConn(t, startJetStream(t, true), backendUser)
	m := metrics.NewBackend()
	ok := EventsConsumerConfig{
		Events: func(context.Context, subjects.Telemetry, *messagingv1.DockerEvent, *natsjs.MsgMetadata) error {
			return nil
		},
		Status: func(context.Context, subjects.Telemetry, *messagingv1.StreamStatus, *natsjs.MsgMetadata) error {
			return nil
		},
		Metrics: m, Pending: NewPendingTracker(m.JetStreamConsumerPending),
		Rejections:    admission.NewRejections(admission.RejectionsConfig{}),
		Membership:    registeredOnly(),
		MaxAckPending: 16, PullMaxMessages: 8, HostLanes: 8, MaxDeliver: 20, NakDelay: time.Second,
	}
	for _, tc := range []struct {
		name   string
		mutate func(*EventsConsumerConfig)
	}{
		{"no_event_handler", func(c *EventsConsumerConfig) { c.Events = nil }},
		{"no_status_handler", func(c *EventsConsumerConfig) { c.Status = nil }},
		{"no_pending_tracker", func(c *EventsConsumerConfig) { c.Pending = nil }},
		{"max_ack_pending_below_one", func(c *EventsConsumerConfig) { c.MaxAckPending = 0 }},
		{"pull_max_messages_below_one", func(c *EventsConsumerConfig) { c.PullMaxMessages = 0 }},
		{"pull_max_messages_above_max_ack_pending", func(c *EventsConsumerConfig) { c.PullMaxMessages = 17 }},
		// spec L1-M2-B09 D18: the lane bounds go through the logs consumer's checkLaneBounds,
		// whose three rows are in TestNewLogsConsumerValidation; this row proves the wiring.
		{"nak_delay_zero", func(c *EventsConsumerConfig) { c.NakDelay = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ok
			tc.mutate(&cfg)
			if c, err := NewEventsConsumer(nc, cfg); err == nil {
				t.Errorf("NewEventsConsumer accepted %s and returned %v, want an error", tc.name, c)
			}
		})
	}
	if _, err := NewEventsConsumer(nil, ok); err == nil {
		t.Error("NewEventsConsumer accepted a nil connection, want an error")
	}
	if _, err := NewEventsConsumer(nc, ok); err != nil {
		t.Errorf("NewEventsConsumer rejected a valid configuration: %v", err)
	}
}

// T3 (spec L1-M1-B02) — invariant 8 on OBS_EVENTS: an event naming another host and a stream
// status naming another container are counted and Termed once before either handler, and the
// next legitimate message of the same root still arrives (AC1, AC2, AC4; D1, D2, D5).
func TestRejectedEventsAreTerminatedAndCounted(t *testing.T) {
	events := func(hostID, _ string) (string, error) { return subjects.TelemetryEvents(hostID) }
	spoofStatus := streamState("status-spoof", messagingv1.StreamState_STREAM_STATE_ENDED)
	spoofStatus.HostId = spoofHost // its own host, and host_01's container
	for _, row := range []struct {
		name         string
		build        func(string, string) (string, error)
		spoof        proto.Message
		legitSubject string
		legit        proto.Message
		want         subjects.Telemetry
		reason       admission.Reason
	}{
		{"event_names_another_host", events, dockerEvent("evt-spoof", "die"), eventsSubject(t), dockerEvent("evt-legit", "die"),
			subjects.Telemetry{Kind: subjects.KindEvents, HostID: testHost}, admission.ReasonHostMismatch},
		{"status_names_another_container", subjects.TelemetryStreamStatus, spoofStatus, statusSubject(t),
			streamState("status-legit", messagingv1.StreamState_STREAM_STATE_ENDED),
			subjects.Telemetry{Kind: subjects.KindStreamStatus, HostID: testHost, ContainerID: testContainer},
			admission.ReasonContainerMismatch},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := make(chan subjects.Telemetry, 4)
			c, _, js, logs := eventsHarness(t, EventsConsumerConfig{AckWait: 500 * time.Millisecond,
				Events: func(_ context.Context, src subjects.Telemetry, _ *messagingv1.DockerEvent, _ *natsjs.MsgMetadata) error {
					got <- src
					return nil
				},
				Status: func(_ context.Context, src subjects.Telemetry, _ *messagingv1.StreamStatus, _ *natsjs.MsgMetadata) error {
					got <- src
					return nil
				},
			})
			startEvents(t, c)
			adv := termAdvisories(t, js, StreamEvents, ConsumerEvents)

			seq := publishSeq(t, js, spoofSubject(t, row.build, false), row.spoof)
			publishProto(t, js, row.legitSubject, row.legit)
			if src := receive(t, got, 10*time.Second, "the legitimate message"); src != row.want {
				t.Errorf("the handler's first call carried src %+v, want the legitimate %+v", src, row.want)
			}
			assertRejected(t, adv, seq, func() *natsjs.ConsumerInfo { return eventsInfo(t, js) },
				c.cfg.Rejections, logs, spoofHost, row.reason)
			select {
			case src := <-got:
				t.Errorf("a handler was called again with %+v: a rejection never reaches it", src)
			default:
			}
		})
	}
}

// T6 (spec L1-M1-B03) — on OBS_EVENTS, a consistent event or stream status from unregistered
// host_02 is counted and settled by exactly one Ack before either handler, and the next
// legitimate message of the same root still arrives (AC1, AC2; D1, D2, D5).
func TestUnregisteredEventsAreAckedAndCounted(t *testing.T) {
	events := func(hostID, _ string) (string, error) { return subjects.TelemetryEvents(hostID) }
	event := dockerEvent("evt-unregistered", "die")
	event.HostId, event.ContainerId = spoofHost, spoofContainer
	status := streamState("status-unregistered", messagingv1.StreamState_STREAM_STATE_ENDED)
	status.HostId, status.ContainerId = spoofHost, spoofContainer
	for _, row := range []struct {
		name         string
		build        func(string, string) (string, error)
		unregistered proto.Message
		legitSubject string
		legit        proto.Message
		want         subjects.Telemetry
	}{
		{"docker_event", events, event, eventsSubject(t), dockerEvent("evt-legit", "die"),
			subjects.Telemetry{Kind: subjects.KindEvents, HostID: testHost}},
		{"stream_status", subjects.TelemetryStreamStatus, status, statusSubject(t),
			streamState("status-legit", messagingv1.StreamState_STREAM_STATE_ENDED),
			subjects.Telemetry{Kind: subjects.KindStreamStatus, HostID: testHost, ContainerID: testContainer}},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := make(chan subjects.Telemetry, 4)
			c, _, js, logs := eventsHarness(t, EventsConsumerConfig{AckWait: 500 * time.Millisecond,
				Events: func(_ context.Context, src subjects.Telemetry, _ *messagingv1.DockerEvent, _ *natsjs.MsgMetadata) error {
					got <- src
					return nil
				},
				Status: func(_ context.Context, src subjects.Telemetry, _ *messagingv1.StreamStatus, _ *natsjs.MsgMetadata) error {
					got <- src
					return nil
				},
			})
			startEvents(t, c)
			adv := termAdvisories(t, js, StreamEvents, ConsumerEvents)

			publishSeq(t, js, spoofSubject(t, row.build, false), row.unregistered)
			publishProto(t, js, row.legitSubject, row.legit)
			if src := receive(t, got, 10*time.Second, "the legitimate message"); src != row.want {
				t.Errorf("the handler's first call carried src %+v, want the legitimate %+v", src, row.want)
			}
			assertAcked(t, adv, func() *natsjs.ConsumerInfo { return eventsInfo(t, js) }, c.cfg.Rejections, logs)
			select {
			case src := <-got:
				t.Errorf("a handler was called again with %+v: unregistered telemetry never reaches it", src)
			default:
			}
		})
	}
}

// E1 (spec L1-M2-B09) — the events durable has its own host lanes: host_02's refused event is
// Termed on its first delivery and counted as publish_rejected under host_02, and while host_02's
// stream status is stuck in its lane, host_01's event is handled and acked (AC1, AC2, AC4).
func TestEventsLanesIsolateHostsAndTerminatePoison(t *testing.T) {
	requireSeparateLanes(t, 8)
	gate, host1, host2 := make(chan struct{}), make(chan string, 4), make(chan string, 4)
	c, _, js, _ := eventsHarness(t, EventsConsumerConfig{Membership: twoHosts(),
		Events: func(_ context.Context, src subjects.Telemetry, e *messagingv1.DockerEvent, _ *natsjs.MsgMetadata) error {
			if src.HostID == spoofHost {
				return fmt.Errorf("%w: %w", ErrTerminal, errors.New("centrifugo refused the publish"))
			}
			host1 <- e.GetEventId()
			return nil
		},
		Status: func(_ context.Context, _ subjects.Telemetry, s *messagingv1.StreamStatus, _ *natsjs.MsgMetadata) error {
			host2 <- s.GetStatusId()
			<-gate
			return nil
		},
	})
	startEvents(t, c)
	terms := termAdvisories(t, js, StreamEvents, ConsumerEvents)

	poison := dockerEvent("evt-poison", "die")
	poison.HostId, poison.ContainerId = spoofHost, spoofContainer
	poisonSubject, err := subjects.TelemetryEvents(spoofHost)
	if err != nil {
		t.Fatal(err)
	}
	seq := publishSeq(t, js, poisonSubject, poison)
	if a := receive(t, terms, 10*time.Second, "the refused event's MSG_TERMINATED"); a.StreamSeq != seq || a.Deliveries != 1 {
		t.Errorf("MSG_TERMINATED for stream_seq %d after %d deliveries, want %d after 1", a.StreamSeq, a.Deliveries, seq)
	}
	if got := c.cfg.Rejections.Count(spoofHost, admission.ReasonPublishRejected); got != 1 {
		t.Errorf("Count(%s, publish_rejected) = %d, want 1", spoofHost, got)
	}

	status := streamState("status-stuck", messagingv1.StreamState_STREAM_STATE_ENDED)
	status.HostId, status.ContainerId = spoofHost, spoofContainer
	publishProto(t, js, spoofSubject(t, subjects.TelemetryStreamStatus, false), status)
	receive(t, host2, 10*time.Second, "host_02's stream status, which blocks")
	publishProto(t, js, eventsSubject(t), dockerEvent("evt-host01", "start"))
	if id := receive(t, host1, 10*time.Second, "host_01's event while host_02's lane is stuck"); id != "evt-host01" {
		t.Errorf("host_01's handler saw %q, want evt-host01", id)
	}
	awaitEventsInfo(t, js, 10*time.Second, "host_01's event acked while host_02's status waits", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 1 && i.NumPending == 0
	})
	close(gate)
	awaitEventsInfo(t, js, 10*time.Second, "host_02's status acked once released", func(i *natsjs.ConsumerInfo) bool {
		return i.NumAckPending == 0 && i.NumPending == 0
	})
}
