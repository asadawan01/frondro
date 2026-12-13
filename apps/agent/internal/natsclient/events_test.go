package natsclient

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The event path shares status_test.go's fixture: an in-process JetStream server with the
// agent's real grants (deploy/nats/permissions.json agent_template), carrying OBS_EVENTS with
// both of its subjects. No compose, no Docker and no network beyond loopback.

const testGeneration = "gen-01"

// eventsSubject is the agent's events grant and the subject every DockerEvent lands on. It
// has no container token, so one publisher serves the whole host.
func eventsSubject(t *testing.T) string {
	t.Helper()
	s, err := subjects.TelemetryEvents(testHost)
	if err != nil {
		t.Fatalf("building the events subject: %v", err)
	}
	return s
}

// dockerEvent is one normalized lifecycle event as internal/docker hands it over. event_id is
// a fixture here: its derivation is docker/events_test.go's contract, and what matters on this
// side is only that the same id is the Nats-Msg-Id.
func dockerEvent(eventID, action string) *messagingv1.DockerEvent {
	return &messagingv1.DockerEvent{
		SchemaVersion: 1, EventId: eventID, HostId: testHost, ContainerId: testContainer,
		Action: action, TimestampUnixNano: time.Unix(1_700_000_000, 0).UTC().UnixNano(),
		ContainerName: "web-1", Image: "nginx:1.27",
	}
}

// storedEvents reads every message currently in OBS_EVENTS, in stream order, as its subject
// and its decoded payload.
type storedMessage struct {
	subject string
	msgID   string
	event   *messagingv1.DockerEvent
	status  *messagingv1.StreamStatus
}

func storedEvents(t *testing.T, st jetstream.Stream) []storedMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	out := make([]storedMessage, 0, info.State.Msgs)
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq && info.State.Msgs > 0; seq++ {
		raw, err := st.GetMsg(ctx, seq)
		if err != nil {
			continue // a sequence the stream no longer holds
		}
		m := storedMessage{subject: raw.Subject, msgID: raw.Header.Get(jetstream.MsgIDHeader)}
		if raw.Subject == eventsSubject(t) {
			var e messagingv1.DockerEvent
			if err := proto.Unmarshal(raw.Data, &e); err != nil {
				t.Fatalf("the stored event at seq %d does not decode: %v", seq, err)
			}
			m.event = &e
		} else {
			var s messagingv1.StreamStatus
			if err := proto.Unmarshal(raw.Data, &s); err != nil {
				t.Fatalf("the stored status at seq %d does not decode: %v", seq, err)
			}
			m.status = &s
		}
		out = append(out, m)
	}
	return out
}

func newEventForwarder(t *testing.T, c *Client, cfg EventForwarderConfig, logs *syncBuffer) (*EventForwarder, *metrics.Agent) {
	t.Helper()
	m := metrics.NewAgent()
	cfg.HostID, cfg.Metrics = testHost, m
	cfg.Logger = logging.New(logs, slog.LevelDebug)
	if cfg.RetryMin == 0 {
		cfg.RetryMin = 10 * time.Millisecond
	}
	if cfg.RetryMax == 0 {
		cfg.RetryMax = 50 * time.Millisecond
	}
	f, err := NewEventForwarder(c, cfg)
	if err != nil {
		t.Fatalf("NewEventForwarder: %v", err)
	}
	return f, m
}

// waitForMessages blocks until OBS_EVENTS holds n messages, or fails.
func waitForMessages(t *testing.T, st jetstream.Stream, n uint64, logs *syncBuffer) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		info, err := st.Info(ctx)
		cancel()
		if err == nil && info.State.Msgs >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never reached %d messages\n%s", streamEvents, n, logs)
		}
	}
}

// T6 — the publisher half of invariant 6 and of the dedupe contract (AC5). A DockerEvent
// reaches OBS_EVENTS on the subject packages/subjects builds, through JetStream alone, with
// its event_id as the Nats-Msg-Id — which is what makes a resumed re-read after a daemon
// reconnect store one message rather than two. An event this publisher does not own is a bug
// and publishes nothing.
func TestEventPublisherPublishesToEventsSubject(t *testing.T) {
	s := startAgentJetStream(t, nil, -1, t.TempDir())
	st := createEventsStream(t, s)
	logs := &syncBuffer{}
	m := metrics.NewAgent()
	p, err := NewEventPublisher(agentClient(t, s, 50*time.Millisecond, logs), EventPublisherConfig{
		HostID: testHost, Metrics: m, PublishTimeout: 5 * time.Second, Logger: logging.New(logs, slog.LevelDebug),
	})
	if err != nil {
		t.Fatalf("NewEventPublisher: %v", err)
	}

	sent := dockerEvent("e0000000000000000000000000000001", "start")
	for i := 0; i < 2; i++ {
		if err := p.Publish(context.Background(), sent); err != nil {
			t.Fatalf("Publish %d: %v\n%s", i, err, logs)
		}
	}
	stored := storedEvents(t, st)
	if len(stored) != 1 {
		t.Fatalf("%s holds %d messages after a republish within %v, want 1: event_id must dedupe\n%s",
			streamEvents, len(stored), dedupeWindow, logs)
	}
	if stored[0].subject != eventsSubject(t) {
		t.Errorf("stored subject %q, want %q", stored[0].subject, eventsSubject(t))
	}
	if stored[0].msgID != sent.GetEventId() {
		t.Errorf("%s header %q, want the event_id %q", jetstream.MsgIDHeader, stored[0].msgID, sent.GetEventId())
	}
	if !proto.Equal(stored[0].event, sent) {
		t.Errorf("stored event %v does not round-trip the published one", stored[0].event)
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != 0 {
		t.Errorf("jetstream_publish_errors_total = %d after two good publishes, want 0", got)
	}

	// AC5's last clause, which no wire assertion can reach: the path leaves through JetStream
	// *only*, and it reuses the one StreamStatus publisher rather than building a second.
	// Both are structural, so the source is the evidence (MVP_DESIGN.md §2 invariants 6;
	// spec MVP-M3-A13 D3).
	t.Run("never_reaches_core_nats_and_builds_no_second_status_publisher", func(t *testing.T) {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, "events.go", nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parsing events.go: %v", err)
		}
		reuses := false
		ast.Inspect(file, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.TypeSpec:
				if strings.Contains(v.Name.Name, "StatusPublisher") {
					t.Errorf("events.go:%d declares %s: MVP-M3-A11 built the only StreamStatus "+
						"publisher and this path reuses it", fset.Position(v.Pos()).Line, v.Name.Name)
				}
			case *ast.CallExpr:
				fn, ok := v.Fun.(*ast.SelectorExpr)
				if !ok {
					if id, isIdent := v.Fun.(*ast.Ident); isIdent && id.Name == "NewStatusPublisher" {
						reuses = true
					}
					return true
				}
				// f.c.Publish / p.c.Publish is Client.Publish: Core NATS, fire and forget.
				recv, ok := fn.X.(*ast.SelectorExpr)
				if ok && fn.Sel.Name == "Publish" && recv.Sel.Name == "c" {
					t.Errorf("events.go:%d calls Client.Publish: a DockerEvent and a StreamStatus "+
						"leave only through JetStream (invariant 6)", fset.Position(v.Pos()).Line)
				}
			}
			return true
		})
		if !reuses {
			t.Error("events.go never calls NewStatusPublisher: the stopped status must reuse the " +
				"existing per-container publisher")
		}
	})

	t.Run("rejects_an_event_it_does_not_own", func(t *testing.T) {
		foreign := dockerEvent("e0000000000000000000000000000002", "start")
		foreign.HostId = "host_02"
		rows := []struct {
			name string
			e    *messagingv1.DockerEvent
		}{
			{"nil_event", nil},
			{"empty_event_id", dockerEvent("", "start")},
			{"foreign_host_id", foreign},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				if err := p.Publish(context.Background(), r.e); !errors.Is(err, ErrEventMismatch) {
					t.Fatalf("Publish = %v, want ErrEventMismatch", err)
				}
			})
		}
		if after := storedEvents(t, st); len(after) != 1 {
			t.Errorf("%s holds %d messages, want 1: a mismatched event publishes nothing", streamEvents, len(after))
		}
		if got := m.JetStreamPublishErrorsTotal.Value(); got != 0 {
			t.Errorf("jetstream_publish_errors_total = %d, want 0: a caller error is not a transport failure", got)
		}
	})
}

// T7 — the Done when clause's first line (AC1): starting, stopping and restarting a container
// puts the corresponding events on OBS_EVENTS, in order, each carrying the identity fields the
// backend deduplicates on. Run ends when its source does, and returns nil doing so.
func TestEventForwarderPublishesLifecycleEvents(t *testing.T) {
	s := startAgentJetStream(t, nil, -1, t.TempDir())
	st := createEventsStream(t, s)
	logs := &syncBuffer{}
	src := make(chan *messagingv1.DockerEvent, 4)
	f, m := newEventForwarder(t, agentClient(t, s, 50*time.Millisecond, logs),
		EventForwarderConfig{Source: src}, logs)

	done := make(chan error, 1)
	go func() { done <- f.Run(context.Background()) }()

	actions := []string{"start", "stop", "restart"}
	for i, a := range actions {
		src <- dockerEvent(fmt.Sprintf("e0000000000000000000000000000%03d", i+1), a)
	}
	waitForMessages(t, st, 3, logs)
	close(src)

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run returned %v when its source closed, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("Run did not return when its source closed\n%s", logs)
	}

	stored := storedEvents(t, st)
	if len(stored) != 3 {
		t.Fatalf("%s holds %d messages, want 3\n%s", streamEvents, len(stored), logs)
	}
	for i, want := range actions {
		got := stored[i]
		if got.subject != eventsSubject(t) || got.event == nil {
			t.Fatalf("message %d is %q / %v, want a DockerEvent on %q", i, got.subject, got.status, eventsSubject(t))
		}
		if got.event.GetAction() != want {
			t.Errorf("message %d carries action %q, want %q: the forwarder reordered the daemon's events",
				i, got.event.GetAction(), want)
		}
		if got.msgID != got.event.GetEventId() || got.event.GetHostId() != testHost ||
			got.event.GetContainerId() != testContainer || got.event.GetSchemaVersion() != 1 {
			t.Errorf("message %d lost its identity: msg-id %q, event %v", i, got.msgID, got.event)
		}
	}
	if got := m.JetStreamPublishErrorsTotal.Value(); got != 0 {
		t.Errorf("jetstream_publish_errors_total = %d over three clean publishes, want 0", got)
	}
}

// T8 — the Done when clause's third line (AC4, D1/D3/D5/D11): a container dying while a log
// stream is live also gets a stream-ended StreamStatus, so the UI can tell "the container
// stopped" from "the connection dropped". The state is CONTAINER_STOPPED, never ENDED, and the
// status_id is derived with a *different* domain from the event_id: Nats-Msg-Id dedupe is per
// stream and OBS_EVENTS carries both subjects, so a reused id would make the status a silent
// no-op that stores nothing.
//
// T8′ (A15) — since MVP-M6-A15 the lookup is one-shot for a reaped generation (D5), so how
// often forward consults it is load-bearing: once per die, never for any other action.
func TestEventForwarderEmitsContainerStoppedOnDie(t *testing.T) {
	live := func(containerID string) (string, bool) {
		if containerID == testContainer {
			return testGeneration, true
		}
		return "", false
	}
	none := func(string) (string, bool) { return "", false }

	rows := []struct {
		name       string
		id         string
		action     string
		generation func(string) (string, bool)
		wantStatus bool
		wantCalls  int64 // LogGeneration calls by the time the first event is stored
	}{
		{"die_with_a_live_log_stream", "0a", "die", live, true, 1},
		{"die_with_no_live_stream", "0b", "die", none, false, 1},
		{"stop_with_a_live_log_stream", "0c", "stop", live, false, 0},
		{"die_with_no_generation_lookup", "0d", "die", nil, false, 0},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			s := startAgentJetStream(t, nil, -1, t.TempDir())
			st := createEventsStream(t, s)
			logs := &syncBuffer{}
			src := make(chan *messagingv1.DockerEvent, 2)
			var calls atomic.Int64
			lookup := r.generation
			if lookup != nil {
				lookup = func(id string) (string, bool) { calls.Add(1); return r.generation(id) }
			}
			f, _ := newEventForwarder(t, agentClient(t, s, 50*time.Millisecond, logs),
				EventForwarderConfig{Source: src, LogGeneration: lookup}, logs)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go func() { _ = f.Run(ctx) }()

			e := dockerEvent("e000000000000000000000000000ff"+r.id, r.action)
			want := uint64(1)
			if r.wantStatus {
				want = 2
			}
			src <- e
			waitForMessages(t, st, want, logs)
			// forward resolves before it publishes, so a stored first event means every lookup
			// for it has already happened.
			if got := calls.Load(); got != r.wantCalls {
				t.Errorf("LogGeneration called %d times for one %s, want %d", got, r.action, r.wantCalls)
			}
			// A second, identical die must add nothing: both ids are derived, so the broker
			// answers Duplicate for each.
			src <- e
			time.Sleep(200 * time.Millisecond)

			stored := storedEvents(t, st)
			if uint64(len(stored)) != want {
				t.Fatalf("%s holds %d messages, want %d (replay included)\n%s",
					streamEvents, len(stored), want, logs)
			}
			if stored[0].event == nil || stored[0].event.GetAction() != r.action {
				t.Fatalf("the first message is %v, want the %s DockerEvent", stored[0], r.action)
			}
			if !r.wantStatus {
				return
			}
			// D12: the lifecycle event goes first, so inventory truth is never held up by a
			// status publish.
			status := stored[1].status
			if status == nil {
				t.Fatalf("the second message is %v, want a StreamStatus", stored[1])
			}
			if stored[1].subject != statusSubject(t, testContainer) {
				t.Errorf("status subject %q, want %q", stored[1].subject, statusSubject(t, testContainer))
			}
			if status.GetState() != messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED {
				t.Errorf("status state %v, want CONTAINER_STOPPED: ENDED means the container was "+
					"*not* seen to stop (telemetry.proto:115-116)", status.GetState())
			}
			if status.GetStreamType() != "logs" || status.GetStreamGeneration() != testGeneration ||
				status.GetHostId() != testHost || status.GetContainerId() != testContainer ||
				status.GetSchemaVersion() != 1 {
				t.Errorf("status %v, want host_01's %s on generation %s, stream_type logs",
					status, testContainer[:12], testGeneration)
			}
			if status.GetTimestampUnixNano() != e.GetTimestampUnixNano() {
				t.Errorf("status timestamp %d, want the die's %d",
					status.GetTimestampUnixNano(), e.GetTimestampUnixNano())
			}
			if status.GetStatusId() == e.GetEventId() {
				t.Fatalf("status_id equals the event_id (%s): both land in %s, where Nats-Msg-Id "+
					"dedupe is per stream, so the status publish would store nothing",
					status.GetStatusId(), streamEvents)
			}
			if stored[1].msgID != status.GetStatusId() {
				t.Errorf("%s header %q, want the status_id %q",
					jetstream.MsgIDHeader, stored[1].msgID, status.GetStatusId())
			}
			t.Logf("die %s → event_id %s, status_id %s on generation %s",
				testContainer[:12], e.GetEventId(), status.GetStatusId(), testGeneration)
		})
	}
}

// T9 — the error contract (AC5, D9, invariant 5). A lifecycle event that cannot be published
// is retried with the same derived id until it lands, not counted and dropped the way a log
// batch is: an abandoned event is what makes the backend's inventory of the host permanently
// wrong. The retry is bounded — capped backoff, one event in flight — and a cancelled context
// ends it promptly rather than after the next delay.
func TestEventForwarderRetriesUntilPublished(t *testing.T) {
	storeDir := t.TempDir()
	s := startAgentJetStream(t, nil, -1, storeDir)
	port := serverPort(t, s)
	createEventsStream(t, s)
	logs := &syncBuffer{}
	c := agentClient(t, s, 100*time.Millisecond, logs)
	src := make(chan *messagingv1.DockerEvent, 2)
	f, m := newEventForwarder(t, c, EventForwarderConfig{Source: src}, logs)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := make(chan error, 1)
	go func() { run <- f.Run(ctx) }()

	s.Shutdown()
	s.WaitForShutdown()
	for deadline := time.Now().Add(5 * time.Second); c.Connected(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the client never noticed the server was gone")
		}
	}

	sent := dockerEvent("e0000000000000000000000000000009", "die")
	src <- sent
	var attempts uint64
	for deadline := time.Now().Add(10 * time.Second); attempts < 3; time.Sleep(10 * time.Millisecond) {
		attempts = m.JetStreamPublishErrorsTotal.Value()
		if time.Now().After(deadline) {
			t.Fatalf("only %d publish attempts against a stopped broker: the event was dropped, not retried\n%s",
				attempts, logs)
		}
	}

	// NATS returns on the same port and the same JetStream store, so OBS_EVENTS is the stream
	// that was there before rather than a fresh one the retry could never reach.
	restarted := startAgentJetStream(t, s.ids, port, storeDir)
	for deadline := time.Now().Add(20 * time.Second); !c.Connected(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the client never reconnected after the server came back\n%s", logs)
		}
	}
	st := openStream(t, restarted, streamEvents)
	waitForMessages(t, st, 1, logs)
	time.Sleep(300 * time.Millisecond) // long enough for a second copy to show up, if the retry fanned out
	stored := storedEvents(t, st)
	if len(stored) != 1 {
		t.Fatalf("%s holds %d messages, want exactly 1: the retried event_id must dedupe\n%s",
			streamEvents, len(stored), logs)
	}
	if stored[0].event.GetEventId() != sent.GetEventId() || stored[0].msgID != sent.GetEventId() {
		t.Errorf("stored %v / msg-id %q, want the retried event %q",
			stored[0].event, stored[0].msgID, sent.GetEventId())
	}
	t.Logf("the event survived the outage after %d counted failures and landed exactly once", attempts)

	// Cancelling mid-retry ends Run promptly and publishes nothing more.
	restarted.Shutdown()
	restarted.WaitForShutdown()
	src <- dockerEvent("e0000000000000000000000000000010", "start")
	for deadline := time.Now().Add(10 * time.Second); m.JetStreamPublishErrorsTotal.Value() <= attempts; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the second event was never attempted\n%s", logs)
		}
	}
	start := time.Now()
	cancel()
	select {
	case err := <-run:
		if err != nil {
			t.Errorf("Run returned %v on a cancelled context, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("Run did not return within 10s of the cancel: the retry is not bounded by ctx\n%s", logs)
	}
	t.Logf("Run returned %v after a mid-retry cancel", time.Since(start))
}
