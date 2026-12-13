package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/events"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The events source is driven entirely by scripted daemon messages and a recorded reopen
// delay, so nothing here sleeps: the reader's only clock is the waitFunc seam, and the test's
// records it instead of waiting it out.

const eventContainer = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"

var eventT0 = time.Date(2026, 9, 18, 10, 0, 0, 0, time.UTC)

// message builds one daemon event. Every field the normalizer reads is explicit at the call
// site; everything else stays zero.
func message(action events.Action, at time.Time, attrs map[string]string) events.Message {
	return events.Message{
		Type:     events.ContainerEventType,
		Action:   action,
		Actor:    events.Actor{ID: eventContainer, Attributes: attrs},
		Scope:    "local",
		Time:     at.Unix(),
		TimeNano: at.UnixNano(),
	}
}

func eventsNDJSON(t *testing.T, msgs ...events.Message) []byte {
	t.Helper()
	var buf bytes.Buffer
	for _, m := range msgs {
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("marshalling a daemon event: %v", err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

// eventStep is one scripted subscription: an open that fails, or a body that delivers msgs and
// then ends with endErr. The last step is idle — it never ends, which is what leaves the
// stream running in its steady state so the test can assert how many opens happened.
type eventStep struct {
	openErr error
	msgs    []events.Message
	endErr  error
}

// scriptedOpener plays the steps in order and records the Since of every open, including the
// opens that fail. Once the steps run out it hands back an idle subscription, because a real
// stream never stops reopening.
type scriptedOpener struct {
	steps  []eventStep
	mu     sync.Mutex
	opens  []string
	delays []time.Duration
}

// opened and waited snapshot what the reader goroutine has recorded so far.
func (o *scriptedOpener) opened() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.opens...)
}

func (o *scriptedOpener) waited() []time.Duration {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]time.Duration(nil), o.delays...)
}

func (o *scriptedOpener) open(ctx context.Context, since string) (<-chan events.Message, <-chan error, error) {
	o.mu.Lock()
	o.opens = append(o.opens, since)
	n := len(o.opens)
	o.mu.Unlock()
	msgs := make(chan events.Message)
	errs := make(chan error, 1)
	if n > len(o.steps) {
		go func() { <-ctx.Done(); errs <- ctx.Err() }()
		return msgs, errs, nil
	}
	step := o.steps[n-1]
	if step.openErr != nil {
		return nil, nil, step.openErr
	}
	go func() {
		defer close(errs)
		for _, m := range step.msgs {
			select {
			case msgs <- m:
			case <-ctx.Done():
				errs <- ctx.Err()
				return
			}
		}
		end := step.endErr
		if end == nil {
			end = io.EOF
		}
		errs <- end
	}()
	return msgs, errs, nil
}

// wait records the delay the loop asked for rather than sleeping it.
func (o *scriptedOpener) wait(ctx context.Context, d time.Duration) bool {
	o.mu.Lock()
	o.delays = append(o.delays, d)
	o.mu.Unlock()
	return ctx.Err() == nil
}

func eventOpts() EventOptions {
	o := EventOptions{HostID: logHost, RetryMin: time.Millisecond, RetryMax: 4 * time.Millisecond}
	if err := o.validate(); err != nil {
		panic(err)
	}
	return o
}

// collect takes n events from s, failing rather than hanging if they do not arrive.
func collect(t *testing.T, s *EventStream, n int) []*messagingv1.DockerEvent {
	t.Helper()
	out := make([]*messagingv1.DockerEvent, 0, n)
	for i := 0; i < n; i++ {
		select {
		case e, ok := <-s.Events():
			if !ok {
				t.Fatalf("Events() closed after %d of %d events", i, n)
			}
			out = append(out, e)
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d events arrived", i, n)
		}
	}
	return out
}

// T1 — the whole normalization contract in one table (AC2, spec §6.1). Only the seven
// container actions reach the wire; everything else is dropped, silently and without ending
// the stream. The survivors carry the fields the proto documents, the name without its slash,
// and on a rename the *new* name.
func TestEventStreamNormalizesContainerEvents(t *testing.T) {
	attrs := map[string]string{"name": "web-1", "image": "nginx:1.27"}
	rows := []struct {
		name    string
		in      events.Message
		want    bool
		action  string
		cName   string
		image   string
		wantTS  int64
		wantCID string
	}{
		{name: "create", in: message(events.ActionCreate, eventT0, attrs), want: true, action: "create",
			cName: "web-1", image: "nginx:1.27", wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		{name: "start", in: message(events.ActionStart, eventT0, attrs), want: true, action: "start",
			cName: "web-1", image: "nginx:1.27", wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		{name: "stop", in: message(events.ActionStop, eventT0, attrs), want: true, action: "stop",
			cName: "web-1", image: "nginx:1.27", wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		{name: "die", in: message(events.ActionDie, eventT0, attrs), want: true, action: "die",
			cName: "web-1", image: "nginx:1.27", wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		{name: "destroy", in: message(events.ActionDestroy, eventT0, attrs), want: true, action: "destroy",
			cName: "web-1", image: "nginx:1.27", wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		{name: "restart", in: message(events.ActionRestart, eventT0, attrs), want: true, action: "restart",
			cName: "web-1", image: "nginx:1.27", wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		// telemetry.proto:79 — after a rename the new name is the one on the wire.
		{name: "rename_carries_the_new_name", want: true, action: "rename",
			in:    message(events.ActionRename, eventT0, map[string]string{"name": "web-2", "oldName": "/web-1"}),
			cName: "web-2", wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		{name: "leading_slash_trimmed", want: true, action: "start",
			in:    message(events.ActionStart, eventT0, map[string]string{"name": "/web-1"}),
			cName: "web-1", wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		{name: "missing_image_is_empty", want: true, action: "start",
			in:     message(events.ActionStart, eventT0, map[string]string{"name": "web-1"}),
			cName:  "web-1",
			wantTS: eventT0.UnixNano(), wantCID: eventContainer},
		{name: "time_nano_absent_falls_back_to_time", want: true, action: "start", cName: "web-1",
			in: func() events.Message {
				m := message(events.ActionStart, eventT0, map[string]string{"name": "web-1"})
				m.TimeNano = 0
				return m
			}(),
			wantTS: eventT0.Unix() * int64(time.Second), wantCID: eventContainer},

		{name: "pause_dropped", in: message(events.ActionPause, eventT0, attrs)},
		{name: "unpause_dropped", in: message(events.ActionUnPause, eventT0, attrs)},
		{name: "kill_dropped", in: message(events.ActionKill, eventT0, attrs)},
		{name: "health_status_prefix_dropped", in: message(events.ActionHealthStatusHealthy, eventT0, attrs)},
		{name: "exec_create_prefix_dropped", in: message("exec_create: sh", eventT0, attrs)},
		{name: "image_type_dropped", in: func() events.Message {
			m := message(events.ActionCreate, eventT0, attrs)
			m.Type = events.ImageEventType
			return m
		}()},
		{name: "short_actor_id_dropped", in: func() events.Message {
			m := message(events.ActionStart, eventT0, attrs)
			m.Actor.ID = eventContainer[:12]
			return m
		}()},
		{name: "no_timestamp_dropped", in: func() events.Message {
			m := message(events.ActionStart, eventT0, attrs)
			m.Time, m.TimeNano = 0, 0
			return m
		}()},
	}

	// One stream, one scripted body carrying every row: the drops must not end the stream or
	// disturb the order of the survivors, which a per-row stream could never show.
	var script []events.Message
	var want []int
	for i, r := range rows {
		script = append(script, r.in)
		if r.want {
			want = append(want, i)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	body := eventsNDJSON(t, script...)
	s, err := (&Fake{EventSource: func() io.ReadCloser { return io.NopCloser(bytes.NewReader(body)) }}).
		OpenEvents(ctx, EventOptions{HostID: logHost, RetryMin: time.Hour, RetryMax: time.Hour})
	if err != nil {
		t.Fatalf("Fake.OpenEvents: %v", err)
	}
	defer func() { _ = s.Close() }()

	got := collect(t, s, len(want))
	for i, idx := range want {
		r := rows[idx]
		e := got[i]
		if e.GetSchemaVersion() != 1 || e.GetHostId() != logHost || e.GetContainerId() != r.wantCID ||
			e.GetAction() != r.action || e.GetTimestampUnixNano() != r.wantTS ||
			e.GetContainerName() != r.cName || e.GetImage() != r.image {
			t.Errorf("%s normalized to %v, want schema 1, host %s, container %s, action %s, ts %d, name %q, image %q",
				r.name, e, logHost, r.wantCID[:12], r.action, r.wantTS, r.cName, r.image)
		}
	}

	t.Run("fake_seams", func(t *testing.T) {
		// A nil EventSource is an empty body: the stream opens, yields nothing and still ends
		// only when it is closed.
		empty, err := (&Fake{}).OpenEvents(ctx, EventOptions{HostID: logHost, RetryMin: time.Hour, RetryMax: time.Hour})
		if err != nil {
			t.Fatalf("OpenEvents with a nil EventSource: %v", err)
		}
		select {
		case e, ok := <-empty.Events():
			t.Fatalf("an empty source yielded %v (open=%v), want nothing", e, ok)
		case <-time.After(50 * time.Millisecond):
		}
		if err := empty.Close(); !errors.Is(err, ErrStreamClosed) {
			t.Errorf("Close = %v, want ErrStreamClosed", err)
		}
		if _, err := (&Fake{Down: true}).OpenEvents(ctx, EventOptions{HostID: logHost}); !errors.Is(err, ErrUnavailable) {
			t.Errorf("OpenEvents against a down daemon = %v, want ErrUnavailable", err)
		}
		if _, err := (&Fake{}).OpenEvents(ctx, EventOptions{}); !errors.Is(err, ErrInvalidEventOptions) {
			t.Errorf("OpenEvents with no host id = %v, want ErrInvalidEventOptions", err)
		}
	})
}

// T2 — event_id is derived, not minted (AC2, D4). Re-reading the same daemon event after a
// reconnect must yield a byte-identical id, because that id is the Nats-Msg-Id the broker
// deduplicates on; and it must change when any one of the four identity fields changes, or
// two different events would collapse into one.
func TestEventIDIsDerived(t *testing.T) {
	base := message(events.ActionDie, eventT0, map[string]string{"name": "web-1", "image": "nginx:1.27"})
	first, ok := eventFromSDK(base, logHost)
	if !ok {
		t.Fatal("the base message was dropped")
	}
	again, _ := eventFromSDK(base, logHost)
	if first.GetEventId() != again.GetEventId() {
		t.Errorf("a re-read yielded %s, want the same id %s: the broker would store it twice",
			again.GetEventId(), first.GetEventId())
	}
	if len(first.GetEventId()) != 32 || strings.ToLower(first.GetEventId()) != first.GetEventId() {
		t.Errorf("event_id %q, want 32 lower-case hex characters", first.GetEventId())
	}
	for _, c := range first.GetEventId() {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			t.Fatalf("event_id %q is not hex", first.GetEventId())
		}
	}

	other := strings.Repeat("b7", 32)
	rows := []struct {
		name   string
		host   string
		mutate func(events.Message) events.Message
		differ bool
	}{
		{name: "host_id", host: "host_02", mutate: func(m events.Message) events.Message { return m }, differ: true},
		{name: "container_id", host: logHost, differ: true, mutate: func(m events.Message) events.Message {
			m.Actor.ID = other
			return m
		}},
		{name: "action", host: logHost, differ: true, mutate: func(m events.Message) events.Message {
			m.Action = events.ActionStop
			return m
		}},
		{name: "timestamp", host: logHost, differ: true, mutate: func(m events.Message) events.Message {
			m.TimeNano++
			return m
		}},
		// name and image are excluded on purpose: a daemon that reports either differently on
		// a re-read must not fork the id (D4).
		{name: "container_name_does_not_change_it", host: logHost, mutate: func(m events.Message) events.Message {
			m.Actor.Attributes = map[string]string{"name": "web-9", "image": "nginx:1.27"}
			return m
		}},
		{name: "image_does_not_change_it", host: logHost, mutate: func(m events.Message) events.Message {
			m.Actor.Attributes = map[string]string{"name": "web-1", "image": "nginx:1.28"}
			return m
		}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			m := base
			m.Actor.Attributes = map[string]string{"name": "web-1", "image": "nginx:1.27"}
			got, ok := eventFromSDK(r.mutate(m), r.host)
			if !ok {
				t.Fatal("the mutated message was dropped")
			}
			if differs := got.GetEventId() != first.GetEventId(); differs != r.differ {
				t.Errorf("event_id %s vs %s: differs = %v, want %v",
					got.GetEventId(), first.GetEventId(), differs, r.differ)
			}
		})
	}
	t.Logf("event_id for host_01/%s/die@%d = %s", eventContainer[:12], eventT0.UnixNano(), first.GetEventId())
}

// T3 — the subscription survives a daemon restart (AC1, AC3, invariant 5). A daemon that goes
// away ends the subscription with an error, never with a closed channel, so the loop must
// reopen it — resuming from the last event observed, so nothing between the two opens is
// lost — and it must back off with a bounded, doubling delay rather than spin.
func TestEventStreamReopensAfterDaemonError(t *testing.T) {
	transport := errors.New("connection reset by peer")
	e1 := message(events.ActionStart, eventT0, map[string]string{"name": "web-1"})
	e2 := message(events.ActionStop, eventT0.Add(time.Second), map[string]string{"name": "web-1"})
	e3 := message(events.ActionDie, eventT0.Add(2*time.Second), map[string]string{"name": "web-1"})

	rows := []struct {
		name      string
		steps     []eventStep
		wantOpens []string // the Since of every open, in order
	}{
		{
			name: "body_eof",
			steps: []eventStep{
				{msgs: []events.Message{e1, e2}},
				{msgs: []events.Message{e3}},
			},
			wantOpens: []string{"", eventSince(e2.TimeNano), eventSince(e3.TimeNano)},
		},
		{
			name: "transport_error",
			steps: []eventStep{
				{msgs: []events.Message{e1, e2}, endErr: transport},
				{msgs: []events.Message{e3}, endErr: transport},
			},
			wantOpens: []string{"", eventSince(e2.TimeNano), eventSince(e3.TimeNano)},
		},
		{
			// The daemon is still down when the loop comes back: the open itself fails, which
			// must back off and retry rather than end the stream.
			name: "open_fails_then_succeeds",
			steps: []eventStep{
				{openErr: fmt.Errorf("%w: events: daemon gone", ErrUnavailable)},
				{msgs: []events.Message{e1, e2}},
				{msgs: []events.Message{e3}},
			},
			wantOpens: []string{"", "", eventSince(e2.TimeNano), eventSince(e3.TimeNano)},
		},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			o := &scriptedOpener{steps: r.steps}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s := newEventStream(ctx, eventOpts(), o.open, o.wait)

			got := collect(t, s, 3)
			for i, want := range []string{"start", "stop", "die"} {
				if got[i].GetAction() != want {
					t.Errorf("event %d is %q, want %q: the reopen lost or reordered an event",
						i, got[i].GetAction(), want)
				}
			}
			// The steady state: the last step never ends, so the loop is parked inside it and
			// the open count is settled.
			for deadline := time.Now().Add(5 * time.Second); len(o.opened()) < len(r.wantOpens); time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					break
				}
			}
			_ = s.Close()
			opens := o.opened()
			if len(opens) != len(r.wantOpens) {
				t.Fatalf("opened %d subscriptions (%q), want %d (%q)",
					len(opens), opens, len(r.wantOpens), r.wantOpens)
			}
			for i, want := range r.wantOpens {
				if opens[i] != want {
					t.Errorf("open %d resumed from Since %q, want %q", i, opens[i], want)
				}
			}
			t.Logf("%s: opens %q, delays %v", r.name, opens, o.waited())
		})
	}

	// A daemon that stays down must not hot-spin: the delay doubles from RetryMin and stops
	// at RetryMax, which is the whole of invariant 5 on this path.
	t.Run("backoff_doubles_and_caps", func(t *testing.T) {
		o := &scriptedOpener{steps: []eventStep{{}, {}, {}, {}, {}, {}}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s := newEventStream(ctx, eventOpts(), o.open, o.wait)
		for deadline := time.Now().Add(5 * time.Second); len(o.waited()) < 6; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("only %d reopen delays were taken in 5s", len(o.waited()))
			}
		}
		_ = s.Close()
		delays := o.waited()
		want := []time.Duration{time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond,
			4 * time.Millisecond, 4 * time.Millisecond, 4 * time.Millisecond}
		for i, w := range want {
			if delays[i] != w {
				t.Fatalf("reopen delays %v, want %v (RetryMin doubling to the RetryMax cap)", delays[:len(want)], want)
			}
		}
		t.Logf("empty-subscription backoff: %v (RetryMin 1ms, RetryMax 4ms)", delays[:len(want)])
	})

	// And a subscription that delivered something proves the daemon is back, so the next
	// interruption starts from RetryMin rather than from the stale cap.
	t.Run("a_successful_read_resets_the_backoff", func(t *testing.T) {
		o := &scriptedOpener{steps: []eventStep{{}, {}, {}, {msgs: []events.Message{e1}}, {}}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s := newEventStream(ctx, eventOpts(), o.open, o.wait)
		collect(t, s, 1)
		for deadline := time.Now().Add(5 * time.Second); len(o.waited()) < 4; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("only %d reopen delays were taken in 5s", len(o.waited()))
			}
		}
		_ = s.Close()
		delays := o.waited()
		if delays[3] != time.Millisecond {
			t.Errorf("the delay after a subscription that delivered an event is %v, want RetryMin %v (delays %v)",
				delays[3], time.Millisecond, delays[:4])
		}
	})
}

// T4 — the stream ends on its context and on nothing else (AC3, invariant 5). A daemon fault
// is a reopen, so cancellation is the only ending: Events() closes exactly once, Err() names
// it, and Close is idempotent and returns only after the reader has.
func TestEventStreamEndsOnContext(t *testing.T) {
	e1 := message(events.ActionStart, eventT0, map[string]string{"name": "web-1"})

	t.Run("cancel_closes_events_once", func(t *testing.T) {
		o := &scriptedOpener{steps: []eventStep{{msgs: []events.Message{e1}}}}
		ctx, cancel := context.WithCancel(context.Background())
		s := newEventStream(ctx, eventOpts(), o.open, o.wait)
		collect(t, s, 1)
		cancel()
		// Draining to closed is the proof it was closed exactly once: a second close would
		// panic in the reader, and a channel left open would hang this range.
		drained := 0
		for range s.Events() {
			drained++
		}
		select {
		case _, ok := <-s.Events():
			if ok {
				t.Fatal("Events() yielded a value after it was drained to closed")
			}
		case <-time.After(time.Second):
			t.Fatal("Events() was not closed")
		}
		if !errors.Is(s.Err(), ErrStreamClosed) {
			t.Errorf("Err() = %v, want it to wrap ErrStreamClosed", s.Err())
		}
		if err := s.Close(); !errors.Is(err, ErrStreamClosed) {
			t.Errorf("Close after a cancel = %v, want ErrStreamClosed", err)
		}
		if err := s.Close(); !errors.Is(err, ErrStreamClosed) {
			t.Errorf("a second Close = %v, want ErrStreamClosed: Close is idempotent", err)
		}
		t.Logf("drained %d trailing events before Events() closed", drained)
	})

	t.Run("close_before_any_event_terminates", func(t *testing.T) {
		o := &scriptedOpener{} // straight to the idle subscription: nothing will ever arrive
		s := newEventStream(context.Background(), eventOpts(), o.open, o.wait)
		done := make(chan error, 1)
		go func() { done <- s.Close() }()
		select {
		case err := <-done:
			if !errors.Is(err, ErrStreamClosed) {
				t.Errorf("Close = %v, want ErrStreamClosed", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Close did not return: it must not wait out a reopen delay")
		}
		if _, ok := <-s.Events(); ok {
			t.Error("Events() yielded a value after Close")
		}
	})
}

// T5 — the Done when clause's last line, proven rather than asserted by inspection: no polling
// loop over ContainerList exists in the event path. The path is these two files — the daemon
// subscription and the forwarder that drains it — and neither may name Docker's listing calls.
// It is structural too (the forwarder holds a channel, not an Engine), but this is the check
// that fails if a later edit reaches for a list to "fill in" a field (AC1).
func TestEventPathDoesNotPoll(t *testing.T) {
	forbidden := map[string]bool{"ContainerList": true, "ListContainers": true, "ContainerInspect": true}
	for _, path := range []string{"events.go", "../natsclient/events.go"} {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		found := 0
		ast.Inspect(file, func(n ast.Node) bool {
			var name string
			switch v := n.(type) {
			case *ast.SelectorExpr:
				name = v.Sel.Name
			case *ast.Ident:
				name = v.Name
			default:
				return true
			}
			if forbidden[name] {
				found++
				t.Errorf("%s:%d names %s: the event path must not poll the container list",
					path, fset.Position(n.Pos()).Line, name)
			}
			return true
		})
		t.Logf("%s: %d forbidden references", path, found)
	}
}
