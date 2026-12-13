package jetstream

import (
	"context"
	"errors"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The guard is exercised directly rather than through the durable: the consumer's ack decision
// is C1-C4's subject, and what matters here is that a repeat is suppressed, still returns nil so
// the message acks, and leaves a store that stays inside its bounds (spec MVP-M3-B13 D10).

// eventGuard builds an EventDedupe whose wrapped handlers record their calls. handled is
// appended to as "<kind>:<id>"; errOn makes the wrapped handler fail for that id.
func eventGuard(t *testing.T, maxEntries int, window time.Duration, now func() time.Time, errOn string) (*EventDedupe, *[]string) {
	t.Helper()
	handled := &[]string{}
	fail := errors.New("centrifugo refused the publish")
	d, err := NewEventDedupe(EventDedupeConfig{
		Events: func(_ context.Context, _ subjects.Telemetry, e *messagingv1.DockerEvent, _ *natsjs.MsgMetadata) error {
			*handled = append(*handled, "event:"+e.GetEventId())
			if errOn != "" && e.GetEventId() == errOn {
				return fail
			}
			return nil
		},
		Status: func(_ context.Context, _ subjects.Telemetry, s *messagingv1.StreamStatus, _ *natsjs.MsgMetadata) error {
			*handled = append(*handled, "status:"+s.GetStatusId())
			if errOn != "" && s.GetStatusId() == errOn {
				return fail
			}
			return nil
		},
		MaxEntries: maxEntries, Window: window, Now: now,
	})
	if err != nil {
		t.Fatalf("NewEventDedupe: %v", err)
	}
	return d, handled
}

// C6 — a redelivered event_id publishes once and still acks. The guard's whole job:
// OBS_EVENTS holds an hour and dedupes two minutes, so an older replay arrives undeduped from
// the broker and only this store stops the second publish (spec AC1, AC3, D10).
func TestEventDedupeSuppressesRepeatedEventID(t *testing.T) {
	d, handled := eventGuard(t, 100, time.Minute, nil, "")
	e := dockerEvent("evt-die-7", "die")

	for i, want := range []int{1, 1, 1} {
		if err := d.HandleEvent(context.Background(), subjects.Telemetry{}, e, nil); err != nil {
			t.Fatalf("delivery %d returned %v, want nil so the message acks", i+1, err)
		}
		if got := len(*handled); got != want {
			t.Fatalf("after delivery %d the wrapped handler ran %d times, want %d", i+1, got, want)
		}
	}
	if d.SeenLen() != 1 {
		t.Errorf("SeenLen %d after three deliveries of one event, want 1", d.SeenLen())
	}
}

// C7 — the same contract on status_id, plus the kind prefix: an event_id that happens to spell
// the same string as a status_id is a different key, because nothing makes the agent's two id
// mints disjoint (spec AC3, D10).
func TestEventDedupeKeysAreKindPrefixed(t *testing.T) {
	d, handled := eventGuard(t, 100, time.Minute, nil, "")
	const shared = "8d2f1a6b4c9e0375"
	ctx := context.Background()

	status := streamState(shared, messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED)
	if err := d.HandleStatus(ctx, subjects.Telemetry{}, status, nil); err != nil {
		t.Fatalf("first status: %v", err)
	}
	if err := d.HandleStatus(ctx, subjects.Telemetry{}, status, nil); err != nil {
		t.Fatalf("repeated status: %v", err)
	}
	if err := d.HandleEvent(ctx, subjects.Telemetry{}, dockerEvent(shared, "die"), nil); err != nil {
		t.Fatalf("event with the same id string: %v", err)
	}

	want := []string{"status:" + shared, "event:" + shared}
	if len(*handled) != len(want) || (*handled)[0] != want[0] || (*handled)[1] != want[1] {
		t.Errorf("handled %v, want %v: the repeated status suppressed, the same-string event not", *handled, want)
	}
	if d.SeenLen() != 2 {
		t.Errorf("SeenLen %d, want 2 distinct kind-prefixed keys", d.SeenLen())
	}
}

// C8 — invariant 5 and the record-after-success rule (spec AC3, D10):
// the store never exceeds MaxEntries, an entry past Window expires, and a failed publish records
// nothing so the redelivery republishes rather than being suppressed into an ack.
func TestEventDedupeBounds(t *testing.T) {
	ctx := context.Background()

	t.Run("count_cap_evicts_least_recently_touched", func(t *testing.T) {
		d, handled := eventGuard(t, 2, time.Hour, nil, "")
		for _, id := range []string{"evt-1", "evt-2", "evt-3"} {
			if err := d.HandleEvent(ctx, subjects.Telemetry{}, dockerEvent(id, "start"), nil); err != nil {
				t.Fatalf("%s: %v", id, err)
			}
		}
		if d.SeenLen() != 2 {
			t.Fatalf("SeenLen %d with MaxEntries 2, want 2 (invariant 5: the count is the hard bound)", d.SeenLen())
		}
		// evt-1 was evicted, so its redelivery is no longer a duplicate.
		if err := d.HandleEvent(ctx, subjects.Telemetry{}, dockerEvent("evt-1", "start"), nil); err != nil {
			t.Fatalf("evicted redelivery: %v", err)
		}
		if got := len(*handled); got != 4 {
			t.Errorf("wrapped handler ran %d times, want 4: the evicted id is no longer suppressed", got)
		}
	})

	t.Run("window_expires_an_untouched_entry", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0)
		d, handled := eventGuard(t, 100, time.Minute, func() time.Time { return now }, "")
		if err := d.HandleEvent(ctx, subjects.Telemetry{}, dockerEvent("evt-windowed", "stop"), nil); err != nil {
			t.Fatalf("first delivery: %v", err)
		}
		now = now.Add(2 * time.Minute)
		if err := d.HandleEvent(ctx, subjects.Telemetry{}, dockerEvent("evt-windowed", "stop"), nil); err != nil {
			t.Fatalf("delivery past the window: %v", err)
		}
		if got := len(*handled); got != 2 {
			t.Errorf("wrapped handler ran %d times, want 2: an entry untouched for a window expires", got)
		}
	})

	t.Run("a_failed_publish_records_nothing", func(t *testing.T) {
		d, handled := eventGuard(t, 100, time.Minute, nil, "evt-unpublished")
		err := d.HandleEvent(ctx, subjects.Telemetry{}, dockerEvent("evt-unpublished", "die"), nil)
		if err == nil {
			t.Fatal("HandleEvent returned nil for a failing publish, want the error returned unchanged so the consumer naks")
		}
		if d.SeenLen() != 0 {
			t.Errorf("SeenLen %d after a failed publish, want 0: nothing is recorded until the publish returns nil", d.SeenLen())
		}
		// The redelivery must republish rather than be suppressed into an ack that never published.
		_ = d.HandleEvent(ctx, subjects.Telemetry{}, dockerEvent("evt-unpublished", "die"), nil)
		if got := len(*handled); got != 2 {
			t.Errorf("wrapped handler ran %d times, want 2: the redelivery of a failed publish is not a duplicate", got)
		}
	})
}

// L1-M2-B11 T3 — a host flooding more event ids than the bound evicts only its own: the quiet
// host's event_id and status_id still suppress, and the noisy partition stays at N (spec
// L1-M2-B11 AC1, AC2; invariant 9).
func TestEventDedupeNoisyHostCannotEvictAnother(t *testing.T) {
	ctx := context.Background()
	quiet, noisy := subjects.Telemetry{HostID: testHost}, subjects.Telemetry{HostID: noisyHost}
	d, handled := eventGuard(t, 4, time.Minute, nil, "")
	event, status := dockerEvent("evt-quiet", "die"), streamState("st-quiet", messagingv1.StreamState_STREAM_STATE_ENDED)
	if err := errors.Join(d.HandleEvent(ctx, quiet, event, nil), d.HandleStatus(ctx, quiet, status, nil)); err != nil {
		t.Fatalf("quiet host's first deliveries: %v", err)
	}
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5", "n6"} {
		if err := d.HandleEvent(ctx, noisy, dockerEvent(id, "start"), nil); err != nil {
			t.Fatalf("noisy %s: %v", id, err)
		}
	}
	if err := errors.Join(d.HandleEvent(ctx, quiet, event, nil), d.HandleStatus(ctx, quiet, status, nil)); err != nil {
		t.Fatalf("quiet host's repeats: %v", err)
	}
	if got := len(*handled); got != 8 {
		t.Errorf("wrapped handlers ran %d times, want 8: the quiet host's event and status repeats suppressed", got)
	}
	if n, q := d.HostSeenLen(noisyHost), d.HostSeenLen(testHost); n != 4 || q != 2 {
		t.Errorf("partitions hold %d (noisy) and %d (quiet) ids, want 4 and 2", n, q)
	}
}

// L1-M2-B11 T4 — the same event_id or status_id under two hosts is delegated for each host, and
// then each host's own repeat is suppressed (spec L1-M2-B11 AC2, D8).
func TestEventDedupeKeysAreHostScoped(t *testing.T) {
	ctx := context.Background()
	for _, row := range []struct {
		name    string
		deliver func(d *EventDedupe, host string) error
	}{
		{"event_id", func(d *EventDedupe, host string) error {
			return d.HandleEvent(ctx, subjects.Telemetry{HostID: host}, dockerEvent("evt-shared", "die"), nil)
		}},
		{"status_id", func(d *EventDedupe, host string) error {
			return d.HandleStatus(ctx, subjects.Telemetry{HostID: host},
				streamState("st-shared", messagingv1.StreamState_STREAM_STATE_CONNECTED), nil)
		}},
	} {
		d, handled := eventGuard(t, 100, time.Minute, nil, "")
		for i, host := range []string{testHost, noisyHost, testHost, noisyHost} {
			if err := row.deliver(d, host); err != nil {
				t.Fatalf("%s delivery %d from %s: %v", row.name, i+1, host, err)
			}
		}
		if got := len(*handled); got != 2 {
			t.Errorf("%s: wrapped handler ran %d times, want 2: once per host, each repeat suppressed", row.name, got)
		}
	}
}
