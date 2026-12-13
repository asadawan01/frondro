package centrifugo

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

func withStreamType(s *messagingv1.StreamStatus, streamType string) *messagingv1.StreamStatus {
	s.StreamType = streamType
	return s
}

// C11 — D1's routing, which is the whole reason neither status envelope carries a streamType
// field: a lifecycle event goes to the host's events channel, and a status goes to the affected
// container's own channel, selected by stream_type, so an open viewer learns its stream ended
// (spec AC1, AC4; MVP_MILESTONE_3_TASK_LIST.md:369).
func TestEventsHandlerChannelRouting(t *testing.T) {
	stopped := messagingv1.StreamState_STREAM_STATE_CONTAINER_STOPPED
	for _, tc := range []struct {
		name        string
		publish     func(context.Context, *Client) error
		wantChannel string
		wantType    string
	}{
		{"docker_event_goes_to_the_host_events_channel", func(ctx context.Context, c *Client) error {
			return NewDockerEventHandler(c, nil)(ctx, srcOf(subjects.KindEvents), protoEvent("die"), nil)
		}, EventsChannel(testHostID), TypeDockerEvent},

		{"a_logs_status_goes_to_that_containers_logs_channel", func(ctx context.Context, c *Client) error {
			return NewStreamStatusHandler(c, nil)(ctx, srcOf(subjects.KindStreamStatus), withStreamType(protoState(stopped), "logs"), nil)
		}, LogsChannel(testHostID, testContainerID), TypeStreamStatus},

		{"a_stats_status_goes_to_that_containers_stats_channel", func(ctx context.Context, c *Client) error {
			return NewStreamStatusHandler(c, nil)(ctx, srcOf(subjects.KindStreamStatus), withStreamType(protoState(stopped), "stats"), nil)
			// A stats-type status publishes a stream_status envelope on the STATS channel: the
			// channel carries the stream_type, the envelope does not (D1).
		}, StatsChannel(testHostID, testContainerID), TypeStreamStatus},

		{"a_logs_warning_goes_to_that_containers_logs_channel", func(ctx context.Context, c *Client) error {
			return NewStreamStatusHandler(c, nil)(ctx, srcOf(subjects.KindStreamStatus), withStreamType(protoWarning(&messagingv1.StreamWarning{
				Reason: messagingv1.StreamWarningReason_STREAM_WARNING_REASON_MESSAGES_DROPPED, DroppedEntries: 12,
			}), "logs"), nil)
		}, LogsChannel(testHostID, testContainerID), TypeStreamWarning},

		{"an_unknown_stream_type_is_acked_without_publishing", func(ctx context.Context, c *Client) error {
			return NewStreamStatusHandler(c, nil)(ctx, srcOf(subjects.KindStreamStatus), withStreamType(protoState(stopped), "traces"), nil)
		}, "", ""},

		{"an_unspecified_state_is_acked_without_publishing", func(ctx context.Context, c *Client) error {
			return NewStreamStatusHandler(c, nil)(ctx, srcOf(subjects.KindStreamStatus),
				withStreamType(protoState(messagingv1.StreamState_STREAM_STATE_UNSPECIFIED), "logs"), nil)
		}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newPublishServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := tc.publish(ctx, srv.client("ok", testKey)); err != nil {
				t.Fatalf("handler: %v", err)
			}
			if tc.wantChannel == "" {
				if srv.count() != 0 {
					t.Fatalf("%d publishes, want none", srv.count())
				}
				return
			}
			call := srv.last(t)
			if call.channel != tc.wantChannel {
				t.Errorf("channel %q, want %q", call.channel, tc.wantChannel)
			}
			var env struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(call.data, &env); err != nil {
				t.Fatalf("decoding the published envelope: %v", err)
			}
			if env.Type != tc.wantType {
				t.Errorf("published type %q, want %q", env.Type, tc.wantType)
			}
		})
	}
}

// C12 — the two failure paths the ack decision depends on: an unpublishable identity is logged
// once and acked without a publish (redelivery can never repair it), and a Centrifugo failure is
// returned so the consumer never acks it and the guard records nothing (spec AC3); since
// L1-M2-B09 D8 a refusal like this one comes back marked terminal, so the durable Terms it. The
// channel-selecting identity is src's since L1-M1-B02 D5, so its rows empty src, not the payload.
func TestEventsHandlerIdentityAndPublishFailure(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		publish     func(context.Context, *Client) error
		wantErr     bool
		wantPublish bool
	}{
		{"event_with_an_empty_subject_host", func(ctx context.Context, c *Client) error {
			src := srcOf(subjects.KindEvents)
			src.HostID = ""
			return NewDockerEventHandler(c, nil)(ctx, src, protoEvent("die"), nil)
		}, false, false},
		{"event_without_container_id", func(ctx context.Context, c *Client) error {
			e := protoEvent("die")
			e.ContainerId = ""
			return NewDockerEventHandler(c, nil)(ctx, srcOf(subjects.KindEvents), e, nil)
		}, false, false},
		{"event_without_event_id", func(ctx context.Context, c *Client) error {
			e := protoEvent("die")
			e.EventId = ""
			return NewDockerEventHandler(c, nil)(ctx, srcOf(subjects.KindEvents), e, nil)
		}, false, false},
		{"status_with_an_empty_subject_container", func(ctx context.Context, c *Client) error {
			src := srcOf(subjects.KindStreamStatus)
			src.ContainerID = ""
			return NewStreamStatusHandler(c, nil)(ctx, src, protoState(messagingv1.StreamState_STREAM_STATE_ENDED), nil)
		}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newPublishServer(t)
			err := tc.publish(ctx, srv.client("ok", testKey))
			if (err != nil) != tc.wantErr {
				t.Errorf("handler returned %v, want error = %v", err, tc.wantErr)
			}
			if got := srv.count() > 0; got != tc.wantPublish {
				t.Errorf("published = %v, want %v", got, tc.wantPublish)
			}
		})
	}

	t.Run("a_centrifugo_failure_is_returned_so_the_consumer_never_acks", func(t *testing.T) {
		srv := newPublishServer(t)
		c := srv.client("api_error", testKey)
		c.PublishAttempts = 1
		if err := NewDockerEventHandler(c, nil)(ctx, srcOf(subjects.KindEvents), protoEvent("start"), nil); !errors.Is(err, ErrAPI) {
			t.Errorf("event handler returned %v, want an ErrAPI so the durable naks rather than acks", err)
		}
		if err := NewStreamStatusHandler(c, nil)(ctx, srcOf(subjects.KindStreamStatus),
			withStreamType(protoState(messagingv1.StreamState_STREAM_STATE_ENDED), "logs"), nil); !errors.Is(err, ErrAPI) {
			t.Errorf("status handler returned %v, want an ErrAPI so the durable naks rather than acks", err)
		}
	})
}
