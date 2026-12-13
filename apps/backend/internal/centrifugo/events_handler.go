package centrifugo

import (
	"context"
	"io"
	"log/slog"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the second exit from JetStream to the browser transport (invariant 6): a
// DockerEvent or a StreamStatus reaches it only from the durable OBS_EVENTS consumer, and no
// Core NATS path is added here. handler.go carries the OBS_LOGS half; the stats path reaches
// Publish from its own Core NATS subscription (stats_handler.go) and never through either.
//
// The ack decision stays in the jetstream package, in jetstream/lanes.go settle (spec MVP-M3-B13
// D11, as B05 H1 did for logs; L1-M2-B09 D14): returning nil acks, a refused publish (forConsumer)
// is terminated and counted, and any other error is redelivered after the delay. That is what
// makes "acknowledge only after the Centrifugo publish succeeds" (MVP_SCOPE.md:263) true by
// construction, and what keeps the duplicate guard from recording an id that was never published
// (D10).
//
// D1 — the routing. docker_event goes to events:<host_id>; a stream status or warning goes to
// the per-container channel its proto's stream_type selects, so a viewer that subscribed to one
// container's logs: channel learns that container's stream ended
// (MVP_MILESTONE_3_TASK_LIST.md:369). The host and container are the subject's, handed in as
// src after the consumer matched them against the payload; the payload's ids never pick a
// channel (L1-M1-B02 D3, L1 invariant 8). D9 — the publish is unconditional: there is no viewer
// lookup, Centrifugo drops a publish nobody is subscribed to, and the events and logs namespaces
// carry history, so a viewer that subscribes a moment later still recovers it.

// The stream_type wire values (telemetry.proto:129). They select the Centrifugo channel (D1);
// they are not the channel namespaces of channel.go, which happen to spell the same words.
const (
	streamTypeLogs  = "logs"
	streamTypeStats = "stats"
)

// NewDockerEventHandler returns the handler that publishes one consumed DockerEvent to the events
// channel of src's host, the subject's (L1-M1-B02 D3). The subject's host may pick the channel;
// the MsgMetadata parameter is accepted and never read, and no subject string, JetStream
// sequence or other transport metadata enters a browser payload (invariant 2). A nil logger
// discards.
//
// An event with an empty src host (unreachable through a consumer), or missing container_id or
// event_id, is terminal rather than transient (handler.go's D12 rule): redelivery can never
// repair it and a nak still costs a delivery of the bounded BACKEND_JETSTREAM_MAX_DELIVER, so it
// is logged once and acked without a publish. The events subject carries no container, so the
// event's container_id is the payload's.
func NewDockerEventHandler(c *Client, log *slog.Logger) jetstream.EventHandler {
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return func(ctx context.Context, src subjects.Telemetry, e *messagingv1.DockerEvent, _ *natsjs.MsgMetadata) error {
		// Only ids and short enum-like values are ever logged: no payload content may reach an
		// operational log (MVP_DESIGN.md §6.6, no-log-content-in-logs).
		hostID, containerID, eventID := src.HostID, e.GetContainerId(), e.GetEventId()
		if hostID == "" || containerID == "" || eventID == "" {
			log.Error("docker event not publishable, acked without publishing",
				logging.HostID(hostID), logging.ContainerID(containerID),
				slog.String("event_id", eventID), slog.String("action", e.GetAction()))
			return nil
		}
		return forConsumer(c.Publish(ctx, EventsChannel(hostID), DockerEventEnvelope(e)))
	}
}

// NewStreamStatusHandler returns the handler that publishes one consumed StreamStatus to the
// channel its stream_type names (D1). A state becomes a stream_status envelope and a warning a
// stream_warning envelope; the two converters are the only place either is built.
//
// The pair that selects the channel is src's host and container, the subject's (L1-M1-B02 D3).
// Three cases are acked without a publish, each logged once: an empty src host or container
// (unreachable through a consumer), a stream_type that is neither "logs" nor "stats", and a
// status whose oneof kind is absent or whose state is STREAM_STATE_UNSPECIFIED (D2 — never
// published). None of the three can be repaired by redelivery.
func NewStreamStatusHandler(c *Client, log *slog.Logger) jetstream.StatusHandler {
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return func(ctx context.Context, src subjects.Telemetry, s *messagingv1.StreamStatus, _ *natsjs.MsgMetadata) error {
		hostID, containerID := src.HostID, src.ContainerID
		streamType, statusID := s.GetStreamType(), s.GetStatusId()
		if hostID == "" || containerID == "" {
			log.Error("stream status not publishable, acked without publishing",
				logging.HostID(hostID), logging.ContainerID(containerID),
				slog.String("status_id", statusID), slog.String("stream_type", streamType))
			return nil
		}

		var channel string
		switch streamType {
		case streamTypeLogs:
			channel = LogsChannel(hostID, containerID)
		case streamTypeStats:
			channel = StatsChannel(hostID, containerID)
		default:
			log.Warn("stream status has no channel for its stream_type, acked without publishing",
				logging.HostID(hostID), logging.ContainerID(containerID),
				slog.String("status_id", statusID), slog.String("stream_type", streamType))
			return nil
		}

		if env, ok := StreamStatusEnvelope(s); ok {
			return forConsumer(c.Publish(ctx, channel, env))
		}
		if env, ok := StreamWarningEnvelope(s); ok {
			return forConsumer(c.Publish(ctx, channel, env))
		}
		log.Warn("stream status carries no publishable kind, acked without publishing",
			logging.HostID(hostID), logging.ContainerID(containerID),
			slog.String("status_id", statusID),
			logging.StreamGeneration(s.GetStreamGeneration()))
		return nil
	}
}
