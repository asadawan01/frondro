package centrifugo

import (
	"context"
	"io"
	"log/slog"

	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the exit from Core NATS to the browser transport, and it is deliberately not
// handler.go (invariant 6, spec MVP-M3-B12 D12). A sample reaches it only from the ephemeral
// queue subscription in internal/natsclient: there is no durable, no ack and no dedupe guard in
// front of it, and there is none to add — that is the split, not an omission.
//
// The import direction is the guard. internal/centrifugo imports internal/jetstream
// (handler.go:10), so a natsclient → centrifugo edge would put the stats path one hop from
// JetStream in the import graph. Instead natsclient declares the SampleHandler seam, this file
// satisfies it, and main.go joins them.

// NewStatsHandler returns the handler that publishes one decoded sample to its browser channel.
// The publish runs on the subscriber's lane for src's host — serial per host, parallel across
// lanes (spec L1-M2-B10 D1, D11) — and is bounded by the stats budget (D4, D6): a failure is
// returned, logged by the subscriber and discarded — never retried, never queued. The returned
// handler holds no state of its own, so concurrent calls are safe. A nil logger discards.
//
// L1-M1-B02 D3 — the channel comes from src, the subject's host and container, which the
// subscriber matched against the sample before calling; the sample's own ids never pick it (L1
// invariant 8). No subject string enters the envelope (invariant 2).
//
// D10 — an empty src host or container (unreachable through the subscriber) is dropped with one
// line and no publish: StatsChannel is validation-free by design (B07 D12), and a malformed
// identity would land the payload in an unintended Centrifugo namespace rather than in front of
// a browser.
func NewStatsHandler(c *Client, log *slog.Logger) natsclient.SampleHandler {
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return func(ctx context.Context, src subjects.Telemetry, s *messagingv1.ContainerStats) error {
		// Only ids and ints are ever logged: no sample content reaches an operational log
		// (MVP_DESIGN.md §6.6, no-log-content-in-logs).
		hostID, containerID := src.HostID, src.ContainerID
		if hostID == "" || containerID == "" {
			log.Warn("stats sample not publishable, dropped without publishing",
				logging.HostID(hostID), logging.ContainerID(containerID))
			return nil
		}
		return c.Publish(ctx, StatsChannel(hostID, containerID), StatsEnvelope(s))
	}
}
