package centrifugo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the exit from JetStream to the browser transport (invariant 6): a batch
// reaches it only from the durable OBS_LOGS consumer, and no Core NATS path is added here.
// The stats path reaches Publish from its own Core NATS consumer in MVP-M3-B12, never
// through this handler (H2).
//
// The ack decision stays in the jetstream package, in jetstream/lanes.go settle (B05 H1; spec
// L1-M2-B09 D14): returning nil acks, an error wrapping jetstream.ErrTerminal is terminated and
// counted, and any other error is redelivered after BACKEND_JETSTREAM_NAK_DELAY. That is what
// makes "acknowledge only after the Centrifugo publish succeeds" (MVP_SCOPE.md:263,
// ARCHITECTURE.md:377) true by construction, and what keeps B06's duplicate guard from recording
// a batch that was never published (B06 D12).

// forConsumer marks a publish Centrifugo refused as terminal for the durable (spec L1-M2-B09 D8);
// every other error is returned unchanged, so the consumer retries it with NakWithDelay. It is
// used by the three JetStream handlers only; the stats path has no durable to settle.
func forConsumer(err error) error {
	if errors.Is(err, ErrRejected) {
		return fmt.Errorf("%w: %w", jetstream.ErrTerminal, err)
	}
	return err
}

// NewLogBatchHandler returns the handler that publishes a consumed LogBatch to its browser
// channel. A nil logger discards.
//
// L1-M1-B02 D3 — the channel comes from the subject. src is the identity the consumer parsed
// from the subject and matched against every payload id, so the subject's host and container
// pick the channel and the payload's never do (L1 invariant 8; L1_SCOPE.md:26 named the MVP
// rule that chose it from the payload as the flaw). Invariant 2's half stands: the MsgMetadata
// parameter is accepted and never read, and no subject string, JetStream sequence or other
// transport metadata enters a browser payload. The envelope is the payload's own, whose ids
// equal src after the match.
//
// D12 — an empty src host or container (unreachable through a consumer), a batch missing
// batch_id, or one carrying no entries is terminal rather than transient: redelivery can never
// repair it, and a nak still costs a delivery of the bounded BACKEND_JETSTREAM_MAX_DELIVER, so it
// is logged once and acked without a publish. A payload whose own ids are empty never gets here:
// the consumer Terms and counts it (B02 D5).
func NewLogBatchHandler(c *Client, log *slog.Logger) jetstream.BatchHandler {
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return func(ctx context.Context, src subjects.Telemetry, b *messagingv1.LogBatch, _ *natsjs.MsgMetadata) error {
		// The count is bound on its own line and only ids and ints are ever logged: no log
		// content may reach an operational log (MVP_DESIGN.md §6.6, no-log-content-in-logs).
		hostID, containerID, batchID := src.HostID, src.ContainerID, b.GetBatchId()
		count := len(b.GetEntries())
		if hostID == "" || containerID == "" || batchID == "" || count == 0 {
			log.Error("log batch not publishable, acked without publishing",
				logging.BatchID(batchID), logging.HostID(hostID), logging.ContainerID(containerID),
				slog.Int("entry_count", count))
			return nil
		}
		return forConsumer(c.Publish(ctx, LogsChannel(hostID, containerID), LogBatchEnvelope(b)))
	}
}
