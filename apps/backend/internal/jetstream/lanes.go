package jetstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	"github.com/asadawan01/frondro/apps/backend/internal/lanes"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// This file is the host lanes behind each durable and the whole ack decision for a handled
// message (L1_DESIGN.md §5 "lanes.go"; spec L1-M2-B09 §6.2). It is invariant 9's enforcement
// point on both durables: no shared serial budget across hosts.
//
// D2 — the cut sits after full admission. The nats.go dispatch goroutine still runs metadata →
// Parse → decode → Match → CheckRegistered → shutdown check, and every rejection, unregistered
// Ack, registry failure and undecodable Term settles there, never occupying a lane (D-94; spec
// L1-M1-B02 H6). Only an admitted message is handed off, to lane lanes.Index(src.HostID, n) of
// the subject's host (L1 invariant 8), never a payload id.
//
// D4, D5 — the hand-off never blocks. A lane queues max(1, MaxAckPending/HostLanes) messages, so
// all queues together hold at most the server's window. A full lane delays the message
// (NakWithDelay) and never sheds it, except on its final permitted delivery, which is Termed and
// counted as delivery_exhausted.
//
// D7–D10 — settling is three-way, exactly once per message: Ack on success; an error wrapping
// ErrTerminal is Termed and counted as publish_rejected; any other error is NakWithDelay'd, or
// Termed and counted as delivery_exhausted on the delivery that reached MaxDeliver, so a message
// a lane settled never reaches the server's silent MAX_DELIVERIES drop. Counting goes through
// the one admission.Rejections, under the subject's host. A plain Nak, InProgress and
// TermWithReason are never sent (D11).

// ErrTerminal marks a handler error that no redelivery can fix (spec L1-M2-B09 D7, D8). The lane
// Terms the message once and counts it as publish_rejected. Wrap it:
// fmt.Errorf("%w: %w", jetstream.ErrTerminal, err). Any other error is retried.
var ErrTerminal = errors.New("jetstream: terminal handler error")

// laneFullLogInterval is the overflow line's per-lane limiter window (L1_DESIGN.md §6.6: a
// dropped or delayed message is logged at most once per minute, with counts).
const laneFullLogInterval = time.Minute

// checkLaneBounds is both constructors' D18 check: each bound is required, with no default. A
// zero NakDelay would make NakWithDelay a plain Nak, an immediate redelivery loop (§7 gotcha 2).
func checkLaneBounds(what string, hostLanes, maxDeliver int, nakDelay time.Duration) error {
	switch {
	case hostLanes < 1:
		return fmt.Errorf("jetstream: %s host_lanes %d must be at least 1", what, hostLanes)
	case maxDeliver < 2:
		return fmt.Errorf("jetstream: %s max_deliver %d must be at least 2", what, maxDeliver)
	case nakDelay <= 0:
		return fmt.Errorf("jetstream: %s nak_delay %v must be positive", what, nakDelay)
	}
	return nil
}

// hostLanes is one durable's lanes and its settle policy. Start builds it, Stop stops it.
type hostLanes struct {
	set        *lanes.Set
	depth      int
	consumer   string // ConsumerLogs or ConsumerEvents, for log lines
	maxDeliver uint64
	nakDelay   time.Duration
	rej        *admission.Rejections
	log        *slog.Logger
	full       []fullLog // per lane; touched ONLY by the dispatch goroutine
}

// fullLog is one lane's overflow-line limiter: overflows since the previous line, and when that
// line was written (zero = never).
type fullLog struct {
	delayed uint64
	last    time.Time
}

// newHostLanes starts n lanes of depth max(1, maxAckPending/n) (D4). The caller has validated the
// bounds; an error here means it did not.
func newHostLanes(consumer string, n, maxAckPending, maxDeliver int, nakDelay time.Duration,
	rej *admission.Rejections, log *slog.Logger) (*hostLanes, error) {
	if err := checkLaneBounds(consumer, n, maxDeliver, nakDelay); err != nil {
		return nil, err
	}
	depth := max(1, maxAckPending/n)
	set, err := lanes.New(n, depth)
	if err != nil {
		return nil, fmt.Errorf("jetstream: %s host lanes: %w", consumer, err)
	}
	return &hostLanes{
		set: set, depth: depth, consumer: consumer,
		maxDeliver: uint64(maxDeliver), //nolint:gosec // G115: validated ≥ 2 by checkLaneBounds
		nakDelay:   nakDelay, rej: rej, log: log, full: make([]fullLog, n),
	}, nil
}

// dispatch runs on the nats.go dispatch goroutine, after admission and the shutdown check, and
// never blocks. run is the handler call; what and attrs name the message in the handler-failed
// line (ids and ints only, never payload content).
func (h *hostLanes) dispatch(ctx context.Context, msg natsjs.Msg, md *natsjs.MsgMetadata,
	src subjects.Telemetry, run func(context.Context) error, what string, attrs ...any) {
	lane, err := h.set.Submit(src.HostID, func() {
		if ctx.Err() != nil {
			return // shutting down: left unsettled, it redelivers after AckWait (B05 D4; D17)
		}
		h.settle(msg, md, src, run(ctx), what, attrs...)
	})
	switch {
	case err == nil:
	case errors.Is(err, lanes.ErrFull):
		h.overflow(msg, md, src, lane)
	default:
		// lanes.ErrClosed: Stop has begun. Left unsettled; it redelivers after AckWait (D5).
	}
}

// overflow settles a message its full lane refused, on the dispatch goroutine: delayed, never
// shed, unless this is its final permitted delivery (D5, D9).
func (h *hostLanes) overflow(msg natsjs.Msg, md *natsjs.MsgMetadata, src subjects.Telemetry, lane int) {
	if md.NumDelivered >= h.maxDeliver {
		h.exhausted(msg, md, src, fmt.Errorf("host lane %d full", lane))
		return
	}
	h.nak(msg)
	f := &h.full[lane]
	f.delayed++
	if now := time.Now(); f.last.IsZero() || now.Sub(f.last) >= laneFullLogInterval {
		h.log.Warn("host lane full, redelivery delayed",
			slog.String("consumer", h.consumer), slog.Int("lane", lane), logging.HostID(src.HostID),
			slog.Uint64("delayed", f.delayed), slog.String("nak_delay", h.nakDelay.String()))
		f.delayed, f.last = 0, now
	}
}

// settle runs on the lane goroutine: the whole ack decision for a handled message (§6.2).
func (h *hostLanes) settle(msg natsjs.Msg, md *natsjs.MsgMetadata, src subjects.Telemetry, err error, what string, attrs ...any) {
	switch {
	case err == nil:
		if aerr := msg.Ack(); aerr != nil {
			// The message redelivers, which is the designed fallback for a lost ack.
			h.log.Warn("jetstream ack failed", slog.String("consumer", h.consumer), logging.HostID(src.HostID),
				slog.Any("error", aerr))
		}
	case errors.Is(err, ErrTerminal):
		h.rej.Reject(src, admission.ReasonPublishRejected, err)
		h.term(msg)
	case md.NumDelivered >= h.maxDeliver:
		h.exhausted(msg, md, src, err)
	default:
		h.log.Warn(what+" handler failed", append(attrs, slog.Any("error", err))...)
		h.nak(msg)
	}
}

// exhausted ends a message on the delivery that reached MaxDeliver: counted under the subject's
// host, then Termed, so the server's uncounted MAX_DELIVERIES drop never sees it (D10).
func (h *hostLanes) exhausted(msg natsjs.Msg, md *natsjs.MsgMetadata, src subjects.Telemetry, err error) {
	h.rej.Reject(src, admission.ReasonDeliveryExhausted,
		fmt.Errorf("delivery %d of %d: %w", md.NumDelivered, h.maxDeliver, err))
	h.term(msg)
}

// nak redelivers after the delay. The delay is always positive (D18), so this is never a plain Nak.
func (h *hostLanes) nak(msg natsjs.Msg) {
	if err := msg.NakWithDelay(h.nakDelay); err != nil {
		h.log.Warn("jetstream nak failed", slog.String("consumer", h.consumer), slog.Any("error", err))
	}
}

func (h *hostLanes) term(msg natsjs.Msg) {
	if err := msg.Term(); err != nil {
		h.log.Warn("jetstream term failed", slog.String("consumer", h.consumer), slog.Any("error", err))
	}
}

// stop is D17 steps 2–3: no new hand-off, then wait for every queued job to run, bounded by ctx.
// The consumer then cancels its run context and joins with <-h.set.Done().
func (h *hostLanes) stop(ctx context.Context) error {
	h.set.Close()
	select {
	case <-h.set.Done():
		return nil
	case <-ctx.Done():
		return fmt.Errorf("jetstream: %s host lanes did not drain: %w", h.consumer, ctx.Err())
	}
}
