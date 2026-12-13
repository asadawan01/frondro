package natsclient

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// streamcontrol.go is the agent's demand surface: the six rpc.logs.* / rpc.stats.* handler
// bodies and the decode-and-normalise helpers they share (spec MVP-M3-A10 D13). Since
// MVP-M3-A12 all six reach the registry; the two triples differ only in the stream type
// their route binds, which decodeControl takes as a parameter (spec MVP-M3-A12 D12). The
// enumerated routes table, reply and failureMessage stay in requests.go, which is invariant
// 3's named enforcement point (MVP_DESIGN.md §2 :76) — only bodies live here. The seventh
// rpc.logs.* subject, rpc.logs.tail, is deliberately not here: it never reaches the registry,
// so it lives in logstail.go (spec MVP-M5-A14 D9).
//
// A Docker source exists because, and only because, something asked for one. Nothing in this
// file opens a stream on its own, and every handler answers exactly once.

// The window a wire lease is clamped into. Byte-identical to config.go's minStreamLease /
// maxStreamLease, which are ARCHITECTURE.md §6.3 :788-794's suggested ranges read as the
// operator contract. An over-bound request is clamped, never rejected: the upper bound alone
// gives the whole security property, and rejecting would lose a viewer's logs over a field
// the backend can fix (spec MVP-M3-A10 D7).
const (
	MinWireLease = 30 * time.Second
	MaxWireLease = 60 * time.Second
)

// DefaultTailLines is the fallback when RequestsConfig leaves it unset. Production passes
// config.DefaultTailLines, which is byte-identical, and .env.example:28 documents it.
const DefaultTailLines = 500

// controlRequest is what StartStreamRequest, RenewStreamRequest and StopStreamRequest share.
// It is what lets one prologue serve all three handlers without dispatching on m.Subject.
type controlRequest interface {
	proto.Message
	GetRequestId() string
	GetRequesterId() string
	GetContainerId() string
	GetStreamType() string
}

// controlErrorCode maps an error from the registry or the Docker layer onto the closed
// ErrorCode enum of control.proto:14-21 (spec MVP-M3-A10 D2). The stream sentinels branch
// first, then docker.ErrorCode handles its own — a registry open failure is %w-wrapped, so
// errors.Is still finds the docker sentinel underneath it. The default is required (D-17) and
// arrives through docker.ErrorCode's own.
//
// ErrNoActiveLease is INVALID_REQUEST rather than CONTAINER_NOT_FOUND because the remedy is a
// Start, not a retry; telling the backend the container is gone would trigger the wrong one.
func controlErrorCode(err error) messagingv1.ErrorCode {
	switch {
	case err == nil:
		return messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	case errors.Is(err, stream.ErrStreamLimitExceeded):
		return messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED
	case errors.Is(err, stream.ErrInvalidLogicalKey),
		errors.Is(err, stream.ErrStreamTypeUnsupported),
		errors.Is(err, stream.ErrNoActiveLease):
		return messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST
	case errors.Is(err, stream.ErrRegistryClosed):
		return messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE
	default:
		return docker.ErrorCode(err)
	}
}

// The three rpc.logs.* handlers. Order (the house shape, requests.go): decode → route check →
// reply-subject check → normalise → pre-flight → registry call → exactly one reply. None
// starts a goroutine and none blocks on a Docker Close (MVP-M3-A09 R3).

func (h *requestHandlers) logsStart(m *nats.Msg) {
	var req messagingv1.StartStreamRequest
	log, key, ok := h.decodeControl(m, &req, stream.StreamTypeLogs)
	if !ok {
		return
	}
	lease := h.wireLease(log, req.GetLeaseSeconds())
	opts := stream.OpenOptions{
		TailLines:     h.wireTailLines(req.GetTailLines()),
		IncludeStdout: req.GetIncludeStdout(),
		IncludeStderr: req.GetIncludeStderr(),
	}
	ctx, cancel := context.WithTimeout(h.base, h.timeout)
	defer cancel()
	if !h.runningPrecheck(ctx, log, m, key) {
		return
	}
	generation, err := h.reg.Start(ctx, key, req.GetRequesterId(), lease, opts)
	if err != nil {
		h.rejectControl(log, m, controlErrorCode(err), err)
		return
	}
	log.Info("rpc handled", logging.StreamGeneration(generation), slog.Int("tail_lines", opts.TailLines))
	h.reply(log, m, &messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: generation})
}

// runningPrecheck is the only producer of CONTAINER_NOT_RUNNING (spec MVP-M3-A10 D3): neither
// OpenLogs nor OpenStats learns run state, so it has to come from the Engine. It is skipped
// once a generation is in force — an open stream already proves the container runs, and a
// join must cost no Docker round trip (D14). ok == false means the exchange is already over.
func (h *requestHandlers) runningPrecheck(ctx context.Context, log *slog.Logger, m *nats.Msg,
	key stream.LogicalKey) bool {
	if _, live := h.reg.Generation(key); live {
		return true
	}
	detail, err := h.eng.GetContainer(ctx, key.ContainerID)
	if err != nil {
		h.rejectControl(log, m, controlErrorCode(err), err)
		return false
	}
	if state := detail.GetContainer().GetState(); state != messagingv1.ContainerState_CONTAINER_STATE_RUNNING {
		h.rejectControl(log.With(slog.String("container_state", state.String())), m,
			messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_RUNNING, nil)
		return false
	}
	return true
}

func (h *requestHandlers) logsRenew(m *nats.Msg) {
	var req messagingv1.RenewStreamRequest
	log, key, ok := h.decodeControl(m, &req, stream.StreamTypeLogs)
	if !ok {
		return
	}
	// Renew performs no I/O and opens nothing, which is why it takes no context. A requester
	// holding no lease gets ErrNoActiveLease; re-establishing demand is a Start (A09 D4).
	generation, err := h.reg.Renew(key, req.GetRequesterId(), h.wireLease(log, req.GetLeaseSeconds()))
	if err != nil {
		h.rejectControl(log, m, controlErrorCode(err), err)
		return
	}
	log.Info("rpc handled", logging.StreamGeneration(generation))
	h.reply(log, m, &messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: generation})
}

func (h *requestHandlers) logsStop(m *nats.Msg) {
	var req messagingv1.StopStreamRequest
	log, key, ok := h.decodeControl(m, &req, stream.StreamTypeLogs)
	if !ok {
		return
	}
	// accepted=true means "you hold no lease on this key" — true whether or not this requester
	// ever did — and never "the Docker stream is closed": the sweeper closes it later, after
	// the idle grace (spec MVP-M3-A10 D12; A09 R3). The generation is read before the drop, so
	// the reply names the stream the requester was holding.
	generation, _ := h.reg.Generation(key)
	if err := h.reg.Stop(key, req.GetRequesterId()); err != nil {
		h.rejectControl(log, m, controlErrorCode(err), err)
		return
	}
	log.Info("rpc handled", logging.StreamGeneration(generation))
	h.reply(log, m, &messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: generation})
}

// The three rpc.stats.* handlers, since MVP-M3-A12 the logs triple with one word changed.
// They pass a zero OpenOptions: TailLines, IncludeStdout and IncludeStderr are log-only and
// openStats ignores them, and the registry overwrites NewGeneration (spec MVP-M3-A12 §6.5).

func (h *requestHandlers) statsStart(m *nats.Msg) {
	var req messagingv1.StartStreamRequest
	log, key, ok := h.decodeControl(m, &req, stream.StreamTypeStats)
	if !ok {
		return
	}
	lease := h.wireLease(log, req.GetLeaseSeconds())
	ctx, cancel := context.WithTimeout(h.base, h.timeout)
	defer cancel()
	if !h.runningPrecheck(ctx, log, m, key) {
		return
	}
	generation, err := h.reg.Start(ctx, key, req.GetRequesterId(), lease, stream.OpenOptions{})
	if err != nil {
		h.rejectControl(log, m, controlErrorCode(err), err)
		return
	}
	log.Info("rpc handled", logging.StreamGeneration(generation))
	h.reply(log, m, &messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: generation})
}

func (h *requestHandlers) statsRenew(m *nats.Msg) {
	var req messagingv1.RenewStreamRequest
	log, key, ok := h.decodeControl(m, &req, stream.StreamTypeStats)
	if !ok {
		return
	}
	generation, err := h.reg.Renew(key, req.GetRequesterId(), h.wireLease(log, req.GetLeaseSeconds()))
	if err != nil {
		h.rejectControl(log, m, controlErrorCode(err), err)
		return
	}
	log.Info("rpc handled", logging.StreamGeneration(generation))
	h.reply(log, m, &messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: generation})
}

func (h *requestHandlers) statsStop(m *nats.Msg) {
	var req messagingv1.StopStreamRequest
	log, key, ok := h.decodeControl(m, &req, stream.StreamTypeStats)
	if !ok {
		return
	}
	generation, _ := h.reg.Generation(key)
	if err := h.reg.Stop(key, req.GetRequesterId()); err != nil {
		h.rejectControl(log, m, controlErrorCode(err), err)
		return
	}
	log.Info("rpc handled", logging.StreamGeneration(generation))
	h.reply(log, m, &messagingv1.StreamControlResponse{Accepted: true, StreamGeneration: generation})
}

// decodeControl is the shared prologue of all six handlers: decode, check the reply subject,
// check the request's stream_type against the route's, and build the logical key. It answers
// every rejection itself, so ok == false means the exchange is already over.
//
// st is the route's own stream type and is never inferred from m.Subject. It is a parameter
// rather than a constant because a copy-pasted prologue that left StreamTypeLogs in a stats
// route would build a **logs** key from a stats request — and hand a stats requester the
// JetStream log path (MVP_DESIGN.md §2 invariant 6; spec MVP-M3-A12 D12).
//
// The container id reaches the logger only once the key has validated: an invalid id is
// caller input and stays out of the log (requests.go D16).
func (h *requestHandlers) decodeControl(m *nats.Msg, req controlRequest,
	st stream.StreamType) (*slog.Logger, stream.LogicalKey, bool) {
	err := proto.Unmarshal(m.Data, req)
	log := h.log.With(logging.RequestID(req.GetRequestId()), slog.String("subject", m.Subject))
	if err != nil {
		h.rejectControl(log, m, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, err)
		return nil, stream.LogicalKey{}, false
	}
	if m.Reply == "" {
		log.Warn("rpc request without reply subject")
		return nil, stream.LogicalKey{}, false
	}
	log = log.With(logging.RequesterID(req.GetRequesterId()))
	// The route binds the stream type; m.Subject is never inspected. An empty stream_type is
	// the zero value of a minimal caller and takes the route's own type.
	if want := req.GetStreamType(); want != "" && want != string(st) {
		h.rejectControl(log, m, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, nil)
		return nil, stream.LogicalKey{}, false
	}
	key := stream.LogicalKey{HostID: h.hostID, ContainerID: req.GetContainerId(), StreamType: st}
	if err := key.Validate(); err != nil {
		h.rejectControl(log, m, controlErrorCode(err), err)
		return nil, stream.LogicalKey{}, false
	}
	return log.With(logging.ContainerID(key.ContainerID)), key, true
}

// rejectControl answers one control request with the fixed text for code and exactly one
// reply. The wire text never carries err.Error(), which holds the daemon host and the daemon's
// own message (requests.go D12).
func (h *requestHandlers) rejectControl(log *slog.Logger, m *nats.Msg, code messagingv1.ErrorCode, cause error) {
	attrs := []any{slog.String("error_code", code.String())}
	if cause != nil {
		attrs = append(attrs, slog.Any("error", cause))
	}
	log.Warn("rpc failed", attrs...)
	h.reply(log, m, &messagingv1.StreamControlResponse{ErrorCode: code, ErrorMessage: failureMessage(code)})
}

// wireLease turns control.proto's uint32 lease_seconds into the duration the registry is
// asked for: 0 keeps the registry's configured default (A09 D1), and any positive value is
// clamped into [MinWireLease, MaxWireLease] rather than rejected (spec MVP-M3-A10 D7). The
// conversion is taken from the getter, so the widest uint32 is 4.29e18 ns — inside int64 —
// and no wire value can construct a negative duration: stream.LeaseNoExpiry is unreachable
// from here (D15).
func (h *requestHandlers) wireLease(log *slog.Logger, seconds uint32) time.Duration {
	if seconds == 0 {
		return 0
	}
	requested := time.Duration(seconds) * time.Second
	granted := requested
	switch {
	case granted < MinWireLease:
		granted = MinWireLease
	case granted > MaxWireLease:
		granted = MaxWireLease
	}
	if granted != requested {
		log.Warn("lease clamped",
			slog.Uint64("lease_seconds_requested", uint64(seconds)),
			slog.Int64("lease_seconds_granted", int64(granted/time.Second)))
	}
	return granted
}

// wireTailLines resolves tail_lines. 0 means the agent's configured DEFAULT_TAIL_LINES:
// proto3 uint32 has no presence, so 0 is indistinguishable from unset, and Docker's tail=0
// returns no history at all — a literal zero would silently defeat first-viewer replay. A
// value above docker.MaxTailLines is clamped down, not rejected (spec MVP-M3-A10 D8).
func (h *requestHandlers) wireTailLines(lines uint32) int {
	if lines == 0 {
		return h.tailLines
	}
	if lines > docker.MaxTailLines {
		return docker.MaxTailLines
	}
	return int(lines) //nolint:gosec // G115: bounded by docker.MaxTailLines immediately above
}
