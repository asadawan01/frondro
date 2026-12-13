package natsclient

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// requests.go is the backend's whole Core NATS request surface (spec MVP-M1-B02 D11): typed,
// bounded, single-attempt helpers — three inventory reads, six stream controls (MVP-M3-B09), the
// one-shot log tail (MVP-M5-B14) and the stats window read (L1-M5-B15). No exported identifier
// accepts a subject or message, and roundTrip holds the backend's only RequestWithContext call.

// DefaultRequestTimeout bounds a request when RequestsConfig.Timeout is zero. It must equal
// config.DefaultNATSRequestTimeout (T4) and stay above the agent's 3 s Docker bound (D-26).
const DefaultRequestTimeout = 5 * time.Second

// Operation tokens used in errors. The six stream-control tokens are MVP-M3-B09's.
const (
	opHostInfo       = "host_info"
	opContainersList = "containers.list"
	opContainerGet   = "container.get"
	opLogsStart      = "logs.start"
	opLogsRenew      = "logs.renew"
	opLogsStop       = "logs.stop"
	opStatsStart     = "stats.start"
	opStatsRenew     = "stats.renew"
	opStatsStop      = "stats.stop"
	opLogsTail       = "logs.tail"
	opStatsWindow    = "stats.window"
)

// The stream_type wire values (control.proto). The agent rejects one that does not match the
// subject the request arrived on, so each method pairs its own constant with its own subject.
const (
	streamTypeLogs  = "logs"
	streamTypeStats = "stats"
)

var (
	// ErrHostUnavailable: the agent could not answer in time (timeout, no responder, backend
	// not connected, connection closed). The API layer renders it as 503 (D5).
	ErrHostUnavailable = errors.New("natsclient: host unavailable")
	// ErrDockerUnavailable: the agent answered ERROR_CODE_DOCKER_UNAVAILABLE. It wraps
	// ErrHostUnavailable, so errors.Is matches both (D4).
	ErrDockerUnavailable = fmt.Errorf("%w: docker unavailable", ErrHostUnavailable)
	ErrContainerNotFound = errors.New("natsclient: container not found")                   // ERROR_CODE_CONTAINER_NOT_FOUND
	ErrInvalidRequest    = errors.New("natsclient: agent rejected the request as invalid") // ERROR_CODE_INVALID_REQUEST
	ErrUnexpectedReply   = errors.New("natsclient: unexpected reply")                      // undecodable, or any other code
	ErrNotConnected      = errors.New("natsclient: not connected")                         // D12; always wrapped in ErrHostUnavailable
	// The two stream-control reply codes MVP-M1-B02 left unclassified. Both wrap
	// ErrUnexpectedReply, exactly as ErrDockerUnavailable wraps ErrHostUnavailable, so
	// errors.Is still matches it and the API layer's existing rendering is unchanged
	// (spec MVP-M3-B09 D2). The demand manager retries both on its next tick.
	ErrContainerNotRunning = fmt.Errorf("%w: container not running", ErrUnexpectedReply)       // ERROR_CODE_CONTAINER_NOT_RUNNING
	ErrStreamLimitExceeded = fmt.Errorf("%w: agent stream limit exceeded", ErrUnexpectedReply) // ERROR_CODE_LIMIT_EXCEEDED
)

// StreamOptions are the per-request log options of StartStreamRequest. Stats ignores every
// field: the agent passes a zero option set for a stats stream.
type StreamOptions struct {
	// TailLines 0 means the agent's DEFAULT_TAIL_LINES, not "no history" — proto3 uint32 has
	// no presence, so the agent cannot tell 0 from unset.
	TailLines         uint32
	IncludeStdout     bool
	IncludeStderr     bool
	IncludeTimestamps bool // stated on the wire; the agent never reads it (spec MVP-M3-B09 D13)
}

// streamKind selects which of control.proto's three stream-control request shapes a call sends.
type streamKind int

const (
	kindStart streamKind = iota
	kindRenew
	kindStop
)

// RequestsConfig configures NewRequests.
type RequestsConfig struct {
	Timeout          time.Duration                // zero → DefaultRequestTimeout; config validates 4s–20s
	NoResponderTotal *metrics.CounterVec          // required: nats_no_responder_total{host_id} (D7; L1-M2-X06 D9)
	Rejections       *admission.Rejections        // required: the process's one telemetry_rejected_total (spec L1-M5-B15 D2)
	RequestID        func(context.Context) string // nil, or "" returned → a fresh 32-hex id (D1)
	Logger           *slog.Logger                 // nil → discard
}

// Requests issues the backend's typed Core NATS requests on one Client. Safe for concurrent use;
// it holds no goroutine and no per-call state.
type Requests struct {
	nc           *nats.Conn
	timeout      time.Duration
	noResponders *metrics.CounterVec
	rejections   *admission.Rejections
	idFrom       func(context.Context) string
	requesterID  string // captured from the client, so no method can be passed the wrong one (D13)
	log          *slog.Logger
}

// controlReply is what the three control.proto reply types share (D-17).
type controlReply interface {
	proto.Message
	GetErrorCode() messagingv1.ErrorCode
}

// NewRequests builds the request client on c. It touches no network.
func NewRequests(c *Client, cfg RequestsConfig) (*Requests, error) {
	if c == nil {
		return nil, errors.New("natsclient: requests: nil client")
	}
	if cfg.NoResponderTotal == nil {
		return nil, errors.New("natsclient: requests: nil no-responder counter")
	}
	if cfg.Rejections == nil {
		return nil, errors.New("natsclient: requests: nil rejections")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Requests{nc: c.nc, timeout: timeout, noResponders: cfg.NoResponderTotal, rejections: cfg.Rejections,
		idFrom: cfg.RequestID, requesterID: c.RequesterID(), log: log}, nil
}

// GetHostInfo asks hostID's agent for its Docker host summary.
func (r *Requests) GetHostInfo(ctx context.Context, hostID string) (*messagingv1.HostInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opHostInfo, err)
	}
	subject, err := subjects.AgentRPCHostInfo(hostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opHostInfo, err)
	}
	id := r.requestID(ctx)
	log := r.log.With(logging.RequestID(id), logging.HostID(hostID), slog.String("subject", subject))
	resp := &messagingv1.HostInfo{}
	if err := r.roundTrip(ctx, log, opHostInfo, hostID, subject, &messagingv1.GetHostInfoRequest{RequestId: id}, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// ListContainers asks hostID's agent for its normalized container inventory. Zero containers is
// a nil slice with a nil error (G7).
func (r *Requests) ListContainers(ctx context.Context, hostID string) ([]*messagingv1.ContainerSummary, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opContainersList, err)
	}
	subject, err := subjects.AgentRPCContainersList(hostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opContainersList, err)
	}
	id := r.requestID(ctx)
	log := r.log.With(logging.RequestID(id), logging.HostID(hostID), slog.String("subject", subject))
	resp := &messagingv1.ListContainersResponse{}
	if err := r.roundTrip(ctx, log, opContainersList, hostID, subject, &messagingv1.ListContainersRequest{RequestId: id}, resp); err != nil {
		return nil, err
	}
	return resp.GetContainers(), nil
}

// GetContainer asks hostID's agent for one container. containerID is checked subject-safe here;
// the agent narrows it to a full 64-hex id (D13, D-25).
func (r *Requests) GetContainer(ctx context.Context, hostID, containerID string) (*messagingv1.ContainerDetail, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opContainerGet, err)
	}
	subject, err := subjects.AgentRPCContainerGet(hostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opContainerGet, err)
	}
	if err := subjects.ValidateContainerID(containerID); err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opContainerGet, err)
	}
	id := r.requestID(ctx)
	log := r.log.With(logging.RequestID(id), logging.HostID(hostID), slog.String("subject", subject),
		logging.ContainerID(containerID))
	resp := &messagingv1.ContainerDetail{}
	req := &messagingv1.GetContainerRequest{RequestId: id, ContainerId: containerID}
	if err := r.roundTrip(ctx, log, opContainerGet, hostID, subject, req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// UntilInRange reports whether t can travel as until_unix_nano: strictly after the Unix epoch
// (0 on the wire means no bound) and no later than time.Unix(0, math.MaxInt64), past which
// UnixNano is undefined (L1-M2-B12 D3).
func UntilInRange(t time.Time) bool {
	return t.After(time.Unix(0, 0)) && !t.After(time.Unix(0, math.MaxInt64))
}

// TailLogs asks hostID's agent for a bounded, one-shot read of containerID's last lines stamped
// ≤ until (spec MVP-M5-B14; A14 §6.6). lines 0 = the agent's DEFAULT_TAIL_LINES. A zero until
// sends until_unix_nano = 0: no bound, so hostID's daemon cuts at its own now (L1-M2-B12 D1;
// A14 D8). A non-zero until outside UntilInRange is refused before anything is sent (D4). Both
// include flags are always set, as on the live stream (D11).
func (r *Requests) TailLogs(ctx context.Context, hostID, containerID string, lines uint32, until time.Time) (*messagingv1.TailLogsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opLogsTail, err)
	}
	subject, err := subjects.AgentRPCLogsTail(hostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opLogsTail, err)
	}
	if err := subjects.ValidateContainerID(containerID); err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opLogsTail, err)
	}
	var untilNs int64 // 0 = no bound
	if !until.IsZero() {
		if !UntilInRange(until) {
			return nil, fmt.Errorf("natsclient: %s: until is outside (Unix epoch, 2262-04-11T23:47:16.854775807Z]", opLogsTail)
		}
		untilNs = until.UnixNano()
	}
	id := r.requestID(ctx)
	log := r.log.With(logging.RequestID(id), logging.HostID(hostID), slog.String("subject", subject),
		logging.ContainerID(containerID))
	resp := &messagingv1.TailLogsResponse{}
	req := &messagingv1.TailLogsRequest{
		RequestId: id, RequesterId: r.requesterID, ContainerId: containerID, TailLines: lines,
		UntilUnixNano: untilNs, IncludeStdout: true, IncludeStderr: true,
	}
	if err := r.roundTrip(ctx, log, opLogsTail, hostID, subject, req, resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// StatsWindow asks hostID's agent for containerID's in-memory stats window (spec L1-M5-B15;
// D-129): one bounded read, oldest first; an unsampled container is a success with no samples.
// Every sample must name hostID and containerID (invariant 8, D2): one that does not fails the
// whole reply, counted once in Rejections under the requested host.
func (r *Requests) StatsWindow(ctx context.Context, hostID, containerID string) (*messagingv1.GetStatsWindowResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opStatsWindow, err)
	}
	subject, err := subjects.AgentRPCStatsWindow(hostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opStatsWindow, err)
	}
	if err := subjects.ValidateContainerID(containerID); err != nil {
		return nil, fmt.Errorf("natsclient: %s: %w", opStatsWindow, err)
	}
	id := r.requestID(ctx)
	log := r.log.With(logging.RequestID(id), logging.HostID(hostID), slog.String("subject", subject),
		logging.ContainerID(containerID))
	resp := &messagingv1.GetStatsWindowResponse{}
	req := &messagingv1.GetStatsWindowRequest{RequestId: id, RequesterId: r.requesterID, ContainerId: containerID}
	if err := r.roundTrip(ctx, log, opStatsWindow, hostID, subject, req, resp); err != nil {
		return nil, err
	}
	// The identity the backend asked for, both ids already validated above (D2, R1).
	src := subjects.Telemetry{Kind: subjects.KindStats, HostID: hostID, ContainerID: containerID}
	for _, s := range resp.GetSamples() {
		if reason, err := admission.Match(src, s.GetHostId(), s.GetContainerId()); err != nil {
			r.rejections.Reject(src, reason, err)
			// No payload id and no error text here: the rate-limited Rejections line has them (D13).
			log.Warn("nats request failed", slog.String("reason", string(reason)))
			return nil, fmt.Errorf("natsclient: %s %s: %w: %w", opStatsWindow, hostID, ErrUnexpectedReply, err)
		}
	}
	return resp, nil
}

// StartLogStream asks hostID's agent to open or join containerID's log stream under this
// backend's requester lease, and returns the stream_generation the agent granted. It is
// idempotent: a repeat under the same requester_id renews rather than opens a second stream.
func (r *Requests) StartLogStream(ctx context.Context, hostID, containerID string, lease time.Duration, opts StreamOptions) (string, error) {
	return r.streamControl(ctx, kindStart, opLogsStart, streamTypeLogs, subjects.AgentRPCLogsStart, hostID, containerID, lease, opts)
}

// RenewLogStream extends this backend's log lease on containerID for another lease period.
// An agent holding no lease for this requester answers ERROR_CODE_INVALID_REQUEST, which is a
// signal to start again rather than a failure.
func (r *Requests) RenewLogStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error) {
	return r.streamControl(ctx, kindRenew, opLogsRenew, streamTypeLogs, subjects.AgentRPCLogsRenew, hostID, containerID, lease, StreamOptions{})
}

// StopLogStream drops this backend's log lease on containerID. It is a courtesy: an accepted
// reply means the agent holds no lease for this requester, never that the Docker stream closed.
func (r *Requests) StopLogStream(ctx context.Context, hostID, containerID string) error {
	_, err := r.streamControl(ctx, kindStop, opLogsStop, streamTypeLogs, subjects.AgentRPCLogsStop, hostID, containerID, 0, StreamOptions{})
	return err
}

// StartStatsStream is StartLogStream for containerID's stats stream; the agent ignores the log
// options, so this method takes none.
func (r *Requests) StartStatsStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error) {
	return r.streamControl(ctx, kindStart, opStatsStart, streamTypeStats, subjects.AgentRPCStatsStart, hostID, containerID, lease, StreamOptions{})
}

// RenewStatsStream extends this backend's stats lease on containerID.
func (r *Requests) RenewStatsStream(ctx context.Context, hostID, containerID string, lease time.Duration) (string, error) {
	return r.streamControl(ctx, kindRenew, opStatsRenew, streamTypeStats, subjects.AgentRPCStatsRenew, hostID, containerID, lease, StreamOptions{})
}

// StopStatsStream drops this backend's stats lease on containerID, with StopLogStream's caveat.
func (r *Requests) StopStatsStream(ctx context.Context, hostID, containerID string) error {
	_, err := r.streamControl(ctx, kindStop, opStatsStop, streamTypeStats, subjects.AgentRPCStatsStop, hostID, containerID, 0, StreamOptions{})
	return err
}

// streamControl is the single body behind those six: the ctx pre-check, the packages/subjects
// constructor, the container-id check, one of control.proto's three request shapes, roundTrip,
// then the accepted check. requester_id always comes from the client, so sending the wrong one
// is unrepresentable (D13). roundTrip keeps error_code as its classifier; once that is
// UNSPECIFIED, accepted is what remains to decide success here (D3).
func (r *Requests) streamControl(ctx context.Context, kind streamKind, op, streamType string,
	build func(string) (string, error), hostID, containerID string, lease time.Duration, opts StreamOptions,
) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("natsclient: %s: %w", op, err)
	}
	subject, err := build(hostID)
	if err != nil {
		return "", fmt.Errorf("natsclient: %s: %w", op, err)
	}
	if err := subjects.ValidateContainerID(containerID); err != nil {
		return "", fmt.Errorf("natsclient: %s: %w", op, err)
	}
	id := r.requestID(ctx)
	log := r.log.With(logging.RequestID(id), logging.HostID(hostID), slog.String("subject", subject),
		logging.ContainerID(containerID), logging.RequesterID(r.requesterID))

	var req proto.Message
	switch kind {
	case kindStart:
		req = &messagingv1.StartStreamRequest{
			RequestId: id, RequesterId: r.requesterID, HostId: hostID, ContainerId: containerID,
			StreamType: streamType, LeaseSeconds: leaseSeconds(lease), TailLines: opts.TailLines,
			IncludeStdout: opts.IncludeStdout, IncludeStderr: opts.IncludeStderr,
			IncludeTimestamps: opts.IncludeTimestamps,
		}
	case kindRenew:
		req = &messagingv1.RenewStreamRequest{
			RequestId: id, RequesterId: r.requesterID, HostId: hostID, ContainerId: containerID,
			StreamType: streamType, LeaseSeconds: leaseSeconds(lease),
		}
	default: // kindStop carries neither a lease nor options.
		req = &messagingv1.StopStreamRequest{
			RequestId: id, RequesterId: r.requesterID, HostId: hostID, ContainerId: containerID,
			StreamType: streamType,
		}
	}
	resp := &messagingv1.StreamControlResponse{}
	if err := r.roundTrip(ctx, log, op, hostID, subject, req, resp); err != nil {
		return "", err
	}
	if !resp.GetAccepted() {
		log.Warn("nats request failed", slog.Bool("accepted", false))
		return "", fmt.Errorf("natsclient: %s %s: %w (not accepted)", op, hostID, ErrUnexpectedReply)
	}
	return resp.GetStreamGeneration(), nil
}

// leaseSeconds renders a lease as whole seconds for the wire. Zero or negative sends 0, which
// the agent reads as its own configured default; the backend's config range keeps real values
// inside the agent's clamp window, so the clamp is unreachable from here.
func leaseSeconds(lease time.Duration) uint32 {
	switch seconds := int64(lease / time.Second); {
	case seconds <= 0:
		return 0
	case seconds > math.MaxUint32:
		return math.MaxUint32
	default:
		return uint32(seconds)
	}
}

// roundTrip sends one request bounded by min(ctx deadline, r.timeout) and interprets the reply
// per the spec §6.3 outcome table. It never retries and starts no goroutine (D6, D11).
func (r *Requests) roundTrip(ctx context.Context, log *slog.Logger, op, hostID, subject string, req proto.Message, resp controlReply) error {
	b, err := proto.Marshal(req)
	if err != nil {
		return fmt.Errorf("natsclient: %s encode: %w", op, err)
	}
	// A publish while disconnected leaks its resp-map entry inside nats.go (spec §7 F4), so an
	// outage fails here without calling it (D12).
	if !r.nc.IsConnected() {
		err := hostUnavailable(op, hostID, ErrNotConnected)
		log.Warn("nats request failed", slog.Int64("duration_ms", 0), slog.Any("error", err))
		return err
	}

	rctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	start := time.Now()
	msg, err := r.nc.RequestWithContext(rctx, subject, b)
	elapsed := slog.Int64("duration_ms", time.Since(start).Milliseconds())
	if err != nil {
		// Canceled first: a parent cancelled mid-wait is a client that went away, not a host fault (G3).
		if errors.Is(err, context.Canceled) {
			log.Debug("nats request cancelled", elapsed)
			return fmt.Errorf("natsclient: %s %s: %w", op, hostID, err)
		}
		if errors.Is(err, nats.ErrNoResponders) {
			// The only increment site (D7), on the requested host's series (L1_SCOPE.md §3.7;
			// spec L1-M2-X06 D9). hostID is registry-resolved or proxy-admitted before any
			// request, so the series stay N (L1-M2-X06 D7).
			r.noResponders.With(hostID).Inc()
		}
		err = hostUnavailable(op, hostID, err)
		log.Warn("nats request failed", elapsed, slog.Any("error", err))
		return err
	}

	if err := proto.Unmarshal(msg.Data, resp); err != nil {
		err = fmt.Errorf("natsclient: %s %s: %w: %w", op, hostID, ErrUnexpectedReply, err)
		log.Warn("nats request failed", elapsed, slog.Any("error", err))
		return err
	}
	// Success is decided by error_code alone, and error_message never enters an error or a log (D4).
	var sentinel error
	switch code := resp.GetErrorCode(); code {
	case messagingv1.ErrorCode_ERROR_CODE_UNSPECIFIED:
		log.Debug("nats request ok", elapsed)
		return nil
	case messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE:
		sentinel = ErrDockerUnavailable
	case messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND:
		sentinel = ErrContainerNotFound
	case messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST:
		sentinel = ErrInvalidRequest
	// The two stream-control codes, classified in MVP-M3-B09 D2; both still wrap ErrUnexpectedReply.
	case messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_RUNNING:
		sentinel = ErrContainerNotRunning
	case messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED:
		sentinel = ErrStreamLimitExceeded
	default: // an unknown number stays unclassified (D-17)
		sentinel = ErrUnexpectedReply
	}
	code := resp.GetErrorCode()
	log.Warn("nats request failed", elapsed, slog.String("error_code", code.String()))
	return fmt.Errorf("natsclient: %s %s: %w (%s)", op, hostID, sentinel, code)
}

// hostUnavailable wraps a transport cause so errors.Is matches both ErrHostUnavailable and it (D5).
func hostUnavailable(op, hostID string, cause error) error {
	return fmt.Errorf("natsclient: %s %s: %w: %w", op, hostID, ErrHostUnavailable, cause)
}

// requestID is the injected id when non-empty, else a fresh one per call (D1).
func (r *Requests) requestID(ctx context.Context) string {
	if r.idFrom != nil {
		if id := r.idFrom(ctx); id != "" {
			return id
		}
	}
	return newRequestID()
}

// newRequestID is 32 lower-hex characters from crypto/rand, mirroring api.newRequestID.
func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error (Go ≥ 1.24)
	return hex.EncodeToString(b[:])
}
