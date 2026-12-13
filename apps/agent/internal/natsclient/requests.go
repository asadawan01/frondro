package natsclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// requests.go is the agent's whole RPC surface (L1_DESIGN.md §2 invariant 3; spec
// MVP-M1-A03 D1, D5): eleven explicit handlers on eleven concrete Core NATS subjects — three
// read-only metadata queries; since MVP-M3-A10, the six stream-control subjects whose bodies
// live in streamcontrol.go; since MVP-M5-A14, one bounded one-shot log read whose body lives in
// logstail.go; and since L1-M5-A05, one bounded in-memory stats window read whose body lives in
// statswindow.go. None of them controls a container: the surface reads Docker and opens log
// streams, and never starts, stops or execs anything (ARCHITECTURE.md §17). Any other subject
// has no responder, so a requester fails fast instead of hanging.

// DefaultRequestTimeout bounds each handler's Docker call, inside Close's 5 s drain (D4).
const DefaultRequestTimeout = 3 * time.Second

// Per-subscription pending limits (invariant 5, D10). Unexported: not configuration.
const (
	requestPendingMsgs  = 32
	requestPendingBytes = 1 << 20
)

// RequestsConfig configures RegisterRequests.
type RequestsConfig struct {
	HostID  string        // pre-validated by config.Load
	Engine  docker.Engine // required; never *docker.Client (spec MVP-M1-A02 H1)
	Logger  *slog.Logger  // nil → discard; must descend from the root logger, which binds host_id (spec MVP-M6-A16 D5)
	Timeout time.Duration // zero → DefaultRequestTimeout; tests shorten it

	// Registry is required: the six stream-control rows are not optional, and a surface that
	// registered a different number of subjects depending on configuration would not be the
	// enumerated surface invariant 3 describes (spec MVP-M3-A10 D13).
	Registry *stream.Registry
	// DefaultTailLines is what tail_lines == 0 resolves to (spec MVP-M3-A10 D8); production
	// passes config.DefaultTailLines. Zero or negative takes DefaultTailLines.
	DefaultTailLines int
	// StatsWindow serves rpc.stats.window. nil → every window is empty (STATS_WINDOW_MAX_CONTAINERS
	// = 0). The route is registered either way (spec L1-M5-A05 D9). Never assign a nil
	// *sampler.Sampler: inside the interface it would not be nil (D6).
	StatsWindow StatsWindow
}

// StatsWindow is the read side of the always-on sampler (spec L1-M5-A04 D10, L1-M5-A05 D6): a
// copy of containerID's window, oldest first, or nil when it is not sampled. It must not block
// on I/O, and the caller never mutates the samples. *sampler.Sampler satisfies it.
type StatsWindow interface {
	Window(containerID string) []*messagingv1.ContainerStats
}

// Requests is the registered handler set. Close drains it with the connection; the tail and
// window workers it owns stop with the registration ctx and are joined by Wait.
type Requests struct {
	subs []*nats.Subscription // exactly len(routes), in routes order
	wg   sync.WaitGroup       // the tailConcurrency + windowConcurrency pool workers (MVP-M5-A14 D2; L1-M5-A05 D4)
}

// Wait blocks until every rpc.logs.tail and rpc.stats.window worker has returned. They return
// only once the ctx passed to RegisterRequests is done, so cancel it first — after the
// connection has drained.
func (r *Requests) Wait() { r.wg.Wait() }

// Count is the number of registered subjects, which main logs rather than a literal (spec
// L1-M5-A05 D16).
func (r *Requests) Count() int { return len(r.subs) }

// requestHandlers holds what every handler shares. base is the root of each request's
// Docker context, never context.Background() (D13).
type requestHandlers struct {
	base      context.Context
	eng       docker.Engine
	log       *slog.Logger
	timeout   time.Duration
	hostID    string           // the host half of every logical stream key (MVP-M3-A10)
	reg       *stream.Registry // the demand surface's one collaborator
	tailLines int              // what tail_lines == 0 means here
	replies   *replyLedger     // the Client's; nil records nothing (spec L1-M2-A03 D1, G4)

	tailSlots chan struct{} // cap tailConcurrency: one token per rpc.logs.tail read in flight
	tailJobs  chan tailJob  // unbuffered: the callback's handoff to a free worker

	window      StatsWindow    // nil → every window is empty (spec L1-M5-A05 D6)
	windowSlots chan struct{}  // cap windowConcurrency: its own pool, never the tail's (D4)
	windowJobs  chan windowJob // unbuffered, as tailJobs
}

// RegisterRequests subscribes the enumerated handler set on c. ctx is the base of every
// request's Docker context (D13). It does not wait on the network (D17): a subscribe
// permissions violation arrives later, on Fatal.
func RegisterRequests(ctx context.Context, c *Client, cfg RequestsConfig) (*Requests, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c == nil {
		return nil, errors.New("natsclient: requests: nil client")
	}
	if cfg.Engine == nil {
		return nil, errors.New("natsclient: requests: nil engine")
	}
	if cfg.Registry == nil {
		return nil, errors.New("natsclient: requests: nil stream registry")
	}
	tailLines := cfg.DefaultTailLines
	if tailLines <= 0 {
		tailLines = DefaultTailLines
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	h := &requestHandlers{
		base: ctx, eng: cfg.Engine, log: log, timeout: timeout,
		hostID: cfg.HostID, reg: cfg.Registry, tailLines: tailLines, replies: &c.replies,
		tailSlots: make(chan struct{}, tailConcurrency), tailJobs: make(chan tailJob),
		window: cfg.StatsWindow, windowSlots: make(chan struct{}, windowConcurrency), windowJobs: make(chan windowJob),
	}

	// The agent's entire RPC surface (invariant 3). One row per subject; adding a subject is a
	// reviewed code change here and a T2 edit. Never a wildcard; never dispatch on m.Subject.
	// Each row binds a handler to a *known* stream type, which is why the request's own
	// stream_type is only ever checked against the route's (spec MVP-M3-A10 §6.1).
	routes := []struct {
		subject func(hostID string) (string, error)
		handle  nats.MsgHandler
	}{
		{subjects.AgentRPCHostInfo, h.hostInfo},
		{subjects.AgentRPCContainersList, h.containersList},
		{subjects.AgentRPCContainerGet, h.containerGet},
		{subjects.AgentRPCLogsStart, h.logsStart},
		{subjects.AgentRPCLogsRenew, h.logsRenew},
		{subjects.AgentRPCLogsStop, h.logsStop},
		{subjects.AgentRPCStatsStart, h.statsStart},
		{subjects.AgentRPCStatsRenew, h.statsRenew},
		{subjects.AgentRPCStatsStop, h.statsStop},
		{subjects.AgentRPCLogsTail, h.logsTail},
		{subjects.AgentRPCStatsWindow, h.statsWindow},
	}

	r := &Requests{subs: make([]*nats.Subscription, 0, len(routes))}
	for _, row := range routes {
		subject, err := row.subject(cfg.HostID)
		if err != nil {
			r.unsubscribe()
			return nil, fmt.Errorf("natsclient: rpc subject: %w", err)
		}
		sub, err := c.nc.Subscribe(subject, row.handle)
		if err != nil {
			r.unsubscribe()
			return nil, fmt.Errorf("natsclient: subscribe %s: %w", subject, err)
		}
		r.subs = append(r.subs, sub)
		if err := sub.SetPendingLimits(requestPendingMsgs, requestPendingBytes); err != nil {
			r.unsubscribe()
			return nil, fmt.Errorf("natsclient: pending limits %s: %w", subject, err)
		}
	}
	// The rpc.logs.tail and rpc.stats.window pools: started once, only after every subscription
	// has succeeded, so a failed registration starts none. Each worker returns when ctx ends
	// (spec MVP-M5-A14 D1; L1-M5-A05 D4).
	r.wg.Add(tailConcurrency + windowConcurrency)
	for range tailConcurrency {
		go func() {
			defer r.wg.Done()
			h.tailWorker()
		}()
	}
	for range windowConcurrency {
		go func() {
			defer r.wg.Done()
			h.windowWorker()
		}()
	}
	return r, nil
}

// unsubscribe removes the subscriptions made so far by a registration that then failed.
func (r *Requests) unsubscribe() {
	for _, sub := range r.subs {
		_ = sub.Unsubscribe()
	}
}

// Each handler runs serially on its subscription's nats.go goroutine and starts none (D10).
// Order (D9): decode → reply-subject check → bounded Engine call → exactly one reply. The two
// exceptions are rpc.logs.tail and rpc.stats.window, whose callbacks hand the read to their own
// pools (logstail.go; statswindow.go, spec L1-M5-A05 D4).

func (h *requestHandlers) hostInfo(m *nats.Msg) {
	var req messagingv1.GetHostInfoRequest
	err := proto.Unmarshal(m.Data, &req)
	log := h.log.With(logging.RequestID(req.GetRequestId()), slog.String("subject", m.Subject))
	if err != nil {
		code := messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST
		log.Warn("rpc failed", slog.String("error_code", code.String()), slog.Any("error", err))
		h.reply(log, m, &messagingv1.HostInfo{ErrorCode: code, ErrorMessage: failureMessage(code)})
		return
	}
	if m.Reply == "" {
		log.Warn("rpc request without reply subject")
		return
	}
	ctx, cancel := context.WithTimeout(h.base, h.timeout)
	defer cancel()
	resp, err := h.eng.HostInfo(ctx)
	if err != nil {
		code := docker.ErrorCode(err)
		log.Warn("rpc failed", slog.String("error_code", code.String()), slog.Any("error", err))
		resp = &messagingv1.HostInfo{ErrorCode: code, ErrorMessage: failureMessage(code)}
	} else {
		log.Info("rpc handled", slog.String("error_code", resp.GetErrorCode().String()))
	}
	h.reply(log, m, resp)
}

func (h *requestHandlers) containersList(m *nats.Msg) {
	var req messagingv1.ListContainersRequest
	err := proto.Unmarshal(m.Data, &req)
	log := h.log.With(logging.RequestID(req.GetRequestId()), slog.String("subject", m.Subject))
	if err != nil {
		code := messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST
		log.Warn("rpc failed", slog.String("error_code", code.String()), slog.Any("error", err))
		h.reply(log, m, &messagingv1.ListContainersResponse{ErrorCode: code, ErrorMessage: failureMessage(code)})
		return
	}
	if m.Reply == "" {
		log.Warn("rpc request without reply subject")
		return
	}
	ctx, cancel := context.WithTimeout(h.base, h.timeout)
	defer cancel()
	resp, err := h.eng.ListContainers(ctx)
	if err != nil {
		code := docker.ErrorCode(err)
		log.Warn("rpc failed", slog.String("error_code", code.String()), slog.Any("error", err))
		resp = &messagingv1.ListContainersResponse{ErrorCode: code, ErrorMessage: failureMessage(code)}
	} else {
		log.Info("rpc handled", slog.String("error_code", resp.GetErrorCode().String()))
	}
	h.reply(log, m, resp)
}

func (h *requestHandlers) containerGet(m *nats.Msg) {
	var req messagingv1.GetContainerRequest
	err := proto.Unmarshal(m.Data, &req)
	log := h.log.With(logging.RequestID(req.GetRequestId()), slog.String("subject", m.Subject))
	if err != nil {
		code := messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST
		log.Warn("rpc failed", slog.String("error_code", code.String()), slog.Any("error", err))
		h.reply(log, m, &messagingv1.ContainerDetail{ErrorCode: code, ErrorMessage: failureMessage(code)})
		return
	}
	if m.Reply == "" {
		log.Warn("rpc request without reply subject")
		return
	}
	ctx, cancel := context.WithTimeout(h.base, h.timeout)
	defer cancel()
	// The id is passed untouched: the Engine validates it (spec MVP-M1-A02 D14).
	resp, err := h.eng.GetContainer(ctx, req.GetContainerId())
	if err != nil {
		code := docker.ErrorCode(err)
		attrs := []any{slog.String("error_code", code.String()), slog.Any("error", err)}
		if code != messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST { // an invalid id stays out of the log (D16)
			attrs = append(attrs, logging.ContainerID(req.GetContainerId()))
		}
		log.Warn("rpc failed", attrs...)
		resp = &messagingv1.ContainerDetail{ErrorCode: code, ErrorMessage: failureMessage(code)}
	} else {
		log.Info("rpc handled", slog.String("error_code", resp.GetErrorCode().String()),
			logging.ContainerID(req.GetContainerId()))
	}
	h.reply(log, m, resp)
}

// reply encodes resp and responds once. An encode failure sends nothing, because an empty
// payload would decode as success (R4); a Respond failure is logged, never retried (G3).
// The reply subject is noted before Respond, so the server's refusal can never beat the
// record and turn a late reply fatal (spec L1-M2-A03 G2).
func (h *requestHandlers) reply(log *slog.Logger, m *nats.Msg, resp proto.Message) {
	b, err := proto.Marshal(resp)
	if err != nil {
		log.Error("rpc reply encode failed", slog.Any("error", err))
		return
	}
	h.replies.note(m.Reply)
	if err := m.Respond(b); err != nil {
		log.Warn("rpc reply failed", slog.Any("error", err))
	}
}

// failureMessage is the fixed wire text for a failure code. It never carries err.Error(),
// which holds the daemon host and daemon text (D12); the enum is open (D-17).
func failureMessage(code messagingv1.ErrorCode) string {
	switch code {
	case messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE:
		return "docker unavailable"
	case messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_FOUND:
		return "container not found"
	case messagingv1.ErrorCode_ERROR_CODE_CONTAINER_NOT_RUNNING:
		return "container not running"
	case messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED:
		return "stream limit exceeded"
	case messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST:
		return "invalid request"
	default:
		return "request failed"
	}
}
