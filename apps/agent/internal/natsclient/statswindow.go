package natsclient

import (
	"log/slog"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	"github.com/asadawan01/frondro/apps/agent/internal/sampler"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// statswindow.go is the rpc.stats.window body: a copy of one container's in-memory stats window
// from the always-on sampler, answered in one bounded Core NATS reply (L1_SCOPE.md §3.3.5;
// ARCHITECTURE.md §6.2). It opens no stream, takes no lease and mints no generation, so it never
// touches the registry, a publisher or Docker (spec L1-M5-A05 §1; invariant 6).
//
// Like rpc.logs.tail it is pooled rather than serial, because a serial callback can never answer
// LIMIT_EXCEEDED (spec L1-M5-A05 D4). The pool is its own: a tail burst never refuses a window
// read, nor the reverse. Order (D17): decode → reply-subject check → id check → slot → handoff;
// the worker reads, cuts, releases its slot, logs counts and replies.

// windowConcurrency is the rpc.stats.window reads in flight per agent (scope §3.3.5; D4). A
// request past it gets LIMIT_EXCEEDED at once. Not configuration.
const windowConcurrency = 4

// The reply bound (D7). The count bound is sampler.WindowMaxSamples, one source of truth.
const (
	windowMaxReplyBytes = 768 << 10 // encoded GetStatsWindowResponse ceiling, under max_payload 1 MiB
	windowReplyReserve  = 16        // kept back for truncated (2 bytes on the wire)
	windowSamplesField  = 3         // GetStatsWindowResponse.samples
)

// windowJob is one accepted request, holding its slot until serveWindow releases it.
type windowJob struct {
	m           *nats.Msg
	log         *slog.Logger
	containerID string
}

// statsWindow is the callback. It never blocks on a read: the handoff waits at most for a worker
// that is sending its previous reply, and gives up when the registration ctx ends.
func (h *requestHandlers) statsWindow(m *nats.Msg) {
	var req messagingv1.GetStatsWindowRequest
	err := proto.Unmarshal(m.Data, &req)
	log := h.log.With(logging.RequestID(req.GetRequestId()), slog.String("subject", m.Subject))
	if err != nil {
		h.rejectWindow(log, m, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, err)
		return
	}
	if m.Reply == "" {
		log.Warn("rpc request without reply subject")
		return
	}
	log = log.With(logging.RequesterID(req.GetRequesterId()))
	id := req.GetContainerId()
	if err := docker.ValidateContainerID(id); err != nil { // the error never echoes the id (D8)
		h.rejectWindow(log, m, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, err)
		return
	}
	select {
	case h.windowSlots <- struct{}{}:
	default:
		h.rejectWindow(log, m, messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED, nil)
		return
	}
	select {
	case h.windowJobs <- windowJob{m: m, log: log, containerID: id}:
	case <-h.base.Done():
		<-h.windowSlots
		h.rejectWindow(log, m, messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE, h.base.Err()) // D15
	}
}

// windowWorker serves jobs until the registration ctx ends. RegisterRequests owns it.
func (h *requestHandlers) windowWorker() {
	for {
		select {
		case j := <-h.windowJobs:
			h.serveWindow(j)
		case <-h.base.Done():
			return
		}
	}
}

// serveWindow reads, cuts and answers exactly once. A nil source is an empty window (D6). The
// slot is released before the reply, so a requester that has its answer can never be refused
// by its own finished read.
func (h *requestHandlers) serveWindow(j windowJob) {
	var samples []*messagingv1.ContainerStats
	if h.window != nil {
		samples = h.window.Window(j.containerID)
	}
	kept, truncated := cutWindow(samples, sampler.WindowMaxSamples, windowMaxReplyBytes-windowReplyReserve)
	<-h.windowSlots
	j.log.Info("rpc handled", logging.ContainerID(j.containerID),
		slog.Int("sample_count", len(kept)), slog.Bool("truncated", truncated))
	h.reply(j.log, j.m, &messagingv1.GetStatsWindowResponse{Samples: kept, Truncated: truncated})
}

// rejectWindow answers with the fixed text for code and no samples; never err.Error() (D12).
func (h *requestHandlers) rejectWindow(log *slog.Logger, m *nats.Msg, code messagingv1.ErrorCode, cause error) {
	attrs := []any{slog.String("error_code", code.String())}
	if cause != nil {
		attrs = append(attrs, slog.Any("error", cause))
	}
	log.Warn("rpc failed", attrs...)
	h.reply(log, m, &messagingv1.GetStatsWindowResponse{ErrorCode: code, ErrorMessage: failureMessage(code)})
}

// cutWindow keeps the newest samples fitting maxCount and maxBytes (summed per-sample wire
// cost), oldest first, and reports whether any were dropped. It never mutates a sample (D-128).
func cutWindow(samples []*messagingv1.ContainerStats, maxCount, maxBytes int) ([]*messagingv1.ContainerStats, bool) {
	i, size := len(samples), 0
	for i > 0 && len(samples)-i < maxCount {
		cost := protowire.SizeTag(windowSamplesField) + protowire.SizeBytes(proto.Size(samples[i-1]))
		if size+cost > maxBytes {
			break
		}
		size += cost
		i--
	}
	return samples[i:], i > 0
}
