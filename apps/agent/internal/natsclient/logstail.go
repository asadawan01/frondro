package natsclient

import (
	"context"
	"log/slog"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// logstail.go is the rpc.logs.tail body: a bounded, one-shot, non-following Docker read of a
// container's last N lines, answered in one Core NATS reply (MVP_SCOPE.md §3.3; ARCHITECTURE.md
// §42.2 step 3). It opens no stream, takes no lease and mints no generation, so it never
// touches the registry, a publisher, a LogBatch or a StreamStatus (spec MVP-M5-A14 D9).
//
// It is the one route that does not run its Docker call on the subscription goroutine
// (spec MVP-M5-A14 D1): a serial callback would queue excess requests, or drop them past the
// pending limit, and never answer LIMIT_EXCEEDED. So the callback only decodes, takes a slot
// without blocking and hands off; a fixed pool of tailConcurrency workers, started once by
// RegisterRequests and joined by Requests.Wait, does the reads.

// tailConcurrency is the rpc.logs.tail reads in flight per agent (spec MVP-M5-A14 D1, D4). A
// request past it gets LIMIT_EXCEEDED at once. Not configuration.
const tailConcurrency = 4

// tailJob is one accepted request, holding its slot until serveTail releases it.
type tailJob struct {
	m    *nats.Msg
	log  *slog.Logger
	opts docker.TailOptions
}

// logsTail is the callback. It never blocks on Docker: the handoff waits at most for a worker
// that is sending its previous reply, and gives up when the registration ctx ends.
func (h *requestHandlers) logsTail(m *nats.Msg) {
	var req messagingv1.TailLogsRequest
	err := proto.Unmarshal(m.Data, &req)
	log := h.log.With(logging.RequestID(req.GetRequestId()), slog.String("subject", m.Subject))
	if err != nil {
		h.rejectTail(log, m, messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST, err)
		return
	}
	if m.Reply == "" {
		log.Warn("rpc request without reply subject")
		return
	}
	log = log.With(logging.RequesterID(req.GetRequesterId()))
	job := tailJob{m: m, log: log, opts: docker.TailOptions{
		// The id and until pass untouched: the Engine validates both (spec MVP-M1-A02 D14).
		ContainerID:   req.GetContainerId(),
		TailLines:     h.wireTailLines(req.GetTailLines()),
		Until:         req.GetUntilUnixNano(),
		IncludeStdout: req.GetIncludeStdout(),
		IncludeStderr: req.GetIncludeStderr(),
	}}
	select {
	case h.tailSlots <- struct{}{}:
	default:
		h.rejectTail(log, m, messagingv1.ErrorCode_ERROR_CODE_LIMIT_EXCEEDED, nil)
		return
	}
	select {
	case h.tailJobs <- job:
	case <-h.base.Done():
		<-h.tailSlots
		h.rejectTail(log, m, messagingv1.ErrorCode_ERROR_CODE_DOCKER_UNAVAILABLE, h.base.Err())
	}
}

// tailWorker serves jobs until the registration ctx ends. RegisterRequests owns it.
func (h *requestHandlers) tailWorker() {
	for {
		select {
		case j := <-h.tailJobs:
			h.serveTail(j)
		case <-h.base.Done():
			return
		}
	}
}

// serveTail runs one bounded read and answers exactly once. The slot is released before the
// reply, so a requester that has its answer can never be refused by its own finished read.
func (h *requestHandlers) serveTail(j tailJob) {
	ctx, cancel := context.WithTimeout(h.base, h.timeout)
	resp, err := h.eng.TailLogs(ctx, j.opts)
	cancel()
	<-h.tailSlots
	if err != nil {
		code := docker.ErrorCode(err)
		log := j.log
		if code != messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST { // an invalid id stays out of the log
			log = log.With(logging.ContainerID(j.opts.ContainerID))
		}
		h.rejectTail(log, j.m, code, err)
		return
	}
	n := len(resp.GetEntries()) // counted here: line content never reaches a log call
	j.log.Info("rpc handled", logging.ContainerID(j.opts.ContainerID), slog.Int("tail_lines", j.opts.TailLines),
		slog.Int("entry_count", n), slog.Bool("truncated", resp.GetTruncated()))
	h.reply(j.log, j.m, resp)
}

// rejectTail answers with the fixed text for code and no entries; never err.Error() (D12).
func (h *requestHandlers) rejectTail(log *slog.Logger, m *nats.Msg, code messagingv1.ErrorCode, cause error) {
	attrs := []any{slog.String("error_code", code.String())}
	if cause != nil {
		attrs = append(attrs, slog.Any("error", cause))
	}
	log.Warn("rpc failed", attrs...)
	h.reply(log, m, &messagingv1.TailLogsResponse{ErrorCode: code, ErrorMessage: failureMessage(code)})
}
