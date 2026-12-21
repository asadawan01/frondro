package mcp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/logging"
)

// Config is NewHandler's input. Every collaborator is required; a nil one makes every tool call
// answer internal_error with no registry or agent call (fail closed, as api/resources.go does).
// History and MetricsHistory are optional.
type Config struct {
	Logger     *slog.Logger // nil → discard
	Hosts      HostRegistry // *hosts.Registry, joined nil-safely by api
	Requests   AgentRequests
	Authorizer authz.Authorizer
	Status     HostStatusSource             // *agents.Tracker
	Records    AgentRecords                 // *agents.Registry
	RequestID  func(context.Context) string // api.RequestIDFromContext; nil → ""
	CallBudget time.Duration                // <= 0 → DefaultCallBudget (spec L1-M6-B18 D5)
	Now        func() time.Time             // nil → time.Now; the duration_ms seam
	// BusyRetryDelay is the wait before a LIMIT_EXCEEDED read's, or a busy archive read's, one
	// retry; <= 0 → defaultBusyRetryDelay. A test seam: api does not set it (spec L1-M6-B19 D10).
	BusyRetryDelay time.Duration
	// History is the process's one history.Service (D-158); nil → the archive is off for MCP, and
	// the log tools read the tail as before 🔶22 (spec L1-M9-B27 D16). Optional, so not in ready().
	History *history.Service
	// MetricsHistory is the process's one two-tier metrics reader (api.Deps.MetricsHistory; D-219);
	// nil → get_container_stats_history answers internal_error and the other tools are unaffected.
	// Optional, so not in ready() (spec L2-M2-B06 D10). Its reads take the metric stores' per-caller
	// pool as the token owner, never MCP's per-host agent slots (D13; invariant 9).
	MetricsHistory *metricstore.Reader
}

const (
	// DefaultCallBudget bounds one tools/call, every phase of it (D5); api passes WriteTimeout - 5s.
	DefaultCallBudget   = 25 * time.Second
	maxParallelHosts    = 64       // one fan-out's slots, per call, never shared (D4)
	maxRequestBodyBytes = 64 << 10 // D18
	maxContainerArg     = 255      // D7
	serverName          = "frondro"
	serverVersion       = "1"
)

// The eleven tool names; toolName logs only these.
const (
	toolListHosts                = "list_hosts"
	toolGetHost                  = "get_host"
	toolListContainers           = "list_containers"
	toolGetContainer             = "get_container"
	toolGetContainerLogs         = "get_container_logs"
	toolSearchContainerLogs      = "search_container_logs"
	toolGetContainerStats        = "get_container_stats"
	toolGetContainerStatsHistory = "get_container_stats_history"
	toolGetLogContext            = "get_log_context"
	toolGetLogHistogram          = "get_log_histogram"
	toolSearchLogs               = "search_logs"
	toolUnknown                  = "unknown"
)

type server struct {
	log        *slog.Logger
	hosts      HostRegistry
	requests   AgentRequests
	authorizer authz.Authorizer
	status     HostStatusSource
	records    AgentRecords
	requestID  func(context.Context) string
	budget     time.Duration
	now        func() time.Time
	reads      *hostReads // MCP's per-host share of each agent's tail and window pools (D8)
	retryDelay time.Duration
	history    *history.Service    // nil: the archive is off (spec L1-M9-B27 D16)
	metrics    *metricstore.Reader // nil: get_container_stats_history fails closed (spec L2-M2-B06 D10)
}

// NewHandler returns the unauthenticated MCP handler: the go-sdk's Streamable HTTP transport,
// stateless with JSON responses (🔶20), serving eleven read-only tools. api wraps it in
// RequireBearer, so every call carries the token's user in its context (spec L1-M6-B18 §6.2).
// Store reads go through cfg.History as the token owner, on the store's own per-caller pool and
// never MCP's per-host agent slots (spec L1-M9-B27 D12).
func NewHandler(cfg Config) http.Handler {
	s := &server{log: cfg.Logger, hosts: cfg.Hosts, requests: cfg.Requests, authorizer: cfg.Authorizer,
		status: cfg.Status, records: cfg.Records, requestID: cfg.RequestID, budget: cfg.CallBudget, now: cfg.Now,
		reads: newHostReads(), retryDelay: cfg.BusyRetryDelay, history: cfg.History, metrics: cfg.MetricsHistory}
	if s.retryDelay <= 0 {
		s.retryDelay = defaultBusyRetryDelay
	}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	if s.requestID == nil {
		s.requestID = func(context.Context) string { return "" }
	}
	if s.budget <= 0 {
		s.budget = DefaultCallBudget
	}
	if s.now == nil {
		s.now = time.Now
	}

	// D3/D13 (spec L1-M7-B23): tools: {}, with no listChanged. The tool set is fixed here and the server pushes no
	// notification (scope §3.4.16), so a subscriptions/listen agrees nothing and the SDK answers it at once
	// instead of parking it behind the buffering relay (invariant 5). Logger stays nil: the SDK never logs (D10, D18).
	srv := mcpsdk.NewServer(serverImplementation(), &mcpsdk.ServerOptions{
		Capabilities: &mcpsdk.ServerCapabilities{Logging: &mcpsdk.LoggingCapabilities{}, Tools: &mcpsdk.ToolCapabilities{}}, //nolint:staticcheck // SA1019: keeps the SDK's default logging, which a non-nil Capabilities replaces (D6)
	})
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolListHosts, Title: "List hosts", Annotations: readOnly(),
		Description: "Lists the Docker hosts you may view, each with its derived status (online, degraded, " +
			"offline or unknown) and its agent's newest heartbeat. Asks no agent."}, handle(s, s.listHosts))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolGetHost, Title: "Get host", Annotations: readOnly(),
		Description: "Returns one host's status and its live Docker summary: engine version, OS, " +
			"architecture and container counts."}, handle(s, s.getHost))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolListContainers, Title: "List containers", Annotations: readOnly(),
		Description: "Lists the containers you may view on one host, or on every host you may view when " +
			"host is omitted. A host that does not answer is reported in its own entry's error field; " +
			"the other hosts are still listed. include_removed adds each host's removed containers that " +
			"still have archived logs, newest first, under removed (removedOmitted counts those that did " +
			"not fit); a host whose archive cannot be read says so in archiveError."}, handle(s, s.listContainers))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolGetContainer, Title: "Get container", Annotations: readOnly(),
		Description: "Resolves one container by exact name, full id, or an id prefix of at least 12 hex " +
			"characters, on one host or on every host you may view, and returns its details. It never " +
			"guesses: more than one match is an error listing the candidates."}, handle(s, s.getContainer))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolGetContainerLogs, Title: "Get container logs", Annotations: readOnly(),
		Description: "Returns a container's log lines, oldest first. By default it reads the newest lines from the " +
			"agent: 100, at most 5000 (lines), and olderCursor then pages back through the archive with before, " +
			"including the earlier containers of the same service or name (chain, default true), each crossing " +
			"marked by a line of kind divider. before and after take a cursor this server returned, since and until " +
			"an RFC 3339 time; before, after and since read the archive, as does until for an archived container. " +
			"Pass the same stream, level, since and until with a cursor. source (archive or tail) and archive " +
			"(archived, not_archived or unavailable) say where the lines came from; with the archive off, down or " +
			"not holding the container, the agent's newest lines are read as before and calls with before, after " +
			"or since fail. archiveHorizon is the last archived line; a line stamped exactly at the hand-off from " +
			"the agent's lines to the archive may appear twice. stream keeps only stdout or stderr. level keeps " +
			"lines at or above a minimum level, read as the dashboard reads levels, and leaves out lines with no " +
			"level. A reply is at most 64 KiB: the lines nearest the read's start are kept, omitted counts the " +
			"others, and the cursor continues exactly where the kept lines end. ANSI codes are stripped, lines over " +
			"2 KiB are cut and marked truncated, and timestamps are UTC RFC 3339. include_removed also resolves " +
			"removed containers and those only the archive knows, the newest of one name on a host first. On the " +
			"agent's tail, Docker reads the newest 5000 lines before applying until."}, handle(s, s.getContainerLogs))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolSearchContainerLogs, Title: "Search container logs", Annotations: readOnly(),
		Description: "Finds the lines that contain query, a plain substring and not a regex, in all of one " +
			"container's archived history, including its earlier containers (chain), optionally narrowed by " +
			"stream, level, since and until. The match ignores case unless case_sensitive is true. It returns the " +
			"newest matches, up to limit (50 by default, at most 500), oldest first and within 64 KiB, each with a " +
			"cursor for get_log_context; omitted counts the matches left out, olderCursor continues with before, " +
			"and the first call also gives totalMatches. Lines newer than archiveHorizon (the last few seconds) are " +
			"not yet archived. Over the archive the match is on the stored text, so a query spanning a colour code " +
			"may miss. A container that is not archived, or with the archive off or down, is searched in its newest " +
			"5000 lines from the agent, after ANSI codes are stripped; source and archive say which. include_removed " +
			"also resolves removed containers."}, handle(s, s.searchContainerLogs))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolGetContainerStats, Title: "Get container stats", Annotations: readOnly(),
		Description: "Summarises a container's recent stats window, about the last 5 minutes. It gives the " +
			"latest, minimum, average and maximum of CPU % (of one CPU), memory used, memory % and the network " +
			"receive and transmit rates, with the window's first and last time. include_samples adds up to 60 " +
			"evenly spaced samples. A container the agent does not sample gets sampled false and a note, not " +
			"an error. For anything older than about 5 minutes, use get_container_stats_history."}, handle(s, s.getContainerStats))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolGetContainerStatsHistory, Title: "Get container stats history", Annotations: readOnly(),
		Description: "Summarises a container's recorded CPU, memory and network history from since to until (RFC 3339; " +
			"until defaults to now and may be at most 366 days after since), read from the metric stores, never from " +
			"the agent. It gives the minimum, average, maximum and latest of CPU % (of one CPU), memory used and the " +
			"network receive and transmit rates, the newest memory limit and online CPU count, and up to points evenly " +
			"spaced points (10 to 60, default 30), oldest first. Each point is the average over the step that ends at " +
			"its time, with CPU's and memory's peak beside it; null is no data. min, avg and latest are over the " +
			"points' values, and max is the highest peak (for the network rates, the highest point). The step is " +
			"rounded up to a clean value (2 seconds to 1 day, then whole days), so fewer points than asked may come " +
			"back: 7 days gives 28 points at the default, and 30 days gives 30 at the default and 60 at 60. History " +
			"trails real time by about 30 seconds: the newest point ends at or before until and at least 30 seconds " +
			"before now, a step still in progress is not included, and a range with no settled point returns a note " +
			"instead of points. segments say which store tier served each part (raw, or rollup for older data) and " +
			"whether it could be read; coverage is the share of points with any data. By default (chain, default true) " +
			"the history also covers the earlier containers of the same compose service or name, each read by its own " +
			"id: containers lists them newest first with the time each began, startReason says why the chain stops " +
			"when it stops inside the range (container-start, ambiguous-predecessor with candidates, or chain-limit " +
			"after 32 containers), and a segment is unavailable where one container's data could not be read. " +
			"chain=false reads only this container. To read a container whose host " +
			"is offline, or one that was removed, pass host and its full 64-character id: the agent is then not " +
			"asked. For the current values and the last 5 minutes at full detail, use get_container_stats. " +
			"metrics_disabled means the container has no recorded history."},
		handle(s, s.getContainerStatsHistory))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolGetLogContext, Title: "Get log context", Annotations: readOnly(),
		Description: "Returns the archived lines around a position in one container's history: lines_before older " +
			"and lines_after newer (10 each by default, at most 200), oldest first and within 64 KiB. cursor is any " +
			"cursor these tools returned: a match's, a page's olderCursor or newerCursor, or the hand-off cursor. " +
			"anchor is the index of the cursor's own line, or -1. Lines of an earlier container are not crossed " +
			"into: a divider line and a cursor mark the edge. Archive only: with the archive off or down it fails, " +
			"and get_container_logs still reads the agent's newest lines."}, handle(s, s.getLogContext))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolGetLogHistogram, Title: "Get log histogram", Annotations: readOnly(),
		Description: "Counts one container's archived lines per time bucket and stream, across its earlier " +
			"containers (chain), optionally only those containing query and narrowed by stream, level, since and " +
			"until; buckets is 1 to 200, 100 by default, and total is the sum. With no since it starts at the " +
			"first archived line. Archive only: with the archive off or down it fails."}, handle(s, s.getLogHistogram))
	mcpsdk.AddTool(srv, &mcpsdk.Tool{Name: toolSearchLogs, Title: "Search logs", Annotations: readOnly(),
		Description: "Finds query, a plain substring, in the archived logs of many containers at once: only " +
			"archived containers are searched, the most recently active first and at most 25, each on its own and " +
			"without its earlier containers. Narrow it with host, name or compose_service; include_removed adds " +
			"removed containers. Matches are grouped per container, newest kept, limit (50 by default, at most " +
			"500) shared among the containers, each match with a cursor; continue one container with " +
			"search_container_logs and its olderCursor. containersNotSearched counts those past 25, the limit or " +
			"the time budget. Archive only: with the archive off or down it fails."}, handle(s, s.searchLogs))
	srv.AddReceivingMiddleware(s.instrument)

	return mcpsdk.NewStreamableHTTPHandler(func(*http.Request) *mcpsdk.Server { return srv },
		&mcpsdk.StreamableHTTPOptions{Stateless: true, JSONResponse: true,
			MaxRequestBodyBytes: maxRequestBodyBytes, PropagateRequestCancellation: true})
}

// readOnly is every tool's annotation set: the tools only read, and only this deployment's hosts.
func readOnly() *mcpsdk.ToolAnnotations {
	destructive, openWorld := false, false
	return &mcpsdk.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, DestructiveHint: &destructive, OpenWorldHint: &openWorld}
}

// ready reports whether every collaborator is set; a tool call fails closed otherwise.
func (s *server) ready() bool {
	return s.hosts != nil && s.requests != nil && s.authorizer != nil && s.status != nil && s.records != nil
}

// toolFunc is a tool body. It returns its view, whether any host or store segment failed (outcome
// partial), or a *toolError; anything else is reported as internal_error.
type toolFunc[In any] func(ctx context.Context, user auth.User, rec *callRecord, in In) (out any, partial bool, err error)

// handle adapts a tool body to the SDK: it fails closed on a nil collaborator, reads the user
// RequireBearer set, and records the outcome for the call's log line.
func handle[In any](s *server, fn toolFunc[In]) mcpsdk.ToolHandlerFor[In, any] {
	return func(ctx context.Context, _ *mcpsdk.CallToolRequest, in In) (*mcpsdk.CallToolResult, any, error) {
		rec := recordFrom(ctx)
		if !s.ready() {
			rec.outcome = codeInternal
			return nil, nil, errInternal
		}
		user, _ := auth.UserFromContext(ctx)
		out, partial, err := fn(ctx, user, rec, in)
		if err != nil {
			var te *toolError
			if !errors.As(err, &te) {
				te = errInternal
			}
			rec.outcome = te.code
			return nil, nil, te
		}
		rec.outcome = outcomeOK
		if partial {
			rec.outcome = outcomePartial
		}
		return nil, out, nil
	}
}

// callRecord is what a tool resolved, for the log line. Only the handler goroutine sets it, never
// a fan-out worker, so it needs no lock.
type callRecord struct{ hostID, containerID, outcome string }

type recordKey struct{}

func withRecord(ctx context.Context, rec *callRecord) context.Context {
	return context.WithValue(ctx, recordKey{}, rec)
}

// recordFrom returns the call's record, or a throwaway one outside instrument.
func recordFrom(ctx context.Context) *callRecord {
	if rec, ok := ctx.Value(recordKey{}).(*callRecord); ok {
		return rec
	}
	return &callRecord{}
}

// instrument is the receiving middleware for tools/call: it bounds the call by the budget, which
// is also the handler's only guaranteed cancellation (D5; §7 F12), and writes the call's one log
// line, including for a call the SDK rejects before any handler runs (D10).
func (s *server) instrument(next mcpsdk.MethodHandler) mcpsdk.MethodHandler {
	return func(ctx context.Context, method string, req mcpsdk.Request) (mcpsdk.Result, error) {
		if method != "tools/call" {
			return next(ctx, method, req)
		}
		start, rec := s.now(), &callRecord{}
		cctx, cancel := context.WithTimeout(withRecord(ctx, rec), s.budget)
		defer cancel()
		res, err := next(cctx, method, req)
		s.logCall(ctx, toolName(req), rec, res, err, s.now().Sub(start))
		return res, err
	}
}

// toolName is the called tool's name when it is one of the eleven, else unknown: a client-chosen
// string is never logged.
func toolName(req mcpsdk.Request) string {
	if req == nil {
		return toolUnknown
	}
	if p, ok := req.GetParams().(*mcpsdk.CallToolParamsRaw); ok && p != nil {
		switch p.Name {
		case toolListHosts, toolGetHost, toolListContainers, toolGetContainer,
			toolGetContainerLogs, toolSearchContainerLogs, toolGetContainerStats, toolGetContainerStatsHistory,
			toolGetLogContext, toolGetLogHistogram, toolSearchLogs:
			return p.Name
		}
	}
	return toolUnknown
}

// logCall writes "mcp tool call" with the request id, the tool, only the resolved host and
// container ids, the outcome and the duration. It never logs an error, an argument, a result or
// the user: registry and subject errors quote their input (D10).
func (s *server) logCall(ctx context.Context, tool string, rec *callRecord, res mcpsdk.Result, err error, d time.Duration) {
	outcome := rec.outcome
	if outcome == "" {
		r, ok := res.(*mcpsdk.CallToolResult)
		switch {
		case err != nil:
			outcome = outcomeProtocolError
		case ok && r != nil && r.IsError: // the SDK refused the arguments before the handler ran
			outcome = codeInvalidArguments
		default:
			outcome = codeInternal
		}
	}
	level := slog.LevelInfo
	if outcome == codeInternal {
		level = slog.LevelError
	}
	attrs := []slog.Attr{logging.RequestID(s.requestID(ctx)), slog.String("tool", tool)}
	if rec.hostID != "" {
		attrs = append(attrs, logging.HostID(rec.hostID))
	}
	if rec.containerID != "" {
		attrs = append(attrs, logging.ContainerID(rec.containerID))
	}
	attrs = append(attrs, slog.String("outcome", outcome), slog.Int64("duration_ms", d.Milliseconds()))
	s.log.LogAttrs(ctx, level, "mcp tool call", attrs...)
}
