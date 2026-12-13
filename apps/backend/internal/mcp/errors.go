package mcp

import (
	"context"
	"errors"

	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
)

// The tool error codes, which are also the log line's outcomes, with ok, partial and
// protocol_error (spec L1-M6-B18 §6.6). codeInternal is bearer.go's internal_error.
const (
	codeInvalidArguments  = "invalid_arguments"
	codeHostNotFound      = "host_not_found"
	codeContainerNotFound = "container_not_found"
	codePrefixTooShort    = "prefix_too_short"
	codeAmbiguous         = "ambiguous_container"
	codeHostUnavailable   = "host_unavailable"
	codeBadGateway        = "bad_gateway"
	codeCanceled          = "canceled"
	codeBusy              = "busy" // the agent's pool, or MCP's per-host share of it, is full (spec L1-M6-B19 D10)
	// The REST codes for an archive that is off or holds no record, and one that cannot be read
	// (spec L1-M9-B27 D14).
	codeArchiveDisabled    = "archive_disabled"
	codeArchiveUnavailable = "archive_unavailable"
	// The REST codes for a container with no recorded metrics history, and metric stores that cannot
	// be read (spec L2-M2-B05 D9; D-218; spec L2-M2-B06 D4).
	codeMetricsDisabled    = "metrics_disabled"
	codeMetricsUnavailable = "metrics_unavailable"

	outcomeOK            = "ok"
	outcomePartial       = "partial"
	outcomeProtocolError = "protocol_error"
)

// toolError is a tool's failure. The SDK turns an ordinary returned error into isError: true with
// its text as the content, so the text is code: message. No message echoes an argument or carries
// a wrapped error's text (D14; the resources.go rule).
type toolError struct{ code, msg string }

func (e *toolError) Error() string { return e.code + ": " + e.msg }

// The fixed tool errors. A hidden host gets exactly the unregistered host's error (D14).
var (
	errInternal       = &toolError{codeInternal, "the request could not be completed"}
	errInvalidHost    = &toolError{codeInvalidArguments, "host is not a valid host id"}
	errInvalidState   = &toolError{codeInvalidArguments, "state must be one of created, running, paused, restarting, removing, exited, dead, unknown"}
	errInvalidName    = &toolError{codeInvalidArguments, "container must be 1 to 255 bytes"}
	errHostNotFound   = &toolError{codeHostNotFound, "no host you may view has that id"}
	errPrefixTooShort = &toolError{codePrefixTooShort, "no container is named that, and an id prefix needs at least 12 hex characters"}
	errBadGateway     = &toolError{codeBadGateway, "the agent's reply was not usable"}
	errCanceled       = &toolError{codeCanceled, "the request was cancelled"}
	errBusy           = &toolError{codeBusy, "the host's agent is busy with other log or stats reads; try again shortly"}

	// The log and stats tools' argument errors (spec L1-M6-B19 §6.9).
	errInvalidLines  = &toolError{codeInvalidArguments, "lines must be 1 to 5000"}
	errInvalidLimit  = &toolError{codeInvalidArguments, "limit must be 1 to 500"}
	errInvalidQuery  = &toolError{codeInvalidArguments, "query must be 1 to 256 characters"}
	errInvalidUntil  = &toolError{codeInvalidArguments, "until must be an RFC 3339 time after 1970-01-01T00:00:00Z and no later than 2262-04-11T23:47:16.854775807Z"}
	errInvalidStream = &toolError{codeInvalidArguments, "stream must be stdout or stderr"}
	errInvalidLevel  = &toolError{codeInvalidArguments, "level must be one of trace, debug, info, warn, error"}

	// The archive's errors (spec L1-M9-B27 §6.7).
	errArchiveDisabled    = &toolError{codeArchiveDisabled, "this container's logs are not archived, or the archive is off; get_container_logs and search_container_logs without before, after or since still read its newest lines from the agent"}
	errArchiveUnavailable = &toolError{codeArchiveUnavailable, "the log archive cannot be read right now; get_container_logs and search_container_logs without before, after or since still read the newest lines from the agent"}
	errArchiveBusy        = &toolError{codeBusy, "your share of the log archive's reads is in use, perhaps by an open history view in the dashboard; try again shortly"}
	errInvalidCursor      = &toolError{codeInvalidArguments, "before, after and cursor must be a cursor this server returned"}
	errCursorScope        = &toolError{codeInvalidArguments, "the cursor belongs to another container's history; call with the container it came from"}
	errInvalidSince       = &toolError{codeInvalidArguments, "since must be an RFC 3339 time after 1970-01-01T00:00:00Z and no later than 2262-04-11T23:47:16.854775807Z"}
	errInvalidRange       = &toolError{codeInvalidArguments, "since must be before until"}
	errModeConflict       = &toolError{codeInvalidArguments, "pass at most one of before and after, and do not combine before with until or after with since"}
	errInvalidContext     = &toolError{codeInvalidArguments, "lines_before and lines_after must be 1 to 200"}
	errInvalidBuckets     = &toolError{codeInvalidArguments, "buckets must be 1 to 200"}
	errInvalidSelector    = &toolError{codeInvalidArguments, "name and compose_service must be at most 255 bytes"}

	// The metrics history tool's errors (spec L2-M2-B06 §6.4).
	errInvalidPoints       = &toolError{codeInvalidArguments, "points must be 10 to 60"}
	errInvalidMetricsRange = &toolError{codeInvalidArguments, "since must be before until, and at most 366 days before it"}
	errMetricsDisabled     = &toolError{codeMetricsDisabled, "this container has no recorded metrics history on this host; get_container_stats still reads the agent's last 5 minutes of a running container"}
	errMetricsUnavailable  = &toolError{codeMetricsUnavailable, "the metrics history cannot be read right now; get_container_stats still reads the agent's last 5 minutes of a running container"}
	errMetricsBusy         = &toolError{codeBusy, "your share of the metric stores' reads is in use, perhaps by an open stats history view in the dashboard; try again shortly"}
)

// archiveFailure maps a history or store error to its tool error, first match wins (§6.7). No
// message carries the error's text, a cursor or a query (D-134).
func archiveFailure(err error) *toolError {
	switch {
	case errors.Is(err, context.Canceled):
		return errCanceled
	case errors.Is(err, history.ErrNotArchived):
		return errArchiveDisabled
	case errors.Is(err, history.ErrCursorScope):
		return errCursorScope
	case errors.Is(err, history.ErrInvalidRange):
		return errInvalidRange
	case errors.Is(err, history.ErrAuthz):
		return errInternal
	case errors.Is(err, logstore.ErrBusy):
		return errArchiveBusy
	case storeDown(err):
		return errArchiveUnavailable
	default: // logstore.ErrInvalidRequest among them
		return errInternal
	}
}

// metricsFailure maps a metricstore.Reader error to its tool error, first match wins (spec
// L2-M2-B06 D4; REST's map, statshistory.go). Range's own ErrInvalidRequest cannot be the
// caller's, whose arguments the tool has already bounded, so it is the stores' (B05 D25).
func metricsFailure(err error) *toolError {
	switch {
	case errors.Is(err, context.Canceled):
		return errCanceled
	case errors.Is(err, metricstore.ErrNotRecorded):
		return errMetricsDisabled
	case errors.Is(err, metricstore.ErrBusy):
		return errMetricsBusy
	case errors.Is(err, metricstore.ErrStateUnavailable), errors.Is(err, metricstore.ErrUnavailable),
		errors.Is(err, metricstore.ErrQueryTimeout), errors.Is(err, metricstore.ErrAuth),
		errors.Is(err, metricstore.ErrInvalidRequest), errors.Is(err, context.DeadlineExceeded):
		return errMetricsUnavailable
	default:
		return errInternal
	}
}

func storeDown(err error) bool {
	return errors.Is(err, history.ErrStateUnavailable) || errors.Is(err, logstore.ErrUnavailable) ||
		errors.Is(err, logstore.ErrQueryTimeout) || errors.Is(err, logstore.ErrAuth) || errors.Is(err, context.DeadlineExceeded)
}

// fallbackStatus says whether a log tool that the pre-🔶22 tool could answer falls back to the
// tail on err, and the archive word its reply then carries (D1): not archived, or the store down.
// A busy store never falls back (D12).
func fallbackStatus(err error) (string, bool) {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, logstore.ErrBusy):
		return "", false
	case errors.Is(err, history.ErrNotArchived):
		return archiveNotArchived, true
	case storeDown(err):
		return archiveUnavailable, true
	}
	return "", false
}

// errAuthz marks an authorizer error raised inside a fan-out worker, so the caller can fail the
// whole call (D8) and it is never mistaken for a per-host agent failure.
type errAuthz struct{ err error }

func (e *errAuthz) Error() string { return "mcp: authorization check failed" }
func (e *errAuthz) Unwrap() error { return e.err }

func isAuthz(err error) bool {
	var a *errAuthz
	return errors.As(err, &a)
}

// agentCode maps an agent error, first match wins (§6.6). It restates api's writeFailure over the
// natsclient sentinels only: api.ErrHostOffline wraps ErrHostUnavailable, and offline versus
// degraded is carried by the host's status field instead (D2). LIMIT_EXCEEDED wraps
// ErrUnexpectedReply, so busy is matched before bad_gateway (spec L1-M6-B19 D10).
func agentCode(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return codeCanceled
	case errors.Is(err, natsclient.ErrContainerNotFound):
		return codeContainerNotFound
	case errors.Is(err, natsclient.ErrHostUnavailable): // offline, docker unavailable, timeouts, the budget
		return codeHostUnavailable
	case errors.Is(err, natsclient.ErrStreamLimitExceeded):
		return codeBusy
	case errors.Is(err, natsclient.ErrUnexpectedReply), errors.Is(err, natsclient.ErrInvalidRequest):
		return codeBadGateway
	default:
		return codeInternal
	}
}
