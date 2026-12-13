// Package logging is the shared structured-logging core for the agent and the backend
// (MVP_SCOPE.md §3.7, MVP_DESIGN.md §6.6). It builds a log/slog JSON logger whose level
// comes from LOG_LEVEL, and it offers one typed helper per standard field.
//
// Container log content never belongs in operational logs. The no-log-content-in-logs
// gate (scripts/check-log-hygiene, run by `make gates`) rejects logging calls that name
// it. As a backstop, every []byte or proto.Message attribute value is replaced with
// Redacted before it is written, whether it is passed directly or through With.
package logging

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"google.golang.org/protobuf/proto"
)

// LevelEnv is the environment key that sets the minimum operational log level.
const LevelEnv = "LOG_LEVEL"

// Redacted replaces any []byte or proto.Message attribute value in the output.
const Redacted = "[redacted]"

// The standard log field keys (MVP_SCOPE.md §3.7). KeyAgentSessionID is L1's: the agent's
// proto session_id under its log name, carried by the backend's liveness lines (L1_SCOPE.md
// §3.7, L1_DESIGN.md §6.4; spec L1-M2-B04 D11).
const (
	KeyHostID           = "host_id"
	KeyContainerID      = "container_id"
	KeyAgentID          = "agent_id"
	KeyAgentSessionID   = "agent_session_id"
	KeyRequestID        = "request_id"
	KeyRequesterID      = "requester_id"
	KeyStreamGeneration = "stream_generation"
	KeyBatchID          = "batch_id"
)

// ErrInvalidLevel is wrapped by every level-parsing failure.
var ErrInvalidLevel = errors.New("invalid log level")

// ParseLevel accepts debug, info, warn or error, case-insensitively and trimmed; an empty
// value means info. Unlike slog.Level.UnmarshalText it refuses offsets such as "WARN+2".
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("%w %q: want debug, info, warn or error", ErrInvalidLevel, s)
	}
}

// LevelFromEnv reads LevelEnv through getenv (os.Getenv in production). An unset key means info.
func LevelFromEnv(getenv func(string) string) (slog.Level, error) {
	level, err := ParseLevel(getenv(LevelEnv))
	if err != nil {
		return slog.LevelInfo, fmt.Errorf("%s: %w", LevelEnv, err)
	}
	return level, nil
}

// New returns a JSON logger writing one record per line to w at level and above.
func New(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: redactContent,
	}))
}

// redactContent keeps the key and replaces a []byte or proto.Message value, which is how
// raw log bytes and LogEntry/LogBatch messages would otherwise reach the output.
func redactContent(_ []string, a slog.Attr) slog.Attr {
	if a.Value.Kind() != slog.KindAny {
		return a
	}
	switch a.Value.Any().(type) {
	case []byte, proto.Message:
		return slog.String(a.Key, Redacted)
	}
	return a
}

// HostID is the host_id field.
func HostID(v string) slog.Attr { return slog.String(KeyHostID, v) }

// ContainerID is the container_id field.
func ContainerID(v string) slog.Attr { return slog.String(KeyContainerID, v) }

// AgentID is the agent_id field.
func AgentID(v string) slog.Attr { return slog.String(KeyAgentID, v) }

// AgentSessionID is the agent_session_id field: an AgentHeartbeat's session_id.
func AgentSessionID(v string) slog.Attr { return slog.String(KeyAgentSessionID, v) }

// RequestID is the request_id field.
func RequestID(v string) slog.Attr { return slog.String(KeyRequestID, v) }

// RequesterID is the requester_id field.
func RequesterID(v string) slog.Attr { return slog.String(KeyRequesterID, v) }

// StreamGeneration is the stream_generation field (a string on the wire).
func StreamGeneration(v string) slog.Attr { return slog.String(KeyStreamGeneration, v) }

// BatchID is the batch_id field.
func BatchID(v string) slog.Attr { return slog.String(KeyBatchID, v) }
