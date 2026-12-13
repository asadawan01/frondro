// Package observability wires the backend's structured JSON logger and its metrics
// (L1_SCOPE.md §3.7) from the shared packages/logging and packages/metrics cores.
//
// It opens no socket: the backend's HTTP server mounts Metrics.Registry.Handler() at
// GET /metrics.
package observability

import (
	"fmt"
	"io"
	"log/slog"

	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// Observability is the backend's logger and metric handles.
type Observability struct {
	Logger  *slog.Logger
	Metrics *metrics.Backend
}

// New reads LOG_LEVEL through getenv and writes JSON logs to logOut. An invalid level is
// an error, so the binary fails fast.
func New(getenv func(string) string, logOut io.Writer) (*Observability, error) {
	level, err := logging.LevelFromEnv(getenv)
	if err != nil {
		return nil, fmt.Errorf("backend observability: %w", err)
	}
	return &Observability{Logger: logging.New(logOut, level), Metrics: metrics.NewBackend()}, nil
}
