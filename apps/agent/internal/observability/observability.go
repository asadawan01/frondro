// Package observability wires the agent's structured JSON logger and its metrics
// (MVP_SCOPE.md §3.7) from the shared packages/logging and packages/metrics cores.
//
// The agent opens no listener for metrics: it has no inbound port (MVP_SCOPE.md §6.1), and
// its values leave over Core NATS in the existing AgentHeartbeat fields.
package observability

import (
	"fmt"
	"io"
	"log/slog"

	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

// Observability is the agent's logger and metric handles.
type Observability struct {
	Logger  *slog.Logger
	Metrics *metrics.Agent
}

// New reads LOG_LEVEL through getenv and writes JSON logs to logOut. An invalid level is
// an error, so the binary fails fast.
func New(getenv func(string) string, logOut io.Writer) (*Observability, error) {
	level, err := logging.LevelFromEnv(getenv)
	if err != nil {
		return nil, fmt.Errorf("agent observability: %w", err)
	}
	return &Observability{Logger: logging.New(logOut, level), Metrics: metrics.NewAgent()}, nil
}
