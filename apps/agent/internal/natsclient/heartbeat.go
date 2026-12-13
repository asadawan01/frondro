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

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// HeartbeatConfig configures NewHeartbeat.
type HeartbeatConfig struct {
	HostID, AgentID, AgentVersion string
	Interval                      time.Duration
	Metrics                       *metrics.Agent
	Connectivity                  func() messagingv1.DockerConnectivity // nil → UNSPECIFIED; MVP-M1-A02 wires the probe
	Now                           func() time.Time                      // nil → time.Now
	Logger                        *slog.Logger

	// ActiveStatsStreams reports how many stats sources the stream registry has open, for
	// AgentHeartbeat.active_stats_streams (telemetry.proto:104; MVP_SCOPE.md :234). It is a
	// registry accessor rather than a metric handle because MVP_SCOPE.md §3.7 is a closed
	// nine-name list (spec MVP-M3-A12 D4, D5). nil → 0, which is what a stack with no stats
	// pipeline should report.
	ActiveStatsStreams func() uint32

	// ArchiveCollector reports the archive collector's cap and gauges for
	// AgentHeartbeat.archive_collector (field 14; spec L1-M9-W21 D1, D21). cmd/agent binds it
	// so internal/archive never imports this package (D-148). nil, or a nil result, leaves
	// the field unset.
	ArchiveCollector func() *messagingv1.AgentHeartbeat_ArchiveCollector

	// MetricsPublisher reports the metrics publisher's resolution and counters for
	// AgentHeartbeat.metrics_publisher (field 15; spec L2-M1-A01 D8). cmd/agent binds it so
	// internal/metrics never imports this package. nil, or a nil result, leaves the field unset.
	MetricsPublisher func() *messagingv1.AgentHeartbeat_MetricsPublisher
}

// Heartbeat publishes AgentHeartbeat on subjects.AgentHeartbeat(HostID) over Core NATS
// (MVP_SCOPE.md §3.3). Heartbeats are liveness, not history (ARCHITECTURE.md §6.7): a tick
// while disconnected is skipped and never replayed, and a failed publish is not retried.
type Heartbeat struct {
	c         *Client
	cfg       HeartbeatConfig
	subject   string
	sessionID string
	log       *slog.Logger
	published bool // owned by the goroutine running Run
}

// NewHeartbeat builds the subject once and mints the process session_id.
func NewHeartbeat(c *Client, cfg HeartbeatConfig) (*Heartbeat, error) {
	if c == nil || cfg.Metrics == nil {
		return nil, errors.New("natsclient: heartbeat needs a client and metrics")
	}
	if cfg.Interval <= 0 {
		return nil, fmt.Errorf("natsclient: heartbeat interval %v must be positive", cfg.Interval)
	}
	subject, err := subjects.AgentHeartbeat(cfg.HostID)
	if err != nil {
		return nil, fmt.Errorf("natsclient: heartbeat subject: %w", err)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, fmt.Errorf("natsclient: session id: %w", err)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	sessionID := hex.EncodeToString(id[:])
	return &Heartbeat{
		c: c, cfg: cfg, subject: subject, sessionID: sessionID,
		log: log.With(slog.String("session_id", sessionID)),
	}, nil
}

// SessionID is this process's session_id: 16 random bytes as lower-case hex.
func (h *Heartbeat) SessionID() string { return h.sessionID }

// Message builds the heartbeat from the current metric values (telemetry.proto AgentHeartbeat).
func (h *Heartbeat) Message() *messagingv1.AgentHeartbeat {
	connectivity := messagingv1.DockerConnectivity_DOCKER_CONNECTIVITY_UNSPECIFIED
	if h.cfg.Connectivity != nil {
		connectivity = h.cfg.Connectivity()
	}
	m := h.cfg.Metrics
	return &messagingv1.AgentHeartbeat{
		SchemaVersion:          1,
		HostId:                 h.cfg.HostID,
		AgentId:                h.cfg.AgentID,
		AgentVersion:           h.cfg.AgentVersion,
		SessionId:              h.sessionID,
		SentAtUnixNano:         h.cfg.Now().UnixNano(),
		DockerConnectivity:     connectivity,
		ActiveLogStreams:       clampUint32(m.ActiveDockerLogStreams.Value()),
		ActiveStatsStreams:     h.activeStatsStreams(),
		LogEntriesDroppedTotal: m.LogEntriesDroppedTotal.Value(),
		QueueOverflowTotal:     m.QueueOverflowTotal.Value(),
		// Fields 12 and 13 (MVP-M3-X06 D1): the agent opens no listener, so these two
		// §3.7 metrics leave on the message the agent already pushes. They reset with
		// session_id like the totals above.
		ActiveStreamLeases:          clampUint32(m.ActiveStreamLeases.Value()),
		JetstreamPublishErrorsTotal: m.JetStreamPublishErrorsTotal.Value(),
		ArchiveCollector:            h.archiveCollector(),
		MetricsPublisher:            h.metricsPublisher(),
	}
}

// metricsPublisher reads the publisher accessor, or nil when none was wired.
func (h *Heartbeat) metricsPublisher() *messagingv1.AgentHeartbeat_MetricsPublisher {
	if h.cfg.MetricsPublisher == nil {
		return nil
	}
	return h.cfg.MetricsPublisher()
}

// archiveCollector reads the collector accessor, or nil when none was wired.
func (h *Heartbeat) archiveCollector() *messagingv1.AgentHeartbeat_ArchiveCollector {
	if h.cfg.ArchiveCollector == nil {
		return nil
	}
	return h.cfg.ArchiveCollector()
}

// activeStatsStreams reads the registry accessor, or 0 when none was wired.
func (h *Heartbeat) activeStatsStreams() uint32 {
	if h.cfg.ActiveStatsStreams == nil {
		return 0
	}
	return h.cfg.ActiveStatsStreams()
}

// Run publishes one heartbeat immediately and then one per interval until ctx is done. It
// starts no goroutine; the ticker drops missed ticks, so sends never queue.
func (h *Heartbeat) Run(ctx context.Context) error {
	h.beat()
	t := time.NewTicker(h.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if ctx.Err() != nil {
				return nil
			}
			h.beat()
		}
	}
}

func (h *Heartbeat) beat() {
	if !h.c.Connected() {
		h.log.Debug("heartbeat skipped", slog.String("reason", "not connected"))
		return
	}
	payload, err := proto.Marshal(h.Message())
	if err == nil {
		err = h.c.Publish(h.subject, payload)
	}
	if err != nil {
		h.log.Warn("heartbeat publish failed", slog.Any("error", err))
		return
	}
	if !h.published {
		h.published = true
		h.log.Info("heartbeat published")
		return
	}
	h.log.Debug("heartbeat published")
}

func clampUint32(v int64) uint32 {
	switch {
	case v <= 0:
		return 0
	case v >= math.MaxUint32:
		return math.MaxUint32
	default:
		return uint32(v)
	}
}
