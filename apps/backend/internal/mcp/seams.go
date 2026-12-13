package mcp

import (
	"context"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The consumer-side views the tools read (L1_DESIGN.md §6.1; the api/resources.go idiom). mcp
// declares them and api passes its values in, so mcp never imports api (spec L1-M6-B18 D2).

// AgentRequests is the read subset of api.AgentRequests. The binary passes the *api.OfflineGate
// it passes as Deps.Requests, so an offline host is refused before NATS (D-100). Each call is
// bounded and single-attempt, and every error comes with a nil payload. The two pooled reads
// answer a LIMIT_EXCEEDED reply with natsclient.ErrStreamLimitExceeded, which wraps
// ErrUnexpectedReply (spec L1-M6-B19 §6.1).
type AgentRequests interface {
	GetHostInfo(ctx context.Context, hostID string) (*messagingv1.HostInfo, error)
	ListContainers(ctx context.Context, hostID string) ([]*messagingv1.ContainerSummary, error)
	GetContainer(ctx context.Context, hostID, containerID string) (*messagingv1.ContainerDetail, error)
	TailLogs(ctx context.Context, hostID, containerID string, lines uint32, until time.Time) (*messagingv1.TailLogsResponse, error)
	StatsWindow(ctx context.Context, hostID, containerID string) (*messagingv1.GetStatsWindowResponse, error)
}

// HostRegistry is the consumer-side view of *hosts.Registry. Get validates the id, then resolves
// it: an invalid id wraps subjects.ErrInvalidHostID, an unregistered one hosts.ErrHostNotFound.
type HostRegistry interface {
	List(ctx context.Context) ([]hosts.Host, error)
	Get(ctx context.Context, hostID string) (hosts.Host, error)
}

// HostStatusSource is the consumer-side view of *agents.Tracker: a host's derived status, read in
// memory with no I/O.
type HostStatusSource interface {
	Status(hostID string) agents.State
}

// AgentRecords is the consumer-side view of *agents.Registry: a host's newest heartbeat record,
// false when none has been accepted since the backend started.
type AgentRecords interface {
	Get(hostID string) (agents.Liveness, bool)
}
