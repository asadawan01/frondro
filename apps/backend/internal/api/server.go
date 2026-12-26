// Package api is the backend's HTTP surface (MVP_DESIGN.md §5). B01 serves GET /health/live,
// GET /health/ready and GET /metrics (MVP_SCOPE.md §3.4, §3.7; ARCHITECTURE.md §30) from a
// timeout-bounded server that logs every request with a request_id (spec MVP-M1-B01 D13,
// D16, D17). MVP-M1-B03 adds POST /api/v1/auth/login and /logout and puts every other /api/
// route behind the session middleware, and every host- or container-scoped route behind the
// authz guard, by construction (spec MVP-M1-B03 D1, D3, D12, D13); health and metrics stay open.
// MVP-M1-B04 serves the hosts and containers REST routes over the registry and the request client
// (spec MVP-M1-B04).
package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/api/realtime"
	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
)

// Server limits and the readiness deadline. ReadyTimeout stays well below WriteTimeout (G7).
const (
	ReadHeaderTimeout   = 5 * time.Second
	ReadTimeout         = 30 * time.Second
	WriteTimeout        = 30 * time.Second
	IdleTimeout         = 120 * time.Second
	MaxHeaderBytes      = 1 << 20
	ShutdownTimeout     = 10 * time.Second
	DefaultReadyTimeout = 3 * time.Second
	HeaderRequestID     = "X-Request-ID"
)

// Deps are the handler's collaborators; main wires each probe in from its transport's
// package (spec D14). Nil auth collaborators fail closed (spec MVP-M1-B03 D12).
type Deps struct {
	Logger                *slog.Logger
	Metrics               http.Handler // obs.Metrics.Registry.Handler()
	NATSConnected         func() bool
	JetStream, Centrifugo func(context.Context) error
	ReadyTimeout          time.Duration     // zero → DefaultReadyTimeout
	Auth                  auth.AuthProvider // nil → every /api/ request 401
	Sessions              *auth.Sessions    // nil → every /api/ request 401
	Authorizer            authz.Authorizer  // nil → every scoped row 403
	Hosts                 *hosts.Registry   // nil → host routes 500, proxy hooks 503 (L1-M1-B03 D3)
	Requests              AgentRequests     // nil → agent-backed routes 500; the binary passes an *OfflineGate (spec L1-M2-B07 D1)
	RealtimeTokens        *realtime.Minter  // nil → POST /api/v1/realtime/token 500
	// HostStatus and AgentRecords feed the six status fields of both host routes, as
	// *agents.Tracker and *agents.Registry (spec L1-M2-B06 §6.3). Either nil → both host routes 500.
	HostStatus   HostStatusSource
	AgentRecords AgentRecords
	// Users counts the user records for GET /api/v1/users/count (spec L2-M4-W17 D4, D5): main
	// passes the startup store. nil → that route 500.
	Users persistence.UserCounter
	// CentralVersion is the binary's build version, which GET /api/v1/me returns as centralVersion
	// (spec L2-M4-W19 D1, D3). "" → "dev".
	CentralVersion string
	// Demand and CentrifugoProxySecret serve POST /centrifugo/subscribe and
	// POST /centrifugo/sub_refresh: a nil manager answers 503 and an empty secret 401, both at
	// request time (spec MVP-M3-B10 D6, D7; MVP-M3-B11 §6.1).
	Demand                DemandManager
	CentrifugoProxySecret string
	// The read-only MCP endpoint (L1 🔶20; spec L1-M6-B18 D17). It reads Hosts, Requests,
	// Authorizer, HostStatus and AgentRecords above, exactly as the REST routes do. MCPTokens is
	// the token store (L1 🔶21): main opens it whether or not MCPEnabled, because L1-M7-B22's admin
	// routes read it either way (spec L1-M7-B21 D3, D20).
	MCPEnabled bool                  // false → /mcp not mounted: 404 (🔶20); the admin token list reports it as mcpEnabled (spec L1-M7-B22 D10)
	MCPTokens  persistence.MCPTokens // always set by main; nil while enabled → 401; nil → the admin token routes 500 (spec L1-M7-B22 D8)
	// History is the process's one log-history read model over its one logstore.Reader (L1 🔶22;
	// spec L1-M9-B26 D13); L1-M9-B27's MCP tools take the same instance.
	History *history.Service // nil → the four history routes 500
	// ArchiveStatus feeds the admin Archive status card's route (L1 🔶22; spec L1-M9-W21). It reads
	// Hosts and AgentRecords above too.
	ArchiveStatus *ArchiveStatusSources // nil, or a nil field → GET /api/v1/admin/archive/status 500
	// HistoryDelete starts and reads the store's delete tasks for the admin history-delete resource
	// (L1 🔶22 choice 9a; spec L1-M9-B28 D5, D12). It reads Hosts and History above too.
	HistoryDelete logstore.Deleter // nil → both admin history-delete rows 500
	// MetricsHistory is the process's one two-tier metrics reader (L1 🔶23; spec L2-M2-B05 §6.13):
	// the stats-history route, and the admin history delete's record check and probe. L2-M2-B06's
	// MCP tool takes the same instance. (Metrics above is the /metrics handler.)
	MetricsHistory *metricstore.Reader // nil → the stats-history route and both admin history-delete rows 500
	// MetricsDelete deletes a container's series on each metric tier for the admin history delete
	// (spec L2-M2-B05 D4).
	MetricsDelete metricstore.Deleter // nil → both admin history-delete rows 500
	// MetricsStatus feeds the admin Metrics status card's route (spec L2-M2-B05 D7). It reads Hosts
	// and AgentRecords above too.
	MetricsStatus *MetricsStatusSources // nil, or a nil field → GET /api/v1/admin/metrics/status 500
	// Issuer and Enrollment serve the admin host routes: the client of the issuer service, and what a remote
	// host needs to know about this server (spec L2-M5-B12 §5). Either nil → those eight routes answer 503
	// host_management_off.
	Issuer     *issuer.Client
	Enrollment *enrollment.Central
}

// NewServer returns an http.Server with every timeout and the header limit set (gosec G112).
func NewServer(h http.Handler) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: ReadHeaderTimeout,
		ReadTimeout:       ReadTimeout,
		WriteTimeout:      WriteTimeout,
		IdleTimeout:       IdleTimeout,
		MaxHeaderBytes:    MaxHeaderBytes,
	}
}
