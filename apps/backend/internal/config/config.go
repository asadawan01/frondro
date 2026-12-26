// Package config loads the backend's configuration from the environment (MVP_SCOPE.md §3.4,
// §3.6; MVP_DESIGN.md §6.5). It parses only the keys the backend consumes today; each later
// task adds its own §5.1 keys where they are used (spec MVP-M1-B01 D5).
//
// Every key is documented in .env.example. The NATS and session secrets are env-only, required and
// never defaulted (MVP_SCOPE.md §3.6); the log store's password is a file named by
// LOGSTORE_PASSWORD_FILE, which logstore.FromEnv reads, not this package (spec L1-M9-B26 D15), and
// its delete key a file named by LOGSTORE_DELETE_KEY_FILE, which logstore.NewDeleter reads (spec
// L1-M9-B28 D5).
// Config implements slog.LogValuer so no secret reaches a log.
//
// L1 transport validation lives here, the backend's config half of invariant 10 (L1_DESIGN.md
// §2; specs L1-M1-B01 and L1-M1-X04 D3, which restate the agent's rules): NATS_URL is required
// and carries no userinfo; any nats:// entry is refused; a tls:// URL requires a readable PEM
// NATS_TLS_CA; NATS_CREDS_FILE is required and must be a readable regular file. No NATS URL is
// ever echoed with userinfo.
package config

import (
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/packages/logging"
)

// Environment keys the backend reads.
const (
	EnvHTTPAddr          = "BACKEND_HTTP_ADDR"
	EnvNATSURL           = "NATS_URL"
	EnvNATSCredsFile     = "NATS_CREDS_FILE" //nolint:gosec // G101: an env key name, not a credential
	EnvNATSTLSCert       = "NATS_TLS_CERT"
	EnvNATSTLSKey        = "NATS_TLS_KEY"
	EnvNATSTLSCA         = "NATS_TLS_CA"
	EnvNATSTLSServerName = "NATS_TLS_SERVER_NAME" // unset = each NATS_URL entry's own host (spec L1-M1-B01 D1)
	EnvCentrifugoAPIURL  = "CENTRIFUGO_API_URL"
	EnvCentrifugoAPIKey  = "CENTRIFUGO_API_KEY"  //nolint:gosec // G101: an env key name, not a credential
	EnvSessionSigningKey = "SESSION_SIGNING_KEY" //nolint:gosec // G101: an env key name, not a credential

	// EnvCentrifugoTokenSecret is the HMAC key the backend signs Centrifugo connection tokens
	// with; Centrifugo verifies with the same value as CENTRIFUGO_CLIENT_TOKEN_HMAC_SECRET_KEY
	// (spec MVP-M2-B08 D6). Same HS256 primitive as the session key, so the same 32-byte floor.
	EnvCentrifugoTokenSecret = "CENTRIFUGO_TOKEN_SECRET" //nolint:gosec // G101: an env key name, not a credential

	// EnvCentrifugoProxySecret is the shared secret Centrifugo attaches to every channel-proxy
	// request as the X-Obs-Proxy-Secret header, and the only thing that authenticates the caller
	// of POST /centrifugo/subscribe: the hook body carries no credential and no client header is
	// forwarded (spec MVP-M3-B10 D7). Centrifugo receives the same value as
	// CENTRIFUGO_VAR_PROXY_SECRET. Required and never defaulted — a backend with no secret must
	// refuse every hook, not trust the caller.
	EnvCentrifugoProxySecret = "CENTRIFUGO_PROXY_SECRET" //nolint:gosec // G101: an env key name, not a credential

	// MinCentrifugoProxySecretLen is the floor on that secret, mirroring SESSION_SIGNING_KEY's.
	MinCentrifugoProxySecretLen = 32

	// NATS_URL has no default since L1-M1-B01 (D2): a nats:// default is how an unconfigured
	// backend lands on plaintext.
	DefaultHTTPAddr         = "127.0.0.1:8080"
	DefaultCentrifugoAPIURL = "http://127.0.0.1:8000/api"
	MinSigningKeyBytes      = 32
)

// The backend-to-agent Core NATS request bound (spec MVP-M1-B02 D2). The floor stays above the
// agent's 3 s Docker bound plus margin; the ceiling keeps a 503 well inside the HTTP write timeout.
// It is also the offline gate's probe interval: at most one rpc.host_info probe per offline host
// per timeout (spec L1-M2-B07 D3).
const (
	EnvNATSRequestTimeout     = "BACKEND_NATS_REQUEST_TIMEOUT"
	DefaultNATSRequestTimeout = 5 * time.Second
	MinNATSRequestTimeout     = 4 * time.Second
	MaxNATSRequestTimeout     = 20 * time.Second
)

// The two JetStream consumer bounds (spec MVP-M2-B05 D1, D2). They are the backend half of
// MVP_DESIGN.md §2 invariant 5: MaxAckPending bounds unacknowledged messages in flight
// server-side, PullMaxMessages bounds the client-side pull buffer. A client buffer larger
// than the server bound is unreachable by construction, so Load cross-checks the pair.
const (
	EnvJetStreamMaxAckPending   = "BACKEND_JETSTREAM_MAX_ACK_PENDING"
	EnvJetStreamPullMaxMessages = "BACKEND_JETSTREAM_PULL_MAX_MESSAGES"

	DefaultJetStreamMaxAckPending = 512
	MinJetStreamMaxAckPending     = 1
	MaxJetStreamMaxAckPending     = 10000

	DefaultJetStreamPullMaxMessages = 128
	MinJetStreamPullMaxMessages     = 1
)

// The host lanes and poison bounds (L1_SCOPE.md §5.1 :376-378; spec L1-M2-B09 §6.6, D18). Each
// JetStream durable and the stats subscription hand admitted messages to HOST_LANES bounded
// lanes chosen by hash(host_id) (invariant 9; spec L1-M2-B10 D12). On a durable, a retryable
// failure or a full lane is redelivered after NAK_DELAY, and the delivery that reaches
// MAX_DELIVER is terminated and counted; on stats, a full lane drops the sample and counts it as
// stats_shed. The ranges are checked here only; the consumers require a value and restate no
// default. There is no cross-key check: a durable lane's depth is derived from MAX_ACK_PENDING /
// HOST_LANES and never configured (D4), and a stats lane's is a constant 8 (B10 D4).
const (
	EnvHostLanes     = "BACKEND_HOST_LANES"
	DefaultHostLanes = 8
	MinHostLanes     = 1
	MaxHostLanes     = 64

	EnvJetStreamMaxDeliver     = "BACKEND_JETSTREAM_MAX_DELIVER"
	DefaultJetStreamMaxDeliver = 20
	MinJetStreamMaxDeliver     = 2
	MaxJetStreamMaxDeliver     = 1000

	EnvJetStreamNakDelay     = "BACKEND_JETSTREAM_NAK_DELAY"
	DefaultJetStreamNakDelay = 2 * time.Second
	MinJetStreamNakDelay     = 100 * time.Millisecond
	MaxJetStreamNakDelay     = 60 * time.Second
)

// The two duplicate-guard bounds (spec MVP-M2-B06 D13), recording 🔶2: "10,000 entries /
// 5-minute window, both configurable. Bounded by count, not by time alone." Since L1-M2-B11 the
// count is per host, per store: every verified host gets its own partition of each dedupe store,
// each bounded by it (L1_SCOPE.md §5.1 :379; spec L1-M2-B11 D2, D6) — the invariant 5 and 9 bound
// on them. No JETSTREAM infix: the guard is application-level and MVP-M3-B13 reuses the same two
// keys for the events consumer. The window floor equals the 30s JetStream AckWait so a first
// redelivery always lands inside it; the ceiling exceeds OBS_LOGS' 10m max_age so full-replay
// coverage is expressible.
const (
	EnvDedupeMaxEntries = "BACKEND_DEDUPE_MAX_ENTRIES"
	EnvDedupeWindow     = "BACKEND_DEDUPE_WINDOW"

	DefaultDedupeMaxEntries = 10000
	MinDedupeMaxEntries     = 1
	MaxDedupeMaxEntries     = 1000000

	DefaultDedupeWindow = 5 * time.Minute
	MinDedupeWindow     = 30 * time.Second
	MaxDedupeWindow     = 60 * time.Minute
)

// The demand manager's three lease keys (spec MVP-M3-B09 D4, D5). STREAM_LEASE_DEFAULT is
// validated into the agent's own wire window, byte-identical to MinWireLease/MaxWireLease in
// apps/agent/internal/natsclient/streamcontrol.go — restated rather than imported, because the
// backend cannot import an agent package — so the agent's silent clamp is unreachable from
// here and a misconfiguration fails loudly instead. The renew ceiling sits below that lease
// floor, so a renewal always lands inside the shortest lease the agent can grant, and Load
// cross-checks 2 x renew <= lease so one failed renewal never costs the lease. The entry TTL
// is the demand map's own invariant-5 bound: its floor exceeds twice the measured 54.033s
// Centrifugo refresh interval and its default exceeds the ~112s transport-failure gap
// (docs/centrifugo-proxy-findings.md), so no configurable value can flap a stream on one
// missed sub_refresh.
const (
	EnvStreamRenewInterval = "STREAM_RENEW_INTERVAL"
	EnvStreamLeaseDefault  = "STREAM_LEASE_DEFAULT"
	EnvDemandEntryTTL      = "BACKEND_DEMAND_ENTRY_TTL"

	DefaultStreamRenewInterval = 20 * time.Second
	MinStreamRenewInterval     = 5 * time.Second
	MaxStreamRenewInterval     = 25 * time.Second

	DefaultStreamLeaseDefault = 45 * time.Second
	MinStreamLeaseDefault     = 30 * time.Second
	MaxStreamLeaseDefault     = 60 * time.Second

	DefaultDemandEntryTTL = 150 * time.Second
	MinDemandEntryTTL     = 120 * time.Second
	MaxDemandEntryTTL     = 600 * time.Second
)

// The demand caps (L1_SCOPE.md §5.1 :382-383; spec L1-M2-B11 D1, D11, D12). The global cap bounds
// the whole demand map (invariant 5) and is deliberately one cross-host budget; the per-host cap
// under it stops one host's viewers taking every slot (invariant 9). Load rejects a per-host cap
// above the global one after defaults apply, so an unset per-host key with a global below 256
// fails loudly. The demand manager requires both and restates no default.
const (
	EnvDemandMaxEntries        = "BACKEND_DEMAND_MAX_ENTRIES"
	EnvDemandMaxEntriesPerHost = "BACKEND_DEMAND_MAX_ENTRIES_PER_HOST"

	DefaultDemandMaxEntries = 1024
	MinDemandMaxEntries     = 16
	MaxDemandMaxEntries     = 65536

	DefaultDemandMaxEntriesPerHost = 256
	MinDemandMaxEntriesPerHost     = 1
)

// The inventory reconcile interval (spec MVP-M3-B13 D8, D12). Lifecycle events are not the sole
// source of truth for current Docker state (ARCHITECTURE.md:1615, §5.4), so the backend refreshes
// each registered host through ListContainers on startup and on this interval. It is the only new
// key this task adds: the JetStream bounds and the dedupe bounds above are shared by both
// consumers rather than duplicated with an events-specific infix. The floor keeps a sweep of
// bounded RPCs from becoming a request flood; the ceiling keeps a missed event from going unseen
// for an hour.
const (
	EnvEventsReconcileInterval = "BACKEND_EVENTS_RECONCILE_INTERVAL"

	DefaultEventsReconcileInterval = 5 * time.Minute
	MinEventsReconcileInterval     = 1 * time.Minute
	MaxEventsReconcileInterval     = 60 * time.Minute
)

// The host registry reload interval (L1_SCOPE.md §5.1 :389; spec L1-M3-B14 D15). The backend
// re-reads BACKEND_PERSISTENCE_FILE this often and applies a changed, valid host list with no
// restart; users are not reloaded. No cross-key check: the reload is independent of every lease
// and consumer bound.
const (
	EnvRegistryReloadInterval = "BACKEND_REGISTRY_RELOAD_INTERVAL"

	DefaultRegistryReloadInterval = 5 * time.Second
	MinRegistryReloadInterval     = 1 * time.Second
	MaxRegistryReloadInterval     = 60 * time.Second
)

// The per-host fan-out bound (L1_SCOPE.md §5.1 :385; spec L1-M2-B08 D5, D16). It sizes the demand
// renewal pass and, separately, the inventory reconcile sweep: each loop has its own pool of this
// many slots, so neither can take the other's (invariant 9). demand and natsclient restate the
// default for a zero value; the range is checked here only.
const (
	EnvFanoutConcurrency = "BACKEND_FANOUT_CONCURRENCY"

	DefaultFanoutConcurrency = 8
	MinFanoutConcurrency     = 1
	MaxFanoutConcurrency     = 64
)

// The host status keys (L1_SCOPE.md §5.1 :350-351, :386-388; spec L1-M2-B05 §6.4). The backend
// reads the agents' shared AGENT_HEARTBEAT_INTERVAL only to check that stale is above it: its
// default and validity (any positive duration) are restated from apps/agent/internal/config,
// which the backend cannot import (D1). Stale and offline take any positive duration that
// satisfies the scope relations, so they have no Min/Max (D11); Load cross-checks
// interval < stale < offline. CLOCK_SKEW_WARN is scope's 500ms-60s.
const (
	EnvAgentHeartbeatInterval = "AGENT_HEARTBEAT_INTERVAL"
	EnvHostStaleAfter         = "BACKEND_HOST_STALE_AFTER"
	EnvHostOfflineAfter       = "BACKEND_HOST_OFFLINE_AFTER"
	EnvClockSkewWarn          = "BACKEND_CLOCK_SKEW_WARN"

	DefaultAgentHeartbeatInterval = 10 * time.Second
	DefaultHostStaleAfter         = 25 * time.Second
	DefaultHostOfflineAfter       = 35 * time.Second

	DefaultClockSkewWarn = 2 * time.Second
	MinClockSkewWarn     = 500 * time.Millisecond
	MaxClockSkewWarn     = 60 * time.Second
)

// The MCP read-access keys (L1_SCOPE.md §5.1 :439-440; 🔶20, 🔶21; spec L1-M6-B16 §6.1; spec
// L1-M7-B21 §6.4). MCP_ENABLED (🔶20) is off by default and serves POST /mcp when on. MCP tokens
// have no key and no TTL since 🔶21; their store is BACKEND_MCP_TOKEN_FILE, required with no
// default and opened whether or not MCP is enabled (D3, D24).
const (
	EnvMCPEnabled   = "MCP_ENABLED"
	EnvMCPTokenFile = "BACKEND_MCP_TOKEN_FILE" //nolint:gosec // G101: an env key name, not a credential
)

// The issuer service (L2_SCOPE.md §3.4.4; spec L2-M5-B11 §6.8). ISSUER_URL unset turns host management off and
// nothing else; the secret file is then not read. Set, a fault in either stops the start, but the issuer itself
// is never contacted here: every other feature works without it.
const (
	EnvIssuerURL        = "ISSUER_URL"
	EnvIssuerSecretFile = "ISSUER_SHARED_SECRET_FILE" //nolint:gosec // G101: an env key name, not a credential
)

// The enrollment listener (L2_SCOPE.md §3.1.5; spec L2-M5-B12 §6.6): the port on which new hosts exchange their
// token. Its keys are read only when ISSUER_URL is set, and a fault in any of them then stops the start (D11). The
// package enrollment owns the keys that describe this server to a host; NATS_TLS_CA, AGENT_HEARTBEAT_INTERVAL and
// LOG_LEVEL are reused.
const (
	EnvEnrollmentAddr     = "ENROLLMENT_ADDR"
	DefaultEnrollmentAddr = ":8443"
	// EnvEnrollmentInstallDir names the directory with what new hosts download (spec L2-M5-I09 §6.7). It is not
	// checked at start: the first `make up` fills it later. Empty, the listener has no files to offer.
	EnvEnrollmentInstallDir = "ENROLLMENT_INSTALL_DIR"
)

// Sentinel errors, each wrapped by the matching Load failure. No error carries a secret value.
var (
	ErrInvalidHTTPAddr    = errors.New("config: invalid BACKEND_HTTP_ADDR")
	ErrInvalidNATSURL     = errors.New("config: invalid NATS_URL")
	ErrMissingCredentials = errors.New("config: NATS_CREDS_FILE is required")
	ErrIncompleteTLS      = errors.New("config: NATS_TLS_CERT and NATS_TLS_KEY must be set together")

	// The L1 transport contract, names and texts byte-identical to the agent's (spec L1-M1-B01
	// §6.1, D1-D3; spec L1-M1-X04 D3, D7).
	ErrMissingNATSURL      = errors.New("config: NATS_URL is required")
	ErrNATSURLUserinfo     = errors.New("config: NATS_URL must not carry userinfo; credentials belong in NATS_CREDS_FILE")
	ErrPlaintextURL        = errors.New("config: nats:// is refused (invariant 10); use tls:// for every NATS_URL entry")
	ErrMissingTLSCA        = errors.New("config: a tls:// NATS_URL requires NATS_TLS_CA")
	ErrUnreadableTLSCA     = errors.New("config: NATS_TLS_CA is not a readable PEM certificate file")
	ErrUnreadableCredsFile = errors.New("config: NATS_CREDS_FILE is not a readable regular file")

	ErrInvalidCentrifugoURL    = errors.New("config: invalid CENTRIFUGO_API_URL")
	ErrMissingCentrifugoAPIKey = errors.New("config: CENTRIFUGO_API_KEY is required")
	ErrInvalidSigningKey       = errors.New("config: SESSION_SIGNING_KEY must be at least 32 bytes")
	// CENTRIFUGO_TOKEN_SECRET splits into two sentinels: unset says "set it", too short says the
	// value cannot carry HS256 (spec MVP-M2-B08 D6).
	ErrMissingCentrifugoTokenSecret = errors.New("config: CENTRIFUGO_TOKEN_SECRET is required")
	ErrWeakCentrifugoTokenSecret    = errors.New("config: CENTRIFUGO_TOKEN_SECRET must be at least 32 bytes")
	// CENTRIFUGO_PROXY_SECRET splits the same two ways (spec MVP-M3-B10 D7); neither message
	// carries the value.
	ErrMissingCentrifugoProxySecret = errors.New("config: CENTRIFUGO_PROXY_SECRET is required")
	ErrShortCentrifugoProxySecret   = errors.New("config: CENTRIFUGO_PROXY_SECRET must be at least 32 bytes")
	ErrInvalidNATSRequestTimeout    = errors.New("config: BACKEND_NATS_REQUEST_TIMEOUT must be a duration from 4s to 20s")
	ErrMissingPersistenceFile       = errors.New("config: BACKEND_PERSISTENCE_FILE is required")

	ErrInvalidJetStreamMaxAckPending   = errors.New("config: BACKEND_JETSTREAM_MAX_ACK_PENDING must be an integer from 1 to 10000")
	ErrInvalidJetStreamPullMaxMessages = errors.New("config: BACKEND_JETSTREAM_PULL_MAX_MESSAGES must be an integer from 1 to BACKEND_JETSTREAM_MAX_ACK_PENDING")

	ErrInvalidHostLanes           = errors.New("config: BACKEND_HOST_LANES must be an integer from 1 to 64")
	ErrInvalidJetStreamMaxDeliver = errors.New("config: BACKEND_JETSTREAM_MAX_DELIVER must be an integer from 2 to 1000")
	ErrInvalidJetStreamNakDelay   = errors.New("config: BACKEND_JETSTREAM_NAK_DELAY must be a duration from 100ms to 60s")

	ErrInvalidDedupeMaxEntries = errors.New("config: BACKEND_DEDUPE_MAX_ENTRIES must be an integer from 1 to 1000000")
	ErrInvalidDedupeWindow     = errors.New("config: BACKEND_DEDUPE_WINDOW must be a duration from 30s to 60m")

	ErrInvalidStreamRenewInterval = errors.New("config: STREAM_RENEW_INTERVAL must be a duration from 5s to 25s and at most half STREAM_LEASE_DEFAULT")
	ErrInvalidStreamLeaseDefault  = errors.New("config: STREAM_LEASE_DEFAULT must be a duration from 30s to 60s")
	ErrInvalidDemandEntryTTL      = errors.New("config: BACKEND_DEMAND_ENTRY_TTL must be a duration from 120s to 600s")

	ErrInvalidDemandMaxEntries        = errors.New("config: BACKEND_DEMAND_MAX_ENTRIES must be an integer from 16 to 65536")
	ErrInvalidDemandMaxEntriesPerHost = errors.New("config: BACKEND_DEMAND_MAX_ENTRIES_PER_HOST must be an integer from 1 to BACKEND_DEMAND_MAX_ENTRIES")

	ErrInvalidEventsReconcileInterval = errors.New("config: BACKEND_EVENTS_RECONCILE_INTERVAL must be a duration from 1m to 60m")
	ErrInvalidRegistryReloadInterval  = errors.New("config: BACKEND_REGISTRY_RELOAD_INTERVAL must be a duration from 1s to 60s")
	ErrInvalidFanoutConcurrency       = errors.New("config: BACKEND_FANOUT_CONCURRENCY must be an integer from 1 to 64")

	ErrInvalidAgentHeartbeatInterval = errors.New("config: AGENT_HEARTBEAT_INTERVAL must be a positive duration")
	ErrInvalidHostStaleAfter         = errors.New("config: BACKEND_HOST_STALE_AFTER must be a duration above AGENT_HEARTBEAT_INTERVAL")
	ErrInvalidHostOfflineAfter       = errors.New("config: BACKEND_HOST_OFFLINE_AFTER must be a duration above BACKEND_HOST_STALE_AFTER")
	ErrInvalidClockSkewWarn          = errors.New("config: BACKEND_CLOCK_SKEW_WARN must be a duration from 500ms to 60s")

	// MCP read access (spec L1-M6-B16 §6.2; spec L1-M7-B21 §6.4).
	ErrInvalidMCPEnabled   = errors.New(`config: MCP_ENABLED must be "true" or "false"`)
	ErrMissingMCPTokenFile = errors.New("config: BACKEND_MCP_TOKEN_FILE is required")

	ErrInvalidIssuerURL        = errors.New("config: invalid ISSUER_URL")
	ErrInvalidIssuerSecretFile = errors.New("config: ISSUER_SHARED_SECRET_FILE does not name the issuer's shared secret")
	ErrInvalidEnrollment       = errors.New("config: invalid enrollment listener settings")
)

// EnvPersistenceFile names the users and host-registry file, required with no default; whether
// it exists is the persistence package's check, not config's (spec MVP-M1-B03 D4, D9).
const EnvPersistenceFile = "BACKEND_PERSISTENCE_FILE"

// Config is the backend's validated configuration.
type Config struct {
	HTTPAddr                                                string
	NATSURLs                                                []string // NATS_URL split on ",", trimmed, empties dropped
	CredsFile, TLSCert, TLSKey, TLSCA                       string   // CredsFile: NATS_CREDS_FILE, the .creds path (spec L1-M1-X04 D7)
	TLSServerName                                           string   // NATS_TLS_SERVER_NAME; "" = each URL's own host (D1)
	TLSRequired                                             bool     // every NATS_URL entry is tls:// (true after any successful Load); drives natsclient.Options.TLSRequired
	NATSRequestTimeout                                      time.Duration
	JetStreamMaxAckPending, JetStreamPullMaxMessages        int
	HostLanes, JetStreamMaxDeliver                          int           // lanes behind each durable; deliveries before Term (L1-M2-B09)
	JetStreamNakDelay                                       time.Duration // redelivery delay after a retryable failure or a full lane
	DedupeMaxEntries                                        int           // per host, per store (L1-M2-B11)
	DedupeWindow                                            time.Duration
	StreamRenewInterval, StreamLeaseDefault, DemandEntryTTL time.Duration
	DemandMaxEntries, DemandMaxEntriesPerHost               int // global and per-host demand caps (L1-M2-B11)
	EventsReconcileInterval                                 time.Duration
	RegistryReloadInterval                                  time.Duration // host registry re-read (L1-M3-B14)
	FanoutConcurrency                                       int           // hosts served in parallel per loop (L1-M2-B08)
	AgentHeartbeatInterval                                  time.Duration // read only to validate HostStaleAfter (D1)
	HostStaleAfter, HostOfflineAfter, ClockSkewWarn         time.Duration
	PersistenceFile                                         string
	CentrifugoAPIURL, CentrifugoAPIKey, SessionSigningKey   string
	CentrifugoTokenSecret, CentrifugoProxySecret            string
	MCPEnabled                                              bool   // MCP_ENABLED, default false (spec L1-M6-B16 D11)
	MCPTokenFile                                            string // BACKEND_MCP_TOKEN_FILE, trimmed, required (spec L1-M7-B21 D3, D24)
	IssuerURL                                               string // ISSUER_URL; "" = host management is off (spec L2-M5-B11 D14)
	IssuerSecret                                            issuer.Secret
	EnrollmentAddr                                          string              // ENROLLMENT_ADDR, the listen address; "" without IssuerURL
	Enrollment                                              *enrollment.Central // nil without IssuerURL (spec L2-M5-B12 D11)
	EnrollmentInstallDir                                    string              // ENROLLMENT_INSTALL_DIR; "" without IssuerURL
}

// HTTPAddr reads BACKEND_HTTP_ADDR (default DefaultHTTPAddr) and checks it is host:port with a
// numeric port. The healthcheck mode reads only this key (spec G9).
func HTTPAddr(getenv func(string) string) (string, error) {
	addr := strings.TrimSpace(getenv(EnvHTTPAddr))
	if addr == "" {
		addr = DefaultHTTPAddr
	}
	if err := checkListenAddr(addr); err != nil {
		return "", fmt.Errorf("%w %q: %w", ErrInvalidHTTPAddr, addr, err)
	}
	return addr, nil
}

// checkListenAddr requires host:port with a numeric port; the host may be empty and the port 0.
func checkListenAddr(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return errors.New("want host:port")
	}
	if n, err := strconv.Atoi(port); err != nil || n < 0 || n > 65535 {
		return errors.New("port must be 0-65535")
	}
	return nil
}

// NATS is the NATS transport half of the configuration: the keys and rules every NATS client
// process shares, the backend's and the archiver's (spec L1-M8-B25 D11).
type NATS struct {
	URLs                              []string
	CredsFile, TLSCert, TLSKey, TLSCA string
	TLSServerName                     string
	TLSRequired                       bool
}

// LoadNATS reads and validates only the NATS keys (NATS_URL, NATS_CREDS_FILE, NATS_TLS_*), with
// Load's sentinels and invariant 10's rules: every entry tls://, a readable CA, a readable .creds
// file. The archiver calls it; Load runs the same step.
func LoadNATS(getenv func(string) string) (NATS, error) {
	get := func(key string) string { return strings.TrimSpace(getenv(key)) }
	c := Config{CredsFile: get(EnvNATSCredsFile), TLSCert: get(EnvNATSTLSCert), TLSKey: get(EnvNATSTLSKey),
		TLSCA: get(EnvNATSTLSCA), TLSServerName: get(EnvNATSTLSServerName)}
	errs := c.loadNATS(get(EnvNATSURL))
	return c.NATS(), errors.Join(errs...)
}

// NATS returns the transport half of c.
func (c Config) NATS() NATS {
	return NATS{URLs: c.NATSURLs, CredsFile: c.CredsFile, TLSCert: c.TLSCert, TLSKey: c.TLSKey, TLSCA: c.TLSCA,
		TLSServerName: c.TLSServerName, TLSRequired: c.TLSRequired}
}

// Load reads the backend keys through getenv (os.Getenv in production). Every problem found
// is returned at once through errors.Join, so errors.Is matches each sentinel.
func Load(getenv func(string) string) (Config, error) {
	get := func(key string) string { return strings.TrimSpace(getenv(key)) }
	n, natsErr := LoadNATS(getenv)
	c := Config{
		NATSURLs:              n.URLs,
		CredsFile:             n.CredsFile,
		TLSCert:               n.TLSCert,
		TLSKey:                n.TLSKey,
		TLSCA:                 n.TLSCA,
		TLSServerName:         n.TLSServerName,
		TLSRequired:           n.TLSRequired,
		CentrifugoAPIKey:      get(EnvCentrifugoAPIKey),
		SessionSigningKey:     get(EnvSessionSigningKey),
		CentrifugoTokenSecret: get(EnvCentrifugoTokenSecret),
		CentrifugoProxySecret: get(EnvCentrifugoProxySecret),
		PersistenceFile:       get(EnvPersistenceFile),
		MCPTokenFile:          get(EnvMCPTokenFile),
	}

	var errs []error
	addr, err := HTTPAddr(getenv)
	if err != nil {
		errs = append(errs, err)
	}
	c.HTTPAddr = addr
	if natsErr != nil {
		errs = append(errs, natsErr)
	}

	c.NATSRequestTimeout = DefaultNATSRequestTimeout
	if raw := get(EnvNATSRequestTimeout); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinNATSRequestTimeout || d > MaxNATSRequestTimeout {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidNATSRequestTimeout, raw))
		}
		c.NATSRequestTimeout = d
	}

	// Both bounds default rather than fail when unset; a set value must parse and sit in
	// range, and the pull buffer may never exceed the server bound (spec MVP-M2-B05 D2).
	c.JetStreamMaxAckPending = DefaultJetStreamMaxAckPending
	if raw := get(EnvJetStreamMaxAckPending); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < MinJetStreamMaxAckPending || n > MaxJetStreamMaxAckPending {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidJetStreamMaxAckPending, raw))
		} else {
			c.JetStreamMaxAckPending = n
		}
	}
	c.JetStreamPullMaxMessages = DefaultJetStreamPullMaxMessages
	if raw := get(EnvJetStreamPullMaxMessages); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < MinJetStreamPullMaxMessages {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidJetStreamPullMaxMessages, raw))
		} else {
			c.JetStreamPullMaxMessages = n
		}
	}
	if c.JetStreamPullMaxMessages > c.JetStreamMaxAckPending {
		errs = append(errs, fmt.Errorf("%w: %d exceeds %s %d", ErrInvalidJetStreamPullMaxMessages,
			c.JetStreamPullMaxMessages, EnvJetStreamMaxAckPending, c.JetStreamMaxAckPending))
	}

	// The host lanes and poison bounds default when unset and fail only when set unparseable or
	// out of range (spec L1-M2-B09 §6.6); no cross-key check.
	c.HostLanes = DefaultHostLanes
	if raw := get(EnvHostLanes); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < MinHostLanes || n > MaxHostLanes {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidHostLanes, raw))
		} else {
			c.HostLanes = n
		}
	}
	c.JetStreamMaxDeliver = DefaultJetStreamMaxDeliver
	if raw := get(EnvJetStreamMaxDeliver); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < MinJetStreamMaxDeliver || n > MaxJetStreamMaxDeliver {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidJetStreamMaxDeliver, raw))
		} else {
			c.JetStreamMaxDeliver = n
		}
	}
	c.JetStreamNakDelay = DefaultJetStreamNakDelay
	if raw := get(EnvJetStreamNakDelay); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinJetStreamNakDelay || d > MaxJetStreamNakDelay {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidJetStreamNakDelay, raw))
		} else {
			c.JetStreamNakDelay = d
		}
	}

	// The duplicate guard's two bounds default when unset and fail only when set out of range.
	// There is no cross-key check: entry count and window bound the same stores independently
	// (spec MVP-M2-B06 D13, 🔶2). The count applies per host, per store (spec L1-M2-B11 D2, D6).
	c.DedupeMaxEntries = DefaultDedupeMaxEntries
	if raw := get(EnvDedupeMaxEntries); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < MinDedupeMaxEntries || n > MaxDedupeMaxEntries {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidDedupeMaxEntries, raw))
		} else {
			c.DedupeMaxEntries = n
		}
	}
	c.DedupeWindow = DefaultDedupeWindow
	if raw := get(EnvDedupeWindow); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinDedupeWindow || d > MaxDedupeWindow {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidDedupeWindow, raw))
		} else {
			c.DedupeWindow = d
		}
	}

	// The three lease keys default when unset and fail only when set out of range. The cross
	// check is what makes "retried on the next tick, never a permanent give-up" survive a
	// failed renewal: two renewals must fit inside one lease (spec MVP-M3-B09 D5).
	c.StreamRenewInterval = DefaultStreamRenewInterval
	if raw := get(EnvStreamRenewInterval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinStreamRenewInterval || d > MaxStreamRenewInterval {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidStreamRenewInterval, raw))
		} else {
			c.StreamRenewInterval = d
		}
	}
	c.StreamLeaseDefault = DefaultStreamLeaseDefault
	if raw := get(EnvStreamLeaseDefault); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinStreamLeaseDefault || d > MaxStreamLeaseDefault {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidStreamLeaseDefault, raw))
		} else {
			c.StreamLeaseDefault = d
		}
	}
	c.DemandEntryTTL = DefaultDemandEntryTTL
	if raw := get(EnvDemandEntryTTL); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinDemandEntryTTL || d > MaxDemandEntryTTL {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidDemandEntryTTL, raw))
		} else {
			c.DemandEntryTTL = d
		}
	}
	// The demand caps default, parse and range-check each on its own, then the per-host cap is
	// checked against the global one after defaults apply (spec L1-M2-B11 D12, the PULL/MAX_ACK
	// precedent above).
	c.DemandMaxEntries = DefaultDemandMaxEntries
	if raw := get(EnvDemandMaxEntries); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < MinDemandMaxEntries || n > MaxDemandMaxEntries {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidDemandMaxEntries, raw))
		} else {
			c.DemandMaxEntries = n
		}
	}
	c.DemandMaxEntriesPerHost = DefaultDemandMaxEntriesPerHost
	if raw := get(EnvDemandMaxEntriesPerHost); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < MinDemandMaxEntriesPerHost {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidDemandMaxEntriesPerHost, raw))
		} else {
			c.DemandMaxEntriesPerHost = n
		}
	}
	if c.DemandMaxEntriesPerHost > c.DemandMaxEntries {
		errs = append(errs, fmt.Errorf("%w: %d exceeds %s %d", ErrInvalidDemandMaxEntriesPerHost,
			c.DemandMaxEntriesPerHost, EnvDemandMaxEntries, c.DemandMaxEntries))
	}
	// The reconcile interval defaults when unset and fails only when set out of range. It has no
	// cross-key check: the sweep is independent of every lease and consumer bound (D12).
	c.EventsReconcileInterval = DefaultEventsReconcileInterval
	if raw := get(EnvEventsReconcileInterval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinEventsReconcileInterval || d > MaxEventsReconcileInterval {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidEventsReconcileInterval, raw))
		} else {
			c.EventsReconcileInterval = d
		}
	}
	// The registry reload interval defaults when unset and fails only when set out of range; no
	// cross-key check (spec L1-M3-B14 D15).
	c.RegistryReloadInterval = DefaultRegistryReloadInterval
	if raw := get(EnvRegistryReloadInterval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < MinRegistryReloadInterval || d > MaxRegistryReloadInterval {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidRegistryReloadInterval, raw))
		} else {
			c.RegistryReloadInterval = d
		}
	}
	// The fan-out bound defaults when unset and fails only when set out of range; no cross-key
	// check (spec L1-M2-B08 §6.4).
	c.FanoutConcurrency = DefaultFanoutConcurrency
	if raw := get(EnvFanoutConcurrency); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < MinFanoutConcurrency || n > MaxFanoutConcurrency {
			errs = append(errs, fmt.Errorf("%w: got %q", ErrInvalidFanoutConcurrency, raw))
		} else {
			c.FanoutConcurrency = n
		}
	}
	if 2*c.StreamRenewInterval > c.StreamLeaseDefault {
		errs = append(errs, fmt.Errorf("%w: 2 x %v exceeds %s %v", ErrInvalidStreamRenewInterval,
			c.StreamRenewInterval, EnvStreamLeaseDefault, c.StreamLeaseDefault))
	}
	errs = append(errs, c.loadHostStatus(get)...)

	c.CentrifugoAPIURL = strings.TrimRight(get(EnvCentrifugoAPIURL), "/")
	if c.CentrifugoAPIURL == "" {
		c.CentrifugoAPIURL = DefaultCentrifugoAPIURL
	}
	if parsed, err := url.Parse(c.CentrifugoAPIURL); err != nil ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		errs = append(errs, fmt.Errorf("%w %q: want http(s)://host[:port]/path", ErrInvalidCentrifugoURL,
			safeURL(c.CentrifugoAPIURL)))
	}
	if c.CentrifugoAPIKey == "" {
		errs = append(errs, ErrMissingCentrifugoAPIKey)
	}
	if len(c.SessionSigningKey) < MinSigningKeyBytes {
		errs = append(errs, ErrInvalidSigningKey)
	}
	switch {
	case c.CentrifugoTokenSecret == "":
		errs = append(errs, ErrMissingCentrifugoTokenSecret)
	case len(c.CentrifugoTokenSecret) < MinSigningKeyBytes:
		errs = append(errs, ErrWeakCentrifugoTokenSecret)
	}
	switch {
	case c.CentrifugoProxySecret == "":
		errs = append(errs, ErrMissingCentrifugoProxySecret)
	case len(c.CentrifugoProxySecret) < MinCentrifugoProxySecretLen:
		errs = append(errs, ErrShortCentrifugoProxySecret)
	}
	errs = append(errs, c.loadMCP(get)...)
	if c.PersistenceFile == "" {
		errs = append(errs, ErrMissingPersistenceFile)
	}
	// Required whether or not MCP is enabled; whether the store opens is persistence's check
	// (spec L1-M7-B21 D3, D24).
	if c.MCPTokenFile == "" {
		errs = append(errs, ErrMissingMCPTokenFile)
	}

	if c.IssuerURL = get(EnvIssuerURL); c.IssuerURL != "" { // neither value is quoted: one could hold userinfo
		if err := issuer.CheckURL(c.IssuerURL); err != nil {
			errs = append(errs, fmt.Errorf("%w: %w", ErrInvalidIssuerURL, err))
		}
		if c.IssuerSecret, err = issuer.ReadSecret(get(EnvIssuerSecretFile)); err != nil {
			errs = append(errs, fmt.Errorf("%w: %w", ErrInvalidIssuerSecretFile, err))
		}
		if err := c.loadEnrollment(get); err != nil {
			errs = append(errs, fmt.Errorf("%w: %w", ErrInvalidEnrollment, err))
		}
	}

	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	return c, nil
}

// loadEnrollment fills the Enrollment fields; it runs after loadHostStatus, whose heartbeat it hands on.
func (c *Config) loadEnrollment(get func(string) string) error {
	if c.EnrollmentAddr = get(EnvEnrollmentAddr); c.EnrollmentAddr == "" {
		c.EnrollmentAddr = DefaultEnrollmentAddr
	}
	c.EnrollmentInstallDir = get(EnvEnrollmentInstallDir)
	addrErr := checkListenAddr(c.EnrollmentAddr)
	if addrErr != nil {
		addrErr = fmt.Errorf("%s %q: %w", EnvEnrollmentAddr, c.EnrollmentAddr, addrErr)
	}
	level, levelErr := logging.LevelFromEnv(get)
	var err error
	c.Enrollment, err = enrollment.Load(enrollment.Options{
		PublishAddr: get(enrollment.EnvPublishAddr), PublishPort: get(enrollment.EnvPublishPort),
		CertFile: get(enrollment.EnvTLSCertFile), KeyFile: get(enrollment.EnvTLSKeyFile), NATSCertFile: get(enrollment.EnvNATSCertFile),
		CAFile: c.TLSCA, Heartbeat: c.AgentHeartbeatInterval, LogLevel: level,
	})
	return errors.Join(addrErr, levelErr, err)
}

// loadHostStatus fills the four host status keys (spec L1-M2-B05 §6.4). Each defaults when
// unset and adds its sentinel, keeping the default, when set unparseable or out of range; the two
// scope relations are then checked on the resulting values, so AGENT_HEARTBEAT_INTERVAL=30s alone
// is rejected (D1).
func (c *Config) loadHostStatus(get func(string) string) []error {
	var errs []error
	duration := func(key string, def time.Duration, valid func(time.Duration) bool, sentinel error) time.Duration {
		raw := get(key)
		if raw == "" {
			return def
		}
		d, err := time.ParseDuration(raw)
		if err != nil || !valid(d) {
			errs = append(errs, fmt.Errorf("%w: got %q", sentinel, raw))
			return def
		}
		return d
	}
	positive := func(d time.Duration) bool { return d > 0 }
	c.AgentHeartbeatInterval = duration(EnvAgentHeartbeatInterval, DefaultAgentHeartbeatInterval, positive, ErrInvalidAgentHeartbeatInterval)
	c.HostStaleAfter = duration(EnvHostStaleAfter, DefaultHostStaleAfter, positive, ErrInvalidHostStaleAfter)
	c.HostOfflineAfter = duration(EnvHostOfflineAfter, DefaultHostOfflineAfter, positive, ErrInvalidHostOfflineAfter)
	c.ClockSkewWarn = duration(EnvClockSkewWarn, DefaultClockSkewWarn,
		func(d time.Duration) bool { return d >= MinClockSkewWarn && d <= MaxClockSkewWarn }, ErrInvalidClockSkewWarn)
	if c.HostStaleAfter <= c.AgentHeartbeatInterval {
		errs = append(errs, fmt.Errorf("%w: %v is not above %s %v", ErrInvalidHostStaleAfter,
			c.HostStaleAfter, EnvAgentHeartbeatInterval, c.AgentHeartbeatInterval))
	}
	if c.HostOfflineAfter <= c.HostStaleAfter {
		errs = append(errs, fmt.Errorf("%w: %v is not above %s %v", ErrInvalidHostOfflineAfter,
			c.HostOfflineAfter, EnvHostStaleAfter, c.HostStaleAfter))
	}
	return errs
}

// loadMCP reads MCP_ENABLED: exactly "true" or "false", unset = false (spec L1-M6-B16 D11). A
// stale MCP_TOKEN_SIGNING_KEY or MCP_TOKEN_TTL is never read, so an upgrade that keeps the old
// lines still starts (spec L1-M7-B21 D24).
func (c *Config) loadMCP(get func(string) string) []error {
	switch raw := get(EnvMCPEnabled); raw {
	case "", "false":
	case "true":
		c.MCPEnabled = true
	default:
		return []error{fmt.Errorf("%w: got %q", ErrInvalidMCPEnabled, raw)}
	}
	return nil
}

// loadNATS fills NATSURLs and TLSRequired from rawURL and validates the NATS transport and
// credential keys already on c, restating the agent's loadNATS step for step (spec L1-M1-B01
// §6.1, D1-D3; spec L1-M1-X04 §6.5). It never quotes a raw NATS_URL entry or wraps a url.Parse
// error, whose text embeds the raw input (G1).
func (c *Config) loadNATS(rawURL string) []error {
	var errs []error
	for _, e := range strings.Split(rawURL, ",") {
		if e = strings.TrimSpace(e); e != "" {
			c.NATSURLs = append(c.NATSURLs, e)
		}
	}
	if len(c.NATSURLs) == 0 {
		errs = append(errs, ErrMissingNATSURL)
	}
	nPlain, nTLS := 0, 0
	for i, e := range c.NATSURLs {
		where := fmt.Sprintf("%s entry %d (%s)", EnvNATSURL, i+1, redactURL(e))
		u, err := url.Parse(e)
		if err != nil {
			errs = append(errs, fmt.Errorf("%w: %s: want nats://host:port or tls://host:port", ErrInvalidNATSURL, where))
			continue
		}
		if u.User != nil {
			errs = append(errs, fmt.Errorf("%w: %s", ErrNATSURLUserinfo, where))
		}
		switch {
		case u.Host == "" || (u.Scheme != "nats" && u.Scheme != "tls"):
			errs = append(errs, fmt.Errorf("%w: %s: want tls://host:port", ErrInvalidNATSURL, where))
		case u.Scheme == "tls":
			nTLS++
		default: // invariant 10: every entry is tls:// (spec L1-M1-X04 D3)
			nPlain++
			errs = append(errs, fmt.Errorf("%w: %s", ErrPlaintextURL, where))
		}
	}
	c.TLSRequired = nTLS > 0 && nPlain == 0
	if nTLS > 0 && c.TLSCA == "" { // system roots are never used
		errs = append(errs, ErrMissingTLSCA)
	}
	if c.TLSCA != "" {
		if err := checkCAFile(c.TLSCA); err != nil {
			errs = append(errs, fmt.Errorf("%w: %s %q: %v", ErrUnreadableTLSCA, EnvNATSTLSCA, c.TLSCA, err))
		}
	}

	if c.CredsFile == "" { // .creds only: there is no user/password path (spec L1-M1-X04 D7)
		errs = append(errs, ErrMissingCredentials)
	}
	if (c.TLSCert == "") != (c.TLSKey == "") {
		errs = append(errs, ErrIncompleteTLS)
	}
	if c.CredsFile != "" {
		if err := checkReadableFile(c.CredsFile); err != nil {
			errs = append(errs, fmt.Errorf("%w: %s %q: %v", ErrUnreadableCredsFile, EnvNATSCredsFile, c.CredsFile, err))
		}
	}
	return errs
}

// checkCAFile reads path and requires at least one PEM certificate in it (D1).
func checkCAFile(path string) error {
	data, err := os.ReadFile(path) //nolint:gosec // G304: operator-configured CA path
	if err != nil {
		return err
	}
	if !x509.NewCertPool().AppendCertsFromPEM(data) {
		return errors.New("no PEM certificate found")
	}
	return nil
}

// checkReadableFile requires a regular file that opens for reading. It reads nothing: the
// .creds seed never enters config memory, nats.go reads the file at connect (D1).
func checkReadableFile(path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("not a regular file (mode %v)", fi.Mode().Type())
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-configured credentials path, opened and never read
	if err != nil {
		return err
	}
	return f.Close()
}

// redactURL renders a NATS_URL entry for an error or a log as scheme://host only, with no
// userinfo at all: url.Redacted keeps the username, and a token URL is all username (D3, D4).
// An entry with no host renders as <unparseable> like a parse failure: a scheme-less
// "user:pass@host" parses without error, with the username as its scheme and the password in
// Opaque, so stripping u.User alone would echo both. Restated from the agent's config, which
// the backend cannot import.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "<unparseable>"
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host}).String()
}

// LogValue renders the configuration with every secret masked and every NATS URL stripped of
// userinfo (D12; Load already rejects userinfo, this is defence in depth).
func (c Config) LogValue() slog.Value {
	mask := func(v string) string {
		if v == "" {
			return ""
		}
		return logging.Redacted
	}
	urls := make([]string, 0, len(c.NATSURLs))
	for _, u := range c.NATSURLs {
		urls = append(urls, redactURL(u))
	}
	attrs := []slog.Attr{
		slog.String("http_addr", c.HTTPAddr),
		slog.Any("nats_urls", urls),
		slog.String("nats_creds_file", c.CredsFile),
		slog.String("nats_tls_cert", c.TLSCert),
		slog.String("nats_tls_key", c.TLSKey),
		slog.String("nats_tls_ca", c.TLSCA),
		slog.String("nats_tls_server_name", c.TLSServerName),
		slog.Bool("nats_tls_required", c.TLSRequired),
		slog.String("nats_request_timeout", c.NATSRequestTimeout.String()),
		slog.Int("jetstream_max_ack_pending", c.JetStreamMaxAckPending),
		slog.Int("jetstream_pull_max_messages", c.JetStreamPullMaxMessages),
		slog.Int("host_lanes", c.HostLanes),
		slog.Int("jetstream_max_deliver", c.JetStreamMaxDeliver),
		slog.String("jetstream_nak_delay", c.JetStreamNakDelay.String()),
		slog.Int("dedupe_max_entries", c.DedupeMaxEntries),
		slog.String("dedupe_window", c.DedupeWindow.String()),
		slog.String("stream_renew_interval", c.StreamRenewInterval.String()),
		slog.String("stream_lease_default", c.StreamLeaseDefault.String()),
		slog.String("demand_entry_ttl", c.DemandEntryTTL.String()),
		slog.Int("demand_max_entries", c.DemandMaxEntries),
		slog.Int("demand_max_entries_per_host", c.DemandMaxEntriesPerHost),
		slog.String("events_reconcile_interval", c.EventsReconcileInterval.String()),
		slog.String("registry_reload_interval", c.RegistryReloadInterval.String()),
		slog.Int("fanout_concurrency", c.FanoutConcurrency),
		slog.String("agent_heartbeat_interval", c.AgentHeartbeatInterval.String()),
		slog.String("host_stale_after", c.HostStaleAfter.String()),
		slog.String("host_offline_after", c.HostOfflineAfter.String()),
		slog.String("clock_skew_warn", c.ClockSkewWarn.String()),
		slog.String("centrifugo_api_url", safeURL(c.CentrifugoAPIURL)),
		slog.String("centrifugo_api_key", mask(c.CentrifugoAPIKey)),
		slog.String("centrifugo_token_secret", mask(c.CentrifugoTokenSecret)),
		slog.String("centrifugo_proxy_secret", mask(c.CentrifugoProxySecret)),
		slog.String("session_signing_key", mask(c.SessionSigningKey)),
		slog.Bool("mcp_enabled", c.MCPEnabled),
		slog.String("mcp_token_file", c.MCPTokenFile), // a path, not a secret (D24)
		slog.String("persistence_file", c.PersistenceFile),
		slog.String("issuer_url", c.IssuerURL), // http://host:port, checked to hold nothing else
	}
	if c.Enrollment != nil {
		attrs = append(attrs, slog.String("enrollment_addr", c.EnrollmentAddr),
			slog.String("enrollment_install_dir", c.EnrollmentInstallDir), slog.Any("enrollment", *c.Enrollment)) // its LogValue holds no key
	}
	return slog.GroupValue(attrs...)
}

// safeURL masks the userinfo password of CENTRIFUGO_API_URL before it is logged or put into an
// error; NATS URLs go through redactURL instead (spec L1-M1-B01 D4). url.Redacted keeps a
// username (R3).
func safeURL(raw string) string {
	if !strings.Contains(raw, "@") {
		return raw
	}
	if parsed, err := url.Parse(raw); err == nil && parsed.User != nil {
		return parsed.Redacted()
	}
	return logging.Redacted
}
