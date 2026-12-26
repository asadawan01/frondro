// Package config loads the agent's pre-provisioned configuration from the environment
// (MVP_SCOPE.md §5 Q4, §5.1). It parses only the keys the agent consumes today; each later
// task adds its own §5.1 keys where they are used (spec MVP-M1-A01 D11).
//
// Every key is documented in .env.example. Secrets are never hard-coded (MVP_SCOPE.md §3.6);
// the only NATS credential is the NATS_CREDS_FILE path, read by nats.go at connect.
//
// L1 transport validation lives here, the config half of invariant 10 (L1_DESIGN.md §2;
// specs L1-M1-A01, L1-M1-X04 D3): NATS_URL is required and carries no userinfo; any nats://
// entry is refused; a tls:// URL requires a readable PEM NATS_TLS_CA; NATS_CREDS_FILE is
// required and must be a readable regular file. No NATS URL is ever echoed with userinfo.
package config

import (
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Environment keys the agent reads.
const (
	EnvHostID            = "HOST_ID"
	EnvNATSURL           = "NATS_URL"
	EnvNATSCredsFile     = "NATS_CREDS_FILE" //nolint:gosec // G101: an env key name, not a credential
	EnvNATSTLSCert       = "NATS_TLS_CERT"
	EnvNATSTLSKey        = "NATS_TLS_KEY"
	EnvNATSTLSCA         = "NATS_TLS_CA"
	EnvNATSTLSServerName = "NATS_TLS_SERVER_NAME" // unset = each NATS_URL entry's own host (spec L1-M1-A01 D8)
	EnvHeartbeatInterval = "AGENT_HEARTBEAT_INTERVAL"
	EnvDefaultTailLines  = "DEFAULT_TAIL_LINES"

	EnvLogBatchMaxDelay   = "LOG_BATCH_MAX_DELAY"
	EnvLogBatchMaxEntries = "LOG_BATCH_MAX_ENTRIES"
	EnvLogBatchMaxBytes   = "LOG_BATCH_MAX_BYTES"

	// The two lease keys, spelled bare as MVP_SCOPE.md §5.1 :414, :416 and .env.example:8,
	// :10 spell them. STREAM_RENEW_INTERVAL (.env.example:9) is deliberately absent: it is
	// how often the *backend* renews, and MVP-M3-B09 owns it. The agent is renewed; it never
	// renews (spec MVP-M3-A09 D2).
	EnvStreamLeaseDefault    = "STREAM_LEASE_DEFAULT"
	EnvStreamIdleGracePeriod = "STREAM_IDLE_GRACE_PERIOD"

	// EnvStreamMaxActive caps how many Docker source streams this agent holds open at once —
	// the server-side limit ARCHITECTURE.md §4.5 :411 and §46 :2717 require, and invariant 5's
	// bound on the agent's largest async boundary (spec MVP-M3-A10 D4, D5).
	EnvStreamMaxActive = "STREAM_MAX_ACTIVE"

	// EnvPublishQueueMaxBytes bounds the flushed log batches one stream buffers ahead of
	// JetStream before the oldest are dropped — the byte bound MVP_SCOPE.md §5 Q16 :394
	// requires and ARCHITECTURE.md :2195 already names (spec MVP-M3-A11 D6).
	EnvPublishQueueMaxBytes = "AGENT_PUBLISH_QUEUE_MAX_BYTES"

	// EnvStatsSampleInterval is how often the agent publishes one ContainerStats sample per
	// open stats stream. The Docker API exposes no interval of its own, so the agent streams
	// and paces client-side; this key is that cadence (spec MVP-M3-A12 D7, D13).
	EnvStatsSampleInterval = "STATS_SAMPLE_INTERVAL"

	// EnvStatsWindowMaxContainers is how many running containers the agent samples always, each
	// with a 5-minute in-memory window; 0 turns the sampler off (L1_SCOPE.md §3.3.5, §5.1; spec
	// L1-M5-A04).
	EnvStatsWindowMaxContainers = "STATS_WINDOW_MAX_CONTAINERS"

	// The agent's WAN connection settings (L1_SCOPE.md §3.3.3, §5.1 :369-371): the connect
	// bound and stale-link detection, tunable per host without a rebuild. Agent only; the
	// backend keeps fixed values (spec L1-M3-A02 D5).
	EnvNATSConnectTimeout = "NATS_CONNECT_TIMEOUT"
	EnvNATSPingInterval   = "NATS_PING_INTERVAL"
	EnvNATSMaxPingsOut    = "NATS_MAX_PINGS_OUT"

	// The archive collector's four keys (L1_SCOPE.md §3.3.6, §5.1 :491-494; L1 🔶22; spec
	// L1-M8-A07 §6.1). EnvLogArchiveMaxContainers caps the containers it reads at once; 0 builds
	// no collector, the agent exactly as before (D19).
	EnvLogArchiveMaxContainers = "LOG_ARCHIVE_MAX_CONTAINERS"
	// EnvLogArchiveBackfillConcurrency is how many containers it drains behind "now" at once (D8).
	EnvLogArchiveBackfillConcurrency = "LOG_ARCHIVE_BACKFILL_CONCURRENCY"
	// EnvLogArchiveBackfillRate is the host's drain read rate in bytes per second, a binary byte
	// size: 4MB, never 4MiB/s (D6).
	EnvLogArchiveBackfillRate = "LOG_ARCHIVE_BACKFILL_RATE"
	// EnvLogArchiveBackfillMaxAge is the oldest line a stream with no archive record starts at,
	// a Go duration; unset or 0 = no floor (D5). The agent never reads LOGSTORE_*.
	EnvLogArchiveBackfillMaxAge = "LOG_ARCHIVE_BACKFILL_MAX_AGE"

	// The metrics publisher's three keys (L2_SCOPE.md §3.3.3, §5.1 :406-408; L2 🔶8 = L1 🔶23;
	// spec L2-M1-A01 §6.5). EnvMetricsResolution is the recorded resolution: 0 = off on this host,
	// else 1s-60s, whole milliseconds and a whole multiple of STATS_SAMPLE_INTERVAL (D5, D6).
	EnvMetricsResolution = "METRICS_RESOLUTION"
	// EnvMetricsFlushInterval is how often one batch per host is cut and published: 1s-60s, at
	// least the resolution (D9).
	EnvMetricsFlushInterval = "METRICS_FLUSH_INTERVAL"
	// EnvMetricsBufferBytes bounds the batches the agent holds while NATS is unreachable, a binary
	// byte size 1MB-256MB; when full the oldest is dropped and counted (D9, D13).
	EnvMetricsBufferBytes = "METRICS_BUFFER_BYTES"

	DefaultHeartbeatInterval = 10 * time.Second // MVP_SCOPE.md §5.1
	DefaultTailLines         = 500              // MVP_SCOPE.md §5.1: lines replayed on first attach

	// Batching: flush on whichever of the three fires first (MVP_SCOPE.md §3.3, §5.1). The
	// three defaults are byte-identical to .env.example's documented values, so a stack that
	// sets none of them behaves exactly as documented (spec MVP-M2-A06 D2, D11).
	DefaultLogBatchMaxDelay   = 50 * time.Millisecond
	DefaultLogBatchMaxEntries = 100
	DefaultLogBatchMaxBytes   = 64 << 10 // 65536; binary KiB, as .env.example's 64KB (spec D2)

	// Leases: MVP_SCOPE.md §5 Q13 :391 locks both values and .env.example:8, :10 document
	// them, so a stack that sets neither key behaves exactly as documented (spec MVP-M3-A09 D3).
	DefaultStreamLease     = 45 * time.Second
	DefaultStreamIdleGrace = 30 * time.Second

	// The cap's default is far above the MVP demo's 1-3 viewers and far below a dev host's
	// file-descriptor budget; it is byte-identical to stream.DefaultMaxSources and to
	// .env.example's documented value (spec MVP-M3-A10 D5).
	DefaultStreamMaxActive = 32

	// The publish queue's default is byte-identical to stream.DefaultPublishQueueMaxBytes and
	// to .env.example's 4MB, so a stack that sets neither behaves exactly as documented. Four
	// MiB is ~64 maximal batches: enough to absorb a reconnect blip, small enough that a real
	// outage overflows it promptly rather than silently holding a hostage (spec MVP-M3-A11 D6).
	DefaultPublishQueueMaxBytes = 4 << 20

	// One sample per second, byte-identical to .env.example's STATS_SAMPLE_INTERVAL and to
	// ARCHITECTURE.md §5.3 :565-568's production default (spec MVP-M3-A12 D13).
	DefaultStatsSampleInterval = time.Second

	// Byte-identical to .env.example's STATS_WINDOW_MAX_CONTAINERS and to L1_SCOPE.md §5.1 :378.
	// Set by the D9 rule from the rig measurement (docs/l1/measurements.md §8.5): ~0.25% of one
	// core of daemon CPU per sampled container puts 128 at ~33% and 32 under the 10% budget; final
	// at L1-M5-X12's real host (spec L1-M5-A04 D9, D21).
	DefaultStatsWindowMaxContainers = 32

	// WAN connection defaults (scope §5.1 :369-371), byte-identical to .env.example's documented
	// values, so a stack that sets none of them behaves exactly as documented. They equal
	// natsclient's DefaultConnectTimeout, DefaultPingInterval and DefaultMaxPingsOut (spec
	// L1-M3-A02 D9).
	DefaultNATSConnectTimeout = 10 * time.Second
	DefaultNATSPingInterval   = 20 * time.Second
	DefaultNATSMaxPingsOut    = 3

	// Archive collector defaults, byte-identical to .env.example (scope §5.1 :491-493).
	// DefaultLogArchiveMaxContainers is X15's S9 value, provisional until L1-M8-X16 (D-145); the
	// backfill pair is 🔶22 choice 4a: two containers at 4 MiB/s per host. The max age has no
	// default: unset is no floor (spec L1-M8-A07 D5).
	DefaultLogArchiveMaxContainers       = 64
	DefaultLogArchiveBackfillConcurrency = 2
	DefaultLogArchiveBackfillRate        = 4 << 20 // 4MB per second, binary units (D6)

	// Metrics publisher defaults, byte-identical to .env.example (L2_SCOPE.md §5.1 :406-408). The
	// default resolution is validated exactly as a set value (spec L2-M1-A01 D6); S7 confirmed 1 s
	// (docs/l2/measurements.md, provisional on T13).
	DefaultMetricsResolution    = time.Second
	DefaultMetricsFlushInterval = 10 * time.Second
	DefaultMetricsBufferBytes   = 4 << 20 // 4MB, binary units

	// Tail bounds. 0 is rejected rather than treated as "use the default": Docker's tail=0
	// returns no history at all, which silently defeats the first-viewer replay
	// (spec MVP-M2-A05 D10). The interval covers ARCHITECTURE.md §42's 100/500/1000/5000.
	minTailLines = 1
	maxTailLines = 5000

	// Batch bounds. The byte ceiling is the NATS max_payload a batch must still fit
	// (deploy/nats/nats-server.conf, key max_payload); below the floor a batch could not hold
	// one ordinary log line.
	minLogBatchDelay   = time.Millisecond
	maxLogBatchDelay   = 10 * time.Second
	minLogBatchEntries = 1
	maxLogBatchEntries = 10000
	minLogBatchBytes   = 1 << 10
	maxLogBatchBytes   = 1 << 20

	// Lease bounds. These are ARCHITECTURE.md §6.3 :788-794's suggested ranges read as the
	// operator contract — the locked scope values sit inside both. internal/stream validates
	// only positivity, so a test may still run a millisecond lease through that seam
	// (spec MVP-M3-A09 D3).
	minStreamLease     = 30 * time.Second
	maxStreamLease     = 60 * time.Second
	minStreamIdleGrace = 15 * time.Second
	maxStreamIdleGrace = 60 * time.Second

	// Stream-cap bounds. The ceiling is BACKEND_JETSTREAM_MAX_ACK_PENDING's (.env.example:47),
	// so one agent alone cannot saturate the backend consumer; the floor keeps the key from
	// being a way to disable the log path entirely (spec MVP-M3-A10 D5).
	minStreamMaxActive = 1
	maxStreamMaxActive = 512

	// Publish-queue bounds. The floor is maxLogBatchBytes above, so however LOG_BATCH_MAX_BYTES
	// is tuned the queue can always hold one maximal batch; the ceiling keeps the key from
	// being a way to re-create the unbounded offline queue ARCHITECTURE.md :1941 forbids.
	minPublishQueueBytes = maxLogBatchBytes
	maxPublishQueueBytes = 256 << 20

	// Stats-interval bounds: ARCHITECTURE.md §5.3 :565-568's documented 500 ms-2 s range read
	// as the operator contract. internal/docker validates only positivity, so a test may run a
	// 10 ms interval through that seam without loosening this bound (spec MVP-M3-A12 D13).
	minStatsSampleInterval = 500 * time.Millisecond
	maxStatsSampleInterval = 2 * time.Second

	// Sampler-cap bounds: L1_SCOPE.md §5.1 :378. 0 is a valid value, the off switch.
	minStatsWindowMaxContainers = 0
	maxStatsWindowMaxContainers = 512

	// WAN connection bounds: scope §5.1 :369-371. The connect floor is nats.go's own 2 s
	// default; the timeout bounds the dial and, again, connect-init with the TLS handshake (spec
	// L1-M3-A02 D2). A stale link is declared after MaxPingsOut to MaxPingsOut+1 ping intervals.
	minNATSConnectTimeout = 2 * time.Second
	maxNATSConnectTimeout = 60 * time.Second
	minNATSPingInterval   = 5 * time.Second
	maxNATSPingInterval   = 120 * time.Second
	minNATSMaxPingsOut    = 2
	maxNATSMaxPingsOut    = 10

	// Archive collector bounds: scope §5.1 :491-494, spec L1-M8-A07 §6.1. 0 containers is the off
	// switch; the max age is 0 (no floor) or 1h-876000h, I11 D5's spelling of ~100 y.
	minLogArchiveMaxContainers       = 0
	maxLogArchiveMaxContainers       = 512
	minLogArchiveBackfillConcurrency = 1
	maxLogArchiveBackfillConcurrency = 16
	minLogArchiveBackfillRate        = 256 << 10
	maxLogArchiveBackfillRate        = 64 << 20
	minLogArchiveBackfillMaxAge      = time.Hour
	maxLogArchiveBackfillMaxAge      = 876000 * time.Hour

	// Metrics publisher bounds (spec L2-M1-A01 D5, D9). minMetricsResolution is the wire's floor,
	// metrics.proto:23 (resolution_ms 1000..60000); 0 is the off switch. minMetricsBufferBytes is
	// two 512 KiB batches, internal/metrics DefaultMaxBatchBytes: one in flight, one arriving.
	minMetricsResolution    = time.Second
	maxMetricsResolution    = time.Minute
	minMetricsFlushInterval = time.Second
	maxMetricsFlushInterval = time.Minute
	minMetricsBufferBytes   = 1 << 20
	maxMetricsBufferBytes   = 256 << 20
)

// byteSize accepts a whole number with an explicit binary unit (MVP_DESIGN.md §6.4); the
// pattern is scripts/provision-streams/main.go:194-207's, which is package main and so not
// importable (D-22).
var (
	byteSize  = regexp.MustCompile(`^([0-9]+)(B|KB|MB|GB)$`)
	byteUnits = map[string]int{"B": 1, "KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30}
)

// parseByteSize reads a positive whole number with a binary unit: B, KB, MB or GB, any
// case. Decimals, signs, spaces, a bare number and single-letter units are all refused —
// a size on the wire always carries its unit (spec MVP-M2-A06 §6.5).
func parseByteSize(raw string) (int, error) {
	m := byteSize.FindStringSubmatch(strings.ToUpper(raw))
	if m == nil {
		return 0, fmt.Errorf("%q is not a byte size: want a whole number with B, KB, MB or GB", raw)
	}
	n, err := strconv.Atoi(m[1])
	unit := byteUnits[m[2]]
	if err != nil || n <= 0 || n > math.MaxInt/unit {
		return 0, fmt.Errorf("%q is not a positive byte size in range", raw)
	}
	return n * unit, nil
}

// Sentinel errors, each wrapped by the matching Load failure.
var (
	ErrInvalidNATSURL     = errors.New("config: invalid NATS_URL")
	ErrMissingCredentials = errors.New("config: NATS_CREDS_FILE is required")
	ErrIncompleteTLS      = errors.New("config: NATS_TLS_CERT and NATS_TLS_KEY must be set together")

	// The L1 transport contract (spec L1-M1-A01 §6.1, D1-D10; spec L1-M1-X04 D3, D7).
	ErrMissingNATSURL      = errors.New("config: NATS_URL is required")
	ErrNATSURLUserinfo     = errors.New("config: NATS_URL must not carry userinfo; credentials belong in NATS_CREDS_FILE")
	ErrPlaintextURL        = errors.New("config: nats:// is refused (invariant 10); use tls:// for every NATS_URL entry")
	ErrMissingTLSCA        = errors.New("config: a tls:// NATS_URL requires NATS_TLS_CA")
	ErrUnreadableTLSCA     = errors.New("config: NATS_TLS_CA is not a readable PEM certificate file")
	ErrUnreadableCredsFile = errors.New("config: NATS_CREDS_FILE is not a readable regular file")

	// The WAN connection settings (spec L1-M3-A02 §6.1).
	ErrInvalidNATSConnectTimeout = errors.New("config: invalid NATS_CONNECT_TIMEOUT")
	ErrInvalidNATSPingInterval   = errors.New("config: invalid NATS_PING_INTERVAL")
	ErrInvalidNATSMaxPingsOut    = errors.New("config: invalid NATS_MAX_PINGS_OUT")

	ErrInvalidInterval  = errors.New("config: invalid AGENT_HEARTBEAT_INTERVAL")
	ErrInvalidTailLines = errors.New("config: invalid DEFAULT_TAIL_LINES")

	ErrInvalidLogBatchMaxDelay   = errors.New("config: invalid LOG_BATCH_MAX_DELAY")
	ErrInvalidLogBatchMaxEntries = errors.New("config: invalid LOG_BATCH_MAX_ENTRIES")
	ErrInvalidLogBatchMaxBytes   = errors.New("config: invalid LOG_BATCH_MAX_BYTES")

	ErrInvalidStreamLease     = errors.New("config: invalid STREAM_LEASE_DEFAULT")
	ErrInvalidStreamIdleGrace = errors.New("config: invalid STREAM_IDLE_GRACE_PERIOD")
	ErrInvalidStreamMaxActive = errors.New("config: invalid STREAM_MAX_ACTIVE")

	ErrInvalidPublishQueueMaxBytes = errors.New("config: invalid AGENT_PUBLISH_QUEUE_MAX_BYTES")

	ErrInvalidStatsSampleInterval = errors.New("config: invalid STATS_SAMPLE_INTERVAL")

	ErrInvalidStatsWindowMaxContainers = errors.New("config: invalid STATS_WINDOW_MAX_CONTAINERS")

	// The archive collector's keys (spec L1-M8-A07 §6.1).
	ErrInvalidLogArchiveMaxContainers       = errors.New("config: invalid LOG_ARCHIVE_MAX_CONTAINERS")
	ErrInvalidLogArchiveBackfillConcurrency = errors.New("config: invalid LOG_ARCHIVE_BACKFILL_CONCURRENCY")
	ErrInvalidLogArchiveBackfillRate        = errors.New("config: invalid LOG_ARCHIVE_BACKFILL_RATE")
	ErrInvalidLogArchiveBackfillMaxAge      = errors.New("config: invalid LOG_ARCHIVE_BACKFILL_MAX_AGE")

	// The metrics publisher's keys (spec L2-M1-A01 §6.5).
	ErrInvalidMetricsResolution    = errors.New("config: invalid METRICS_RESOLUTION")
	ErrInvalidMetricsFlushInterval = errors.New("config: invalid METRICS_FLUSH_INTERVAL")
	ErrInvalidMetricsBufferBytes   = errors.New("config: invalid METRICS_BUFFER_BYTES")
)

// Config is the agent's validated configuration.
type Config struct {
	HostID, AgentID        string   // AgentID = HostID: the host id is the agent id (spec D9)
	NATSURLs               []string // NATS_URL split on ",", trimmed, empties dropped
	CredsFile              string   // NATS_CREDS_FILE: the identity's .creds path (spec L1-M1-X04 D7)
	TLSCert, TLSKey, TLSCA string
	TLSServerName          string // NATS_TLS_SERVER_NAME; empty = each URL's own host (spec L1-M1-A01 D8)
	TLSRequired            bool   // every NATS_URL entry is tls:// (true after any successful Load); drives natsclient.Options.TLSRequired
	// The WAN connection settings, carried into natsclient.Options (spec L1-M3-A02 §6.1).
	NATSConnectTimeout time.Duration // nats.Timeout: each connect attempt's dial, then connect-init incl. TLS
	NATSPingInterval   time.Duration // nats.PingInterval
	NATSMaxPingsOut    int           // nats.MaxPingsOutstanding
	HeartbeatInterval  time.Duration
	DefaultTailLines   int // log lines Docker replays before live output
	// The three log-batch flush limits, whichever fires first (MVP_SCOPE.md §5.1).
	LogBatchMaxDelay   time.Duration
	LogBatchMaxEntries int
	LogBatchMaxBytes   int // serialized bytes (spec MVP-M2-A06 D3)
	// The lease policy the stream registry runs on (MVP_SCOPE.md §5.1, §5 Q13).
	StreamLeaseDefault time.Duration
	StreamIdleGrace    time.Duration
	StreamMaxActive    int // max concurrent Docker source streams (spec MVP-M3-A10 D5)
	// PublishQueueMaxBytes bounds the per-stream publish queue in bytes; overflow drops the
	// oldest flushed batch and counts it (MVP_SCOPE.md §5 Q16; spec MVP-M3-A11 D6).
	PublishQueueMaxBytes int
	// StatsSampleInterval is the published stats cadence, one sample per interval per open
	// stats stream (MVP_SCOPE.md §5.1; spec MVP-M3-A12 D7).
	StatsSampleInterval time.Duration
	// StatsWindowMaxContainers caps the always-on stats sampler; 0 builds no sampler and every
	// stats lease opens its own Docker stream (L1_SCOPE.md §3.3.5; spec L1-M5-A04 D18).
	StatsWindowMaxContainers int
	// The archive collector (L1_SCOPE.md §3.3.6; spec L1-M8-A07 §6.1). LogArchiveMaxContainers 0
	// builds no collector: no events subscription, no state read, no archive read (D19).
	LogArchiveMaxContainers       int
	LogArchiveBackfillConcurrency int
	LogArchiveBackfillRate        int           // bytes per second
	LogArchiveBackfillMaxAge      time.Duration // 0 = no floor (D5)
	// The metrics publisher (L2_SCOPE.md §3.3.3; spec L2-M1-A01 §6.5). It is built only when
	// MetricsResolution and StatsWindowMaxContainers are both above 0 (cmd/agent, D7).
	MetricsResolution    time.Duration // 0 = off
	MetricsFlushInterval time.Duration
	MetricsBufferBytes   int
}

// Load reads the agent keys through getenv (os.Getenv in production). Every problem found
// is returned at once through errors.Join, so errors.Is matches each sentinel.
func Load(getenv func(string) string) (Config, error) {
	get := func(key string) string { return strings.TrimSpace(getenv(key)) }
	c := Config{
		HostID:        get(EnvHostID),
		CredsFile:     get(EnvNATSCredsFile),
		TLSCert:       get(EnvNATSTLSCert),
		TLSKey:        get(EnvNATSTLSKey),
		TLSCA:         get(EnvNATSTLSCA),
		TLSServerName: get(EnvNATSTLSServerName),
	}
	c.AgentID = c.HostID

	var errs []error
	if err := subjects.ValidateHostID(c.HostID); err != nil {
		errs = append(errs, fmt.Errorf("%s: %w", EnvHostID, err))
	}
	errs = append(errs, c.loadNATS(get(EnvNATSURL))...)

	// The WAN connection settings (scope §3.3.3, §5.1 :369-371; spec L1-M3-A02 §6.1).
	c.NATSConnectTimeout = DefaultNATSConnectTimeout
	if raw := get(EnvNATSConnectTimeout); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minNATSConnectTimeout || d > maxNATSConnectTimeout {
			errs = append(errs, fmt.Errorf("%w %q: want a duration with a unit, %v..%v",
				ErrInvalidNATSConnectTimeout, raw, minNATSConnectTimeout, maxNATSConnectTimeout))
		} else {
			c.NATSConnectTimeout = d
		}
	}

	c.NATSPingInterval = DefaultNATSPingInterval
	if raw := get(EnvNATSPingInterval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minNATSPingInterval || d > maxNATSPingInterval {
			errs = append(errs, fmt.Errorf("%w %q: want a duration with a unit, %v..%v",
				ErrInvalidNATSPingInterval, raw, minNATSPingInterval, maxNATSPingInterval))
		} else {
			c.NATSPingInterval = d
		}
	}

	c.NATSMaxPingsOut = DefaultNATSMaxPingsOut
	if raw := get(EnvNATSMaxPingsOut); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < minNATSMaxPingsOut || n > maxNATSMaxPingsOut {
			errs = append(errs, fmt.Errorf("%w %q: want an integer %d..%d",
				ErrInvalidNATSMaxPingsOut, raw, minNATSMaxPingsOut, maxNATSMaxPingsOut))
		} else {
			c.NATSMaxPingsOut = n
		}
	}

	c.HeartbeatInterval = DefaultHeartbeatInterval
	if raw := get(EnvHeartbeatInterval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%w %q: want a positive duration with a unit, e.g. 10s", ErrInvalidInterval, raw))
		}
		c.HeartbeatInterval = d
	}

	c.DefaultTailLines = DefaultTailLines
	if raw := get(EnvDefaultTailLines); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < minTailLines || n > maxTailLines {
			errs = append(errs, fmt.Errorf("%w %q: want an integer %d..%d (0 replays nothing)",
				ErrInvalidTailLines, raw, minTailLines, maxTailLines))
		} else {
			c.DefaultTailLines = n
		}
	}

	c.LogBatchMaxDelay = DefaultLogBatchMaxDelay
	if raw := get(EnvLogBatchMaxDelay); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minLogBatchDelay || d > maxLogBatchDelay {
			errs = append(errs, fmt.Errorf("%w %q: want a duration with a unit, %v..%v",
				ErrInvalidLogBatchMaxDelay, raw, minLogBatchDelay, maxLogBatchDelay))
		} else {
			c.LogBatchMaxDelay = d
		}
	}

	c.LogBatchMaxEntries = DefaultLogBatchMaxEntries
	if raw := get(EnvLogBatchMaxEntries); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < minLogBatchEntries || n > maxLogBatchEntries {
			errs = append(errs, fmt.Errorf("%w %q: want an integer %d..%d",
				ErrInvalidLogBatchMaxEntries, raw, minLogBatchEntries, maxLogBatchEntries))
		} else {
			c.LogBatchMaxEntries = n
		}
	}

	c.LogBatchMaxBytes = DefaultLogBatchMaxBytes
	if raw := get(EnvLogBatchMaxBytes); raw != "" {
		n, err := parseByteSize(raw)
		if err != nil || n < minLogBatchBytes || n > maxLogBatchBytes {
			errs = append(errs, fmt.Errorf("%w %q: want a binary byte size with a unit (B, KB, MB, GB), %d..%d bytes",
				ErrInvalidLogBatchMaxBytes, raw, minLogBatchBytes, maxLogBatchBytes))
		} else {
			c.LogBatchMaxBytes = n
		}
	}

	c.StreamLeaseDefault = DefaultStreamLease
	if raw := get(EnvStreamLeaseDefault); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minStreamLease || d > maxStreamLease {
			errs = append(errs, fmt.Errorf("%w %q: want a duration with a unit, %v..%v",
				ErrInvalidStreamLease, raw, minStreamLease, maxStreamLease))
		} else {
			c.StreamLeaseDefault = d
		}
	}

	c.StreamIdleGrace = DefaultStreamIdleGrace
	if raw := get(EnvStreamIdleGracePeriod); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minStreamIdleGrace || d > maxStreamIdleGrace {
			errs = append(errs, fmt.Errorf("%w %q: want a duration with a unit, %v..%v",
				ErrInvalidStreamIdleGrace, raw, minStreamIdleGrace, maxStreamIdleGrace))
		} else {
			c.StreamIdleGrace = d
		}
	}

	c.StreamMaxActive = DefaultStreamMaxActive
	if raw := get(EnvStreamMaxActive); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < minStreamMaxActive || n > maxStreamMaxActive {
			errs = append(errs, fmt.Errorf("%w %q: want an integer %d..%d",
				ErrInvalidStreamMaxActive, raw, minStreamMaxActive, maxStreamMaxActive))
		} else {
			c.StreamMaxActive = n
		}
	}

	c.PublishQueueMaxBytes = DefaultPublishQueueMaxBytes
	if raw := get(EnvPublishQueueMaxBytes); raw != "" {
		n, err := parseByteSize(raw)
		if err != nil || n < minPublishQueueBytes || n > maxPublishQueueBytes {
			errs = append(errs, fmt.Errorf("%w %q: want a binary byte size with a unit (B, KB, MB, GB), %d..%d bytes",
				ErrInvalidPublishQueueMaxBytes, raw, minPublishQueueBytes, maxPublishQueueBytes))
		} else {
			c.PublishQueueMaxBytes = n
		}
	}

	c.StatsSampleInterval = DefaultStatsSampleInterval
	sampleOK := true
	if raw := get(EnvStatsSampleInterval); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < minStatsSampleInterval || d > maxStatsSampleInterval {
			sampleOK = false
			errs = append(errs, fmt.Errorf("%w %q: want a duration with a unit, %v..%v",
				ErrInvalidStatsSampleInterval, raw, minStatsSampleInterval, maxStatsSampleInterval))
		} else {
			c.StatsSampleInterval = d
		}
	}

	c.StatsWindowMaxContainers = DefaultStatsWindowMaxContainers
	if raw := get(EnvStatsWindowMaxContainers); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < minStatsWindowMaxContainers || n > maxStatsWindowMaxContainers {
			errs = append(errs, fmt.Errorf("%w %q: want an integer, %d..%d (0 = off)",
				ErrInvalidStatsWindowMaxContainers, raw, minStatsWindowMaxContainers, maxStatsWindowMaxContainers))
		} else {
			c.StatsWindowMaxContainers = n
		}
	}

	errs = append(errs, c.loadLogArchive(get)...)
	errs = append(errs, c.loadMetrics(get, sampleOK)...)

	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	return c, nil
}

// loadLogArchive reads the archive collector's four keys (spec L1-M8-A07 §6.1). Every key is
// validated even at LOG_ARCHIVE_MAX_CONTAINERS=0, so a bad value never waits for the switch.
func (c *Config) loadLogArchive(get func(string) string) []error {
	var errs []error
	intKey := func(key string, def, lo, hi int, sentinel error, dst *int, note string) {
		*dst = def
		raw := get(key)
		if raw == "" {
			return
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n < lo || n > hi {
			errs = append(errs, fmt.Errorf("%w %q: want an integer, %d..%d%s", sentinel, raw, lo, hi, note))
			return
		}
		*dst = n
	}
	intKey(EnvLogArchiveMaxContainers, DefaultLogArchiveMaxContainers, minLogArchiveMaxContainers,
		maxLogArchiveMaxContainers, ErrInvalidLogArchiveMaxContainers, &c.LogArchiveMaxContainers, " (0 = off)")
	intKey(EnvLogArchiveBackfillConcurrency, DefaultLogArchiveBackfillConcurrency, minLogArchiveBackfillConcurrency,
		maxLogArchiveBackfillConcurrency, ErrInvalidLogArchiveBackfillConcurrency, &c.LogArchiveBackfillConcurrency, "")

	c.LogArchiveBackfillRate = DefaultLogArchiveBackfillRate
	if raw := get(EnvLogArchiveBackfillRate); raw != "" {
		n, err := parseByteSize(raw)
		if err != nil || n < minLogArchiveBackfillRate || n > maxLogArchiveBackfillRate {
			errs = append(errs, fmt.Errorf("%w %q: want bytes per second as a binary byte size (B, KB, MB, GB), %d..%d bytes",
				ErrInvalidLogArchiveBackfillRate, raw, minLogArchiveBackfillRate, maxLogArchiveBackfillRate))
		} else {
			c.LogArchiveBackfillRate = n
		}
	}

	if raw := get(EnvLogArchiveBackfillMaxAge); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || (d != 0 && (d < minLogArchiveBackfillMaxAge || d > maxLogArchiveBackfillMaxAge)) {
			errs = append(errs, fmt.Errorf("%w %q: want 0 or a Go duration, %v..%v",
				ErrInvalidLogArchiveBackfillMaxAge, raw, minLogArchiveBackfillMaxAge, maxLogArchiveBackfillMaxAge))
		} else {
			c.LogArchiveBackfillMaxAge = d
		}
	}
	return errs
}

// loadMetrics reads the metrics publisher's three keys (L2_SCOPE.md §3.3.3, §5.1; spec
// L2-M1-A01 §6.5, D5, D6, D9). Each is rejected, never clamped, and validated even at
// METRICS_RESOLUTION=0 or with the sampler off; the default resolution is validated exactly as a
// set one, and its error shows the effective value (D6). sampleOK is whether STATS_SAMPLE_INTERVAL
// parsed: when it did not, its own error is already reported and the multiple check is skipped.
func (c *Config) loadMetrics(get func(string) string, sampleOK bool) []error {
	var errs []error
	shown := func(raw string, def time.Duration) string {
		if raw == "" {
			return def.String() + " (the default)"
		}
		return raw
	}

	c.MetricsResolution = DefaultMetricsResolution
	rawRes := get(EnvMetricsResolution)
	resOK := true
	if rawRes != "" {
		d, err := time.ParseDuration(rawRes)
		resOK = err == nil
		c.MetricsResolution = d
	}
	if d := c.MetricsResolution; resOK && d != 0 {
		resOK = d >= minMetricsResolution && d <= maxMetricsResolution && d%time.Millisecond == 0 &&
			(!sampleOK || d%c.StatsSampleInterval == 0)
	}
	if !resOK {
		errs = append(errs, fmt.Errorf("%w %q: want 0 (off) or a Go duration %v..%v, whole milliseconds and a whole multiple of %s %v; set %s or %s",
			ErrInvalidMetricsResolution, shown(rawRes, DefaultMetricsResolution), minMetricsResolution, maxMetricsResolution,
			EnvStatsSampleInterval, c.StatsSampleInterval, EnvMetricsResolution, EnvStatsSampleInterval))
	}

	c.MetricsFlushInterval = DefaultMetricsFlushInterval
	rawFlush := get(EnvMetricsFlushInterval)
	flushOK := true
	if rawFlush != "" {
		d, err := time.ParseDuration(rawFlush)
		flushOK = err == nil && d >= minMetricsFlushInterval && d <= maxMetricsFlushInterval
		c.MetricsFlushInterval = d
	}
	switch {
	case !flushOK:
		errs = append(errs, fmt.Errorf("%w %q: want a Go duration, %v..%v",
			ErrInvalidMetricsFlushInterval, rawFlush, minMetricsFlushInterval, maxMetricsFlushInterval))
	case resOK && c.MetricsResolution > 0 && c.MetricsFlushInterval < c.MetricsResolution:
		errs = append(errs, fmt.Errorf("%w %q: want at least %s %v",
			ErrInvalidMetricsFlushInterval, shown(rawFlush, DefaultMetricsFlushInterval), EnvMetricsResolution, c.MetricsResolution))
	}

	c.MetricsBufferBytes = DefaultMetricsBufferBytes
	if raw := get(EnvMetricsBufferBytes); raw != "" {
		n, err := parseByteSize(raw)
		if err != nil || n < minMetricsBufferBytes || n > maxMetricsBufferBytes {
			errs = append(errs, fmt.Errorf("%w %q: want a binary byte size with a unit (B, KB, MB, GB), %d..%d bytes",
				ErrInvalidMetricsBufferBytes, raw, minMetricsBufferBytes, maxMetricsBufferBytes))
		} else {
			c.MetricsBufferBytes = n
		}
	}
	return errs
}

// loadNATS fills NATSURLs and TLSRequired from rawURL and validates the NATS transport and
// credential keys already on c (spec L1-M1-A01 §6.1; spec L1-M1-X04 §6.5). It never quotes a
// raw NATS_URL entry or wraps a url.Parse error, whose text embeds the raw input (G1, D9).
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
	if nTLS > 0 && c.TLSCA == "" { // D7: system roots are never used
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

// checkCAFile reads path and requires at least one PEM certificate in it (D6).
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
// .creds seed never enters config memory, nats.go reads the file at connect (D6, F9).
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
// userinfo at all: url.Redacted keeps the username, and a token URL is all username (D9). An
// entry with no host renders as <unparseable> like a parse failure: a scheme-less
// "user:pass@host" parses without error, with the username as its scheme and the password in
// Opaque, so stripping u.User alone would echo both.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "<unparseable>"
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host}).String()
}

// LogValue renders the configuration with every NATS URL stripped of userinfo (D15; Load
// already rejects userinfo, this is defence in depth). The .creds path is logged; its content
// never enters config memory.
func (c Config) LogValue() slog.Value {
	urls := make([]string, len(c.NATSURLs))
	for i, u := range c.NATSURLs {
		urls[i] = redactURL(u)
	}
	return slog.GroupValue(
		slog.String(logging.KeyHostID, c.HostID),
		slog.String(logging.KeyAgentID, c.AgentID),
		slog.Any("nats_urls", urls),
		slog.String("nats_creds_file", c.CredsFile),
		slog.String("nats_tls_cert", c.TLSCert),
		slog.String("nats_tls_key", c.TLSKey),
		slog.String("nats_tls_ca", c.TLSCA),
		slog.String("nats_tls_server_name", c.TLSServerName),
		slog.Bool("nats_tls_required", c.TLSRequired),
		slog.String("nats_connect_timeout", c.NATSConnectTimeout.String()),
		slog.String("nats_ping_interval", c.NATSPingInterval.String()),
		slog.Int("nats_max_pings_out", c.NATSMaxPingsOut),
		slog.String("heartbeat_interval", c.HeartbeatInterval.String()),
		slog.Int("default_tail_lines", c.DefaultTailLines),
		slog.String("log_batch_max_delay", c.LogBatchMaxDelay.String()),
		slog.Int("log_batch_max_entries", c.LogBatchMaxEntries),
		slog.Int("log_batch_max_bytes", c.LogBatchMaxBytes),
		slog.String("stream_lease_default", c.StreamLeaseDefault.String()),
		slog.String("stream_idle_grace_period", c.StreamIdleGrace.String()),
		slog.Int("stream_max_active", c.StreamMaxActive),
		slog.Int("agent_publish_queue_max_bytes", c.PublishQueueMaxBytes),
		slog.String("stats_sample_interval", c.StatsSampleInterval.String()),
		slog.Int("stats_window_max_containers", c.StatsWindowMaxContainers),
		slog.Int("log_archive_max_containers", c.LogArchiveMaxContainers),
		slog.Int("log_archive_backfill_concurrency", c.LogArchiveBackfillConcurrency),
		slog.Int("log_archive_backfill_rate", c.LogArchiveBackfillRate),
		slog.String("log_archive_backfill_max_age", c.LogArchiveBackfillMaxAge.String()),
		slog.String("metrics_resolution", c.MetricsResolution.String()),
		slog.String("metrics_flush_interval", c.MetricsFlushInterval.String()),
		slog.Int("metrics_buffer_bytes", c.MetricsBufferBytes),
	)
}
