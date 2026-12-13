package main

import (
	"errors"
	"fmt"
	"math"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// The writer's keys (L2_SCOPE.md §5.1). Every other bound is a tuning constant below.
const (
	EnvHTTPAddr         = "METRICS_WRITER_HTTP_ADDR"
	EnvRollupResolution = "METRICS_ROLLUP_RESOLUTION"
	EnvRollupDelay      = "METRICS_ROLLUP_DELAY"
	EnvObsMetricsMaxAge = "OBS_METRICS_MAX_AGE"
	EnvRawRetention     = "METRICSTORE_RAW_RETENTION"
	EnvRemovedRetention = "METRICS_REMOVED_RETENTION"
	EnvRollupMaxDisk    = "METRICS_ROLLUP_MAX_DISK"
)

// Cleanup's defaults (spec L2-M1-B04 §6.1): keep, and the budget in the project's binary GB (D1).
const (
	DefaultRemovedRetention = time.Duration(0) // §5.1, 0 = keep
	DefaultRollupMaxDisk    = uint64(6) << 30  // §5.1 "6GB" = 6,442,450,944 B (X01 D9)
)

// The defaults, and the two named terms of METRICS_ROLLUP_DELAY's lower bound (spec L2-M1-B03 D1).
const (
	DefaultHTTPAddr         = ":8082"             // §5.1
	DefaultRollupResolution = time.Minute         // §5.1
	DefaultRollupDelay      = 24 * time.Hour      // §5.1
	DefaultObsMetricsMaxAge = 12 * time.Hour      // = OBS_METRICS.json max_age "12h" (P01 H4; TestObsMetricsMaxAgeDefaultIsCommitted)
	DefaultRawRetention     = 30 * 24 * time.Hour // §5.1, "30d"
	assumedBufferSpan       = 30 * time.Minute    // D1: L2_SCOPE.md §3.3.3 "default 4 MiB, about 30 min" (A01 R14/H4)
	rollupDelayMargin       = time.Hour           // D1
)

// ErrInvalidConfig wraps every ConfigFromEnv and newWriter refusal.
var ErrInvalidConfig = errors.New("metrics-writer: invalid configuration")

var (
	// listenPort is hostctl's form (scripts/hostctl/metricstore.go validListenAddr; D-191, spec D10).
	listenPort = regexp.MustCompile(`^[0-9]{1,5}$`)
	// retentionForm is hostctl's store retention form (scripts/hostctl/logstore.go retentionValue).
	retentionForm  = regexp.MustCompile(`^([0-9]{1,7})([dwy])$`)
	retentionHours = map[string]int64{"d": 24, "w": 168, "y": 8760}
	// byteSize is hostctl's parseByteSize grammar (scripts/hostctl/init.go; D-191), matched upper-cased.
	byteSize  = regexp.MustCompile(`^([0-9]+)(B|KB|MB|GB)$`)
	byteUnits = map[string]int64{"B": 1, "KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30}
)

// Config is the writer's environment.
type Config struct {
	HTTPAddr string
	Rollup   rollupConfig
	Cleanup  cleanupConfig
}

// cleanupConfig is what cleanup reads at run time (spec L2-M1-B04 §6.1). Zero is "off".
type cleanupConfig struct {
	RemovedRetention time.Duration // 0 = keep; else delete a removed container's series this long after its removal
	RollupMaxDisk    uint64        // the rollup tier's budget in bytes; 0 = no budget
}

func (c cleanupConfig) enabled() bool { return c.RemovedRetention > 0 || c.RollupMaxDisk > 0 }

// rollupConfig is what the rollup reads at run time (spec L2-M1-B03 §6.1). OBS_METRICS_MAX_AGE is
// validated for the delay's lower bound only and is not kept.
type rollupConfig struct {
	Resolution   time.Duration // R: windows (t − R, t], t a multiple of R since the epoch
	Delay        time.Duration // a window is final once its end is this old (D14)
	RawRetention time.Duration // the raw tier's -retentionPeriod: the skip-ahead's horizon (D20)
}

// ConfigFromEnv reads the writer's keys through lookup; unset or empty is the default. Each value
// must have exactly the form the other consumer accepts (D-191): METRICS_WRITER_HTTP_ADDR is
// host:port with a whole port 1-65535 (0 is refused: the healthcheck dials it); the rollup keys are
// spec L2-M1-B03 §6.1's; the cleanup keys are hostctl's (spec L2-M1-B04 §6.1), with no cross-key
// bound (D5). The delay's cross-key bounds (D1, D3) run only when every key they read parsed.
// Every refusal is joined, names the key and the rule, and never echoes the value.
func ConfigFromEnv(lookup func(string) (string, bool)) (Config, error) {
	c := Config{HTTPAddr: DefaultHTTPAddr, Rollup: rollupConfig{Resolution: DefaultRollupResolution,
		Delay: DefaultRollupDelay, RawRetention: DefaultRawRetention},
		Cleanup: cleanupConfig{RemovedRetention: DefaultRemovedRetention, RollupMaxDisk: DefaultRollupMaxDisk}}
	maxAge := DefaultObsMetricsMaxAge
	var errs []error
	refuse := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf("%w: "+format, append([]any{ErrInvalidConfig}, args...)...))
	}
	value := func(key string) (string, bool) {
		raw, ok := lookup(key)
		raw = strings.TrimSpace(raw)
		return raw, ok && raw != ""
	}
	if raw, ok := value(EnvHTTPAddr); ok {
		_, port, err := net.SplitHostPort(raw)
		n, perr := strconv.Atoi(port)
		if err != nil || !listenPort.MatchString(port) || perr != nil || n < 1 || n > 65535 {
			refuse("%s must be [host]:port with a whole port from 1 to 65535", EnvHTTPAddr)
		} else {
			c.HTTPAddr = raw
		}
	}
	if raw, ok := value(EnvRollupResolution); ok {
		if d, err := time.ParseDuration(raw); err != nil || d < time.Minute || d > time.Hour || d%time.Minute != 0 {
			refuse("%s must be a whole number of minutes from 1m to 60m", EnvRollupResolution)
		} else {
			c.Rollup.Resolution = d
		}
	}
	positive := func(key string, into *time.Duration) bool {
		raw, set := value(key)
		if !set {
			return true
		}
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			refuse("%s must be a positive Go duration", key)
			return false
		}
		*into = d
		return true
	}
	delayOK := positive(EnvRollupDelay, &c.Rollup.Delay)
	maxAgeOK := positive(EnvObsMetricsMaxAge, &maxAge)
	retentionOK := true
	if raw, ok := value(EnvRawRetention); ok {
		h := int64(0)
		if m := retentionForm.FindStringSubmatch(raw); m != nil {
			n, _ := strconv.ParseInt(m[1], 10, 64)
			h = n * retentionHours[m[2]]
		}
		if h < 24 || h > 876000 {
			refuse("%s must be <n>d, <n>w or <n>y from 1d to 100y", EnvRawRetention)
			retentionOK = false
		} else {
			c.Rollup.RawRetention = time.Duration(h) * time.Hour
		}
	}
	if lo := maxAge + assumedBufferSpan + rollupDelayMargin; delayOK && maxAgeOK && c.Rollup.Delay < lo {
		refuse("%s must be at least %v = %s + %v (the agent buffer's assumed span, scope §3.3.3) + %v margin, "+
			"or a late sample outlives its window", EnvRollupDelay, lo, EnvObsMetricsMaxAge, assumedBufferSpan, rollupDelayMargin)
	}
	t := defaultTuning()
	if hi := c.Rollup.RawRetention - t.RollupChunk - t.RollupRetentionGuard; delayOK && retentionOK && c.Rollup.Delay > hi {
		refuse("%s must be at most %v = %s − %v (one rollup step) − %v (the retention guard), "+
			"or a window leaves the raw tier before it is rolled", EnvRollupDelay, hi, EnvRawRetention, t.RollupChunk, t.RollupRetentionGuard)
	}
	if raw, ok := value(EnvRemovedRetention); ok {
		d, err := time.ParseDuration(raw)
		switch {
		case raw == "0":
			c.Cleanup.RemovedRetention = 0
		case err != nil || d < time.Hour || d > 876000*time.Hour:
			refuse("%s must be 0 (keep) or a Go duration from 1h to 876000h", EnvRemovedRetention)
		default:
			c.Cleanup.RemovedRetention = d
		}
	}
	if raw, ok := value(EnvRollupMaxDisk); ok {
		n, valid := parseByteSize(raw)
		switch {
		case raw == "0":
			c.Cleanup.RollupMaxDisk = 0
		case !valid || n < 64<<20 || n > 65536<<30:
			refuse("%s must be 0 (no budget) or a whole number with B, KB, MB or GB (binary) from 64MB to 65536GB", EnvRollupMaxDisk)
		default:
			c.Cleanup.RollupMaxDisk = uint64(n)
		}
	}
	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return c, nil
}

// parseByteSize is a copy of hostctl's (scripts/hostctl/init.go; change both together): a positive
// whole number with a binary unit B, KB, MB or GB, any case. ok is false for anything else.
func parseByteSize(s string) (int64, bool) {
	m := byteSize.FindStringSubmatch(strings.ToUpper(s))
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	unit := byteUnits[m[2]]
	if err != nil || n <= 0 || n > math.MaxInt64/unit {
		return 0, false
	}
	return n * unit, true
}

// check is newWriter's sanity half of cc (spec L2-M1-B04 §6.1): the forms are ConfigFromEnv's, so
// tests may use a budget below hostctl's 64MB.
func (cc cleanupConfig) check() error {
	if cc.RemovedRetention < 0 {
		return fmt.Errorf("%w: the removed-container retention must not be negative", ErrInvalidConfig)
	}
	return nil
}

// check is newWriter's sanity half of rc (D26): R a positive whole minute, the rest positive. The
// cross-key bounds are ConfigFromEnv's, so tests may use a short delay.
func (rc rollupConfig) check() error {
	if rc.Resolution <= 0 || rc.Resolution%time.Minute != 0 || rc.Delay <= 0 || rc.RawRetention <= 0 {
		return fmt.Errorf("%w: the rollup resolution must be a whole minute, its delay and raw retention positive", ErrInvalidConfig)
	}
	return nil
}

// tuning is every bound of the writer: named constants with their derivations (spec §6.2, D9), not
// configuration. newWriter checks sanity only, so tests may scale them down.
type tuning struct {
	DurableWait         time.Duration // W: 20 s = 2P + 3D + 1 s on the stores' -inmemoryDataFlushInterval=5s (derivation at defaultTuning; D-214)
	AckWait             time.Duration // ≥ W + one import (≤ 25 s) + margin (P01 H3)
	ProgressEvery       time.Duration // InProgress cadence for every unsettled item
	MaxAckPending       int           // the server window, shared by every host (P01 R4)
	PullMaxMessages     int           // the consume buffer
	MaxHosts            int           // lanes; beyond it a batch is Termed host_limit
	MaxRecords          int           // records per state document (metrics.proto:70)
	StateInterval       time.Duration // coalesced publish cadence (D3, P01 R5)
	ProbeInterval       time.Duration // each tier's Usage cadence, plus on demand
	IOTimeout           time.Duration // direct get, state publish, CONSUMER.INFO, one probe
	SetupTimeout        time.Duration // consumer create and the first info (a denied call is a timeout)
	InfoInterval        time.Duration // CONSUMER.INFO refresh and loss resolution
	ReadyInfoMaxAge     time.Duration
	ReadyProbeMaxAge    time.Duration
	RetryBase, RetryCap time.Duration // import, document-load and rollup backoff
	LossMargin          time.Duration // D4 horizon = AckWait + LossMargin
	MaxUnresolvedRanges int           // D4 gap ranges; the oldest is resolved as lost past it
	StopGrace           time.Duration // D27
	LogEvery            time.Duration // rate limit for repeated warnings

	// The rollup's (spec L2-M1-B03 §6.2). DurableWait also holds a rollup step's watermark: the
	// rollup tier pins the same -inmemoryDataFlushInterval=5s (docker-compose.yml, D7).
	RollupChunk          time.Duration // one step's span (D24): its largest export is (chunk + 2R) × 2 samples/s × 8 series, ≤ 172,800 < 1,000,000 (D-198)
	RollupJobContainers  int           // containers per job: one job's output ≤ 64 × 8 series × chunk/R points
	RollupJobBudget      time.Duration // a job starts no export after this: a host's ingest waits about this plus one export at most (D10)
	RollupSearchSlots    int           // rollup exports in flight, process-wide: D-192's writer search ≤ 8 leaves the rest to cleanup (CleanupSlots)
	RollupVisibleWait    time.Duration // a raw sample shows in export within about 10 s of its 2xx (measurements.md:365), × 3
	RollupRetentionGuard time.Duration // D20: no step reads within this of the raw tier's retention edge
	RollupImportBytes    int           // estimated JSON per rollup import: half of Import's 8 MiB (B01 D17)

	// Cleanup's (spec L2-M1-B04 §6.2, D22).
	CleanupEvery time.Duration // the retention scan's cadence: METRICS_REMOVED_RETENTION's smallest value is 1h; a pass that deleted merges its rollup months, so a month is merged at most 24×/day per host (D10)
	CleanupBatch int           // containers per retention pass, as RollupJobContainers: 3 store calls each, plus the pass's month merges
	CleanupSlots int           // cleanup store calls in flight, process-wide: D-192's writer search ≤ 8 minus RollupSearchSlots (D-210)
	BudgetSettle time.Duration // after a budget pass's merges are issued: ≥ 10× the measured merge-until-idle of 11.6 s for a day (measurements.md:204-206)
	BudgetLease  time.Duration // a claimed budget pass's bound before another lane may claim: 3 calls plus merges, each ≤ METRICSTORE_QUERY_TIMEOUT (≤ 25 s)
}

// defaultTuning is spec L2-M1-B02 §6.2's table; DurableWait is L2-M1-B07's (D-214; owner ruling
// 2026-11-24, docs/issues/metrics-durable-wait-too-short.md).
//
// DurableWait W bounds how long after a 2xx a write can still be lost to a SIGKILL of the store, on
// the pinned victoria-metrics v1.156.0. With P = pendingRowsFlushInterval = 2 s
// (lib/storage/raw_row.go) and D = -inmemoryDataFlushInterval = 5 s (lib/storage/partition.go):
// a row waits in a raw-rows shard until the first P tick at or after its deadline (≤ 2P), then in
// an in-memory part until the first D tick after its own D deadline (≤ 2D), one more D if the part
// is in a merge at that tick, and the file part's write (1 s): W = 2P + 3D + 1 s = 4 + 15 + 1 =
// 20 s. A new series' index entry (≤ 17 s) never binds. The common worst case is 14 s and the
// merge-skip case 19 s. W is coupled to the flag, which compose pins on both tiers and
// compose_stack_test.go guards (D18); never change one without the other.
func defaultTuning() tuning {
	return tuning{
		DurableWait:         20 * time.Second,
		AckWait:             60 * time.Second,
		ProgressEvery:       20 * time.Second,
		MaxAckPending:       1024,
		PullMaxMessages:     256,
		MaxHosts:            1024,
		MaxRecords:          4096,
		StateInterval:       2 * time.Second,
		ProbeInterval:       time.Second,
		IOTimeout:           5 * time.Second,
		SetupTimeout:        10 * time.Second,
		InfoInterval:        5 * time.Second,
		ReadyInfoMaxAge:     15 * time.Second,
		ReadyProbeMaxAge:    3 * time.Second,
		RetryBase:           100 * time.Millisecond,
		RetryCap:            5 * time.Second,
		LossMargin:          15 * time.Second,
		MaxUnresolvedRanges: 4096,
		StopGrace:           5 * time.Second,
		LogEvery:            time.Minute,

		RollupChunk:          time.Hour,
		RollupJobContainers:  64,
		RollupJobBudget:      2 * time.Second,
		RollupSearchSlots:    4,
		RollupVisibleWait:    30 * time.Second,
		RollupRetentionGuard: time.Hour,
		RollupImportBytes:    4 << 20,

		CleanupEvery: time.Hour,
		CleanupBatch: 64,
		CleanupSlots: 4,
		BudgetSettle: 2 * time.Minute,
		BudgetLease:  10 * time.Minute,
	}
}

// check is newWriter's sanity half: every bound positive and coherent, at any scale.
func (t tuning) check() error {
	for _, d := range []time.Duration{t.DurableWait, t.AckWait, t.ProgressEvery, t.StateInterval, t.ProbeInterval, t.IOTimeout,
		t.SetupTimeout, t.InfoInterval, t.ReadyInfoMaxAge, t.ReadyProbeMaxAge, t.RetryBase, t.RetryCap, t.LossMargin, t.StopGrace, t.LogEvery,
		t.RollupChunk, t.RollupJobBudget, t.RollupVisibleWait, t.RollupRetentionGuard, t.CleanupEvery, t.BudgetSettle, t.BudgetLease} {
		if d <= 0 {
			return fmt.Errorf("%w: every duration must be positive", ErrInvalidConfig)
		}
	}
	switch {
	case t.MaxAckPending < 1 || t.PullMaxMessages < 1 || t.PullMaxMessages > t.MaxAckPending:
		return fmt.Errorf("%w: pull_max_messages %d must be 1..max_ack_pending %d", ErrInvalidConfig, t.PullMaxMessages, t.MaxAckPending)
	case t.MaxHosts < 1 || t.MaxRecords < 1 || t.MaxUnresolvedRanges < 1:
		return fmt.Errorf("%w: max_hosts, max_records and max_unresolved_ranges must be at least 1", ErrInvalidConfig)
	case t.DurableWait >= t.AckWait:
		return fmt.Errorf("%w: durable_wait %v must be below ack_wait %v", ErrInvalidConfig, t.DurableWait, t.AckWait)
	case t.RollupSearchSlots < 1 || t.RollupJobContainers < 1 || t.CleanupSlots < 1 || t.CleanupBatch < 1:
		return fmt.Errorf("%w: rollup_search_slots, rollup_job_containers, cleanup_slots and cleanup_batch must be at least 1", ErrInvalidConfig)
	case t.RollupSearchSlots+t.CleanupSlots > 8:
		return fmt.Errorf("%w: rollup_search_slots %d and cleanup_slots %d must be ≤ 8 together (D-192)", ErrInvalidConfig, t.RollupSearchSlots, t.CleanupSlots)
	case t.RollupImportBytes <= 0 || t.RollupImportBytes > 8<<20:
		return fmt.Errorf("%w: rollup_import_bytes must be 1 byte..8 MiB (Import's cap)", ErrInvalidConfig)
	}
	return nil
}
