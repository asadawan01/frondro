package archive

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

// The archiver's keys (spec §6.9, D11). Out of range is an error naming the key, never a clamp.
const (
	EnvHTTPAddr        = "ARCHIVER_HTTP_ADDR"
	EnvMaxAckPending   = "ARCHIVER_MAX_ACK_PENDING"
	EnvPullMaxMessages = "ARCHIVER_PULL_MAX_MESSAGES"
	EnvAckWait         = "ARCHIVER_ACK_WAIT"
	EnvDurableWait     = "ARCHIVER_DURABLE_WAIT"
	EnvFlushInterval   = "ARCHIVER_FLUSH_INTERVAL"
	EnvFlushBytes      = "ARCHIVER_FLUSH_BYTES"
	EnvStateInterval   = "ARCHIVER_STATE_INTERVAL"
)

// ErrInvalidConfig wraps every ConfigFromEnv and New refusal.
var ErrInvalidConfig = errors.New("archive: invalid configuration")

// Defaults (spec §6.9). DurableWait is the ack rule for the store's default
// -inmemoryDataFlushInterval=5s; I12 sets 3s with 1s (H1).
const (
	DefaultHTTPAddr        = ":8081"
	DefaultMaxAckPending   = 2048
	DefaultPullMaxMessages = 256
	DefaultAckWait         = 30 * time.Second
	DefaultDurableWait     = 8 * time.Second
	DefaultFlushInterval   = time.Second
	DefaultFlushBytes      = 4 << 20
	DefaultStateInterval   = 2 * time.Second
)

// Constants, not configuration (spec §6.9).
const (
	maxHosts          = 1024             // lanes; beyond it a batch is Termed host_limit (D3)
	maxMarksPerHost   = 4096             // more than 2 streams × 512 live containers (D9)
	markIdleEviction  = 10 * time.Second // only an idle mark with no unacked item is evicted
	maxStateBytes     = 983_040          // the encoded document, under the 1 MiB max_payload (D17)
	ioTimeout         = 5 * time.Second  // probe, direct get and state publish
	visibilityDelay   = 2 * time.Second  // rows become searchable ~1 s after the 2xx (gotcha 3)
	retryBase         = 100 * time.Millisecond
	retryCap          = 5 * time.Second
	fenceMargin       = 2 * time.Second
	setupTimeout      = 10 * time.Second // a denied $JS.API request is a deadline (gotcha 4)
	infoInterval      = 5 * time.Second
	probeInterval     = time.Second // keeps readiness' view of the store fresh
	probeRetryDelay   = 500 * time.Millisecond
	readyInfoMaxAge   = 15 * time.Second
	readyProbeMaxAge  = 3 * time.Second
	stopGrace         = 7 * time.Second // Stop gives each lane DurableWait + this
	logEveryInterval  = time.Minute
	maxReconcilePages = 10_000 // 10 M rows: far above a full window of batches
)

// Config is the archiver's tuning. ConfigFromEnv enforces §6.9's bounds; New checks only sanity,
// so tests may go lower.
type Config struct {
	HTTPAddr                                           string
	MaxAckPending, PullMaxMessages, FlushBytes         int
	AckWait, DurableWait, FlushInterval, StateInterval time.Duration
}

// ConfigFromEnv parses §6.9's keys through lookup. An unset or empty key takes its default.
// Every bad value is reported at once, each naming its key.
func ConfigFromEnv(lookup func(string) (string, bool)) (Config, error) {
	get := func(key string) (string, bool) {
		v, ok := lookup(key)
		v = strings.TrimSpace(v)
		return v, ok && v != ""
	}
	var errs []error
	bad := func(key, want string) {
		errs = append(errs, fmt.Errorf("%w: %s must be %s", ErrInvalidConfig, key, want))
	}
	intKey := func(key string, def, lo, hi int) int {
		raw, ok := get(key)
		if !ok {
			return def
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n < lo || n > hi {
			bad(key, fmt.Sprintf("a whole number from %d to %d", lo, hi))
			return def
		}
		return n
	}
	durKey := func(key string, def, lo, hi time.Duration) time.Duration {
		raw, ok := get(key)
		if !ok {
			return def
		}
		d, err := time.ParseDuration(raw)
		if err != nil || d < lo || d > hi {
			bad(key, fmt.Sprintf("a Go duration from %v to %v", lo, hi))
			return def
		}
		return d
	}

	c := Config{HTTPAddr: DefaultHTTPAddr}
	if raw, ok := get(EnvHTTPAddr); ok {
		_, port, err := net.SplitHostPort(raw)
		if n, perr := strconv.Atoi(port); err != nil || perr != nil || n < 0 || n > 65535 {
			bad(EnvHTTPAddr, "host:port with a port from 0 to 65535")
		} else {
			c.HTTPAddr = raw
		}
	}
	c.MaxAckPending = intKey(EnvMaxAckPending, DefaultMaxAckPending, 64, 65536)
	c.PullMaxMessages = intKey(EnvPullMaxMessages, DefaultPullMaxMessages, 1, c.MaxAckPending)
	c.AckWait = durKey(EnvAckWait, DefaultAckWait, 10*time.Second, 5*time.Minute)
	c.DurableWait = durKey(EnvDurableWait, DefaultDurableWait, 3*time.Second, 60*time.Second)
	c.FlushInterval = durKey(EnvFlushInterval, DefaultFlushInterval, 100*time.Millisecond, 10*time.Second)
	c.StateInterval = durKey(EnvStateInterval, DefaultStateInterval, time.Second, 60*time.Second)
	c.FlushBytes = DefaultFlushBytes
	if raw, ok := get(EnvFlushBytes); ok {
		n, err := logstore.ParseBytes(raw)
		if err != nil || n < 64<<10 || n > 4<<20 {
			bad(EnvFlushBytes, "a byte size from 64KB to 4MB in binary units (B, KB, MB)")
		} else {
			c.FlushBytes = int(n)
		}
	}
	if c.DurableWait >= c.AckWait {
		bad(EnvDurableWait, "below "+EnvAckWait)
	}
	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return c, nil
}

// check is New's sanity half: every bound present and coherent, at any scale.
func (c Config) check() error {
	switch {
	case c.MaxAckPending < 1:
		return fmt.Errorf("%w: max_ack_pending %d", ErrInvalidConfig, c.MaxAckPending)
	case c.PullMaxMessages < 1 || c.PullMaxMessages > c.MaxAckPending:
		return fmt.Errorf("%w: pull_max_messages %d must be 1..%d", ErrInvalidConfig, c.PullMaxMessages, c.MaxAckPending)
	case c.FlushBytes < 1:
		return fmt.Errorf("%w: flush_bytes %d", ErrInvalidConfig, c.FlushBytes)
	case c.AckWait <= 0 || c.DurableWait <= 0 || c.FlushInterval <= 0 || c.StateInterval <= 0:
		return fmt.Errorf("%w: every duration must be positive", ErrInvalidConfig)
	case c.DurableWait >= c.AckWait:
		return fmt.Errorf("%w: durable_wait %v must be below ack_wait %v", ErrInvalidConfig, c.DurableWait, c.AckWait)
	}
	return nil
}
