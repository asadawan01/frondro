package metricstore

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// The keys FromEnv reads (L2_SCOPE.md §5.1). The forms are exactly hostctl init's (D-191, D6) and
// .env.example documents each one (D7).
const (
	EnvRawURL               = "METRICSTORE_RAW_URL"
	EnvRollupURL            = "METRICSTORE_ROLLUP_URL"
	EnvUsername             = "METRICSTORE_USERNAME"
	EnvPasswordFile         = "METRICSTORE_PASSWORD_FILE" //nolint:gosec // G101: an env key name, not a credential
	EnvQueryTimeout         = "METRICSTORE_QUERY_TIMEOUT"
	EnvMaxConcurrentQueries = "METRICSTORE_MAX_CONCURRENT_QUERIES"
)

// The delete and force-merge key's file: read only by NewDeleter, never by FromEnv.
const (
	EnvDeleteKeyFile     = "METRICSTORE_DELETE_KEY_FILE"         //nolint:gosec // G101: an env key name, not a credential
	DefaultDeleteKeyFile = "/run/secrets/metricstore_delete_key" //nolint:gosec // G101: a secret's path, not a secret
)

// DeleteKeyFile is the key file's path from lookup; unset or empty is the default.
func DeleteKeyFile(lookup func(string) (string, bool)) string {
	if v, ok := lookup(EnvDeleteKeyFile); ok && v != "" {
		return v
	}
	return DefaultDeleteKeyFile
}

// Defaults (scope §5.1, equal to the compose literals) and accepted ranges (D6). Out of range is an
// error, never a clamp.
const (
	DefaultRawURL               = "http://metricstore:8428"
	DefaultRollupURL            = "http://metricstore_rollup:8428"
	DefaultUsername             = "metricstore"
	DefaultPasswordFile         = "/run/secrets/metricstore_password" //nolint:gosec // G101: a secret's path, not a secret
	DefaultQueryTimeout         = 10 * time.Second
	DefaultMaxConcurrentQueries = 8

	minQueryTimeout, maxQueryTimeout = time.Second, 25 * time.Second
	minConcurrent, maxConcurrent     = 1, 8
	maxUsernameLen                   = 64
	maxSecretLen                     = 1024
	maxSecretFileSize                = 64 << 10 // read no more than this, whatever the file holds
)

// The accepted forms, as each error states them.
const (
	formURL      = "an absolute http or https URL with a host and no userinfo, query, fragment or path"
	formUsername = "1 to 64 printable ASCII bytes without ':'"
	formTimeout  = "a Go duration from 1s to 25s"
	formMax      = "a whole number 1-8"
)

// wholeNumber is hostctl's grammar (scripts/hostctl/logstore.go): 08 passes, +8, " 8" and 8.0 do not.
var wholeNumber = regexp.MustCompile(`^[0-9]{1,3}$`)

// Config is the client's configuration. Build it with FromEnv; the password is read from
// PasswordFile once and is never logged.
type Config struct {
	RawURL, RollupURL    string // scheme://host[:port], no trailing slash
	Username             string
	PasswordFile         string
	QueryTimeout         time.Duration // one deadline per HTTP request (D12)
	MaxConcurrentQueries int           // each tier's read pool in total (D8)

	password string
}

// FromEnv parses the client keys through lookup (os.LookupEnv in a binary). An unset or empty key
// takes its default. Every bad value is reported once, naming its key and form and never its
// value, in one joined ErrInvalidConfig error; nothing is clamped, and the Config is zero on error.
func FromEnv(lookup func(string) (string, bool)) (Config, error) {
	get := func(key, def string) string {
		if v, ok := lookup(key); ok && v != "" {
			return v
		}
		return def
	}
	var errs []error
	bad := func(key, want string) {
		errs = append(errs, fmt.Errorf("%w: %s must be %s", ErrInvalidConfig, key, want))
	}

	cfg := Config{Username: get(EnvUsername, DefaultUsername), PasswordFile: get(EnvPasswordFile, DefaultPasswordFile)}
	// A value that does not parse is reported here and replaced by its default, so check reports
	// each key once.
	var err error
	if cfg.RawURL, err = parseURL(get(EnvRawURL, DefaultRawURL)); err != nil {
		bad(EnvRawURL, formURL)
		cfg.RawURL = DefaultRawURL
	}
	if cfg.RollupURL, err = parseURL(get(EnvRollupURL, DefaultRollupURL)); err != nil {
		bad(EnvRollupURL, formURL)
		cfg.RollupURL = DefaultRollupURL
	}
	if cfg.QueryTimeout, err = time.ParseDuration(get(EnvQueryTimeout, DefaultQueryTimeout.String())); err != nil {
		bad(EnvQueryTimeout, formTimeout)
		cfg.QueryTimeout = DefaultQueryTimeout
	}
	if v := get(EnvMaxConcurrentQueries, strconv.Itoa(DefaultMaxConcurrentQueries)); wholeNumber.MatchString(v) {
		cfg.MaxConcurrentQueries, _ = strconv.Atoi(v)
	} else {
		bad(EnvMaxConcurrentQueries, formMax)
		cfg.MaxConcurrentQueries = DefaultMaxConcurrentQueries
	}
	errs = append(errs, cfg.check()...)
	if len(errs) == 0 {
		if cfg.password, err = readSecret(cfg.PasswordFile, EnvPasswordFile); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return cfg, nil
}

// check is the range half of FromEnv, also run by New and NewDeleter on a hand-built Config.
func (c Config) check() []error {
	var errs []error
	bad := func(key, want string) {
		errs = append(errs, fmt.Errorf("%w: %s must be %s", ErrInvalidConfig, key, want))
	}
	rawOK, rollupOK := validBase(c.RawURL), validBase(c.RollupURL)
	if !rawOK {
		bad(EnvRawURL, formURL)
	}
	if !rollupOK {
		bad(EnvRollupURL, formURL)
	}
	if rawOK && rollupOK && strings.EqualFold(c.RawURL, c.RollupURL) {
		// One URL for both tiers would put rollups into the 30-day tier (D7).
		errs = append(errs, fmt.Errorf("%w: %s and %s must name different stores", ErrInvalidConfig, EnvRawURL, EnvRollupURL))
	}
	if !validUsername(c.Username) {
		bad(EnvUsername, formUsername)
	}
	if c.PasswordFile == "" {
		bad(EnvPasswordFile, "a path")
	}
	if c.QueryTimeout < minQueryTimeout || c.QueryTimeout > maxQueryTimeout {
		bad(EnvQueryTimeout, formTimeout)
	}
	if c.MaxConcurrentQueries < minConcurrent || c.MaxConcurrentQueries > maxConcurrent {
		bad(EnvMaxConcurrentQueries, formMax)
	}
	return errs
}

// The writer's keys the backend reads too, for the reader's tier rule and the Metrics status card
// (spec L2-M2-B05 D8, §6.3). Compose passes the writer's own interpolations (I01 D22), and each
// grammar restates cmd/metrics-writer/config.go exactly (D-191): change both together.
const (
	EnvRawRetention     = "METRICSTORE_RAW_RETENTION"
	EnvRollupResolution = "METRICS_ROLLUP_RESOLUTION"
	EnvRollupMaxDisk    = "METRICS_ROLLUP_MAX_DISK"
	EnvWriterHTTPAddr   = "METRICS_WRITER_HTTP_ADDR"

	DefaultRawRetention     = 30 * 24 * time.Hour
	DefaultRollupResolution = time.Minute
	DefaultRollupMaxDisk    = uint64(6) << 30 // "6GB", binary (X01 D9)
	DefaultWriterHTTPAddr   = ":8082"
	WriterHost              = "metrics-writer" // the compose service name (spec L2-M2-B05 D31)

	minRawRetentionHours, maxRawRetentionHours = 24, 876000
	minRollupResolution, maxRollupResolution   = time.Minute, time.Hour
	minRollupMaxDisk, maxRollupMaxDisk         = int64(64) << 20, int64(65536) << 30
)

// The writer's grammars (cmd/metrics-writer/config.go; hostctl's forms).
var (
	rawRetentionForm  = regexp.MustCompile(`^([0-9]{1,7})([dwy])$`)
	rawRetentionHours = map[string]int64{"d": 24, "w": 168, "y": 8760}
	byteSizeForm      = regexp.MustCompile(`^([0-9]+)(B|KB|MB|GB)$`)
	byteSizeUnits     = map[string]int64{"B": 1, "KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30}
	listenPortForm    = regexp.MustCompile(`^[0-9]{1,5}$`)
)

// HistoryConfig is what the reader and the status route need of the writer's settings (D8).
type HistoryConfig struct {
	RawRetention     time.Duration // the tier rule's edge (D22)
	RollupResolution time.Duration // the rollup floor (D21, D22)
	RollupMaxDisk    uint64        // the budget in bytes; 0 = none (D7b)
	WriterURL        string        // "http://metrics-writer:<port>" (D31)
}

// HistoryFromEnv reads the four keys through lookup: each value is TrimSpace'd, and unset or empty
// takes its default. Every bad value is one ErrInvalidConfig naming its key and form, never its
// value, all joined; the HistoryConfig is zero on error.
func HistoryFromEnv(lookup func(string) (string, bool)) (HistoryConfig, error) {
	hc := HistoryConfig{RawRetention: DefaultRawRetention, RollupResolution: DefaultRollupResolution,
		RollupMaxDisk: DefaultRollupMaxDisk}
	port := DefaultWriterHTTPAddr[1:]
	var errs []error
	refuse := func(key, form string) {
		errs = append(errs, fmt.Errorf("%w: %s must be %s", ErrInvalidConfig, key, form))
	}
	value := func(key string) (string, bool) {
		raw, ok := lookup(key)
		raw = strings.TrimSpace(raw)
		return raw, ok && raw != ""
	}
	if raw, ok := value(EnvRawRetention); ok {
		h := int64(0)
		if m := rawRetentionForm.FindStringSubmatch(raw); m != nil {
			n, _ := strconv.ParseInt(m[1], 10, 64) // 1-7 digits: always parses
			h = n * rawRetentionHours[m[2]]
		}
		if h < minRawRetentionHours || h > maxRawRetentionHours {
			refuse(EnvRawRetention, "<n>d, <n>w or <n>y from 1d to 100y")
		} else {
			hc.RawRetention = time.Duration(h) * time.Hour
		}
	}
	if raw, ok := value(EnvRollupResolution); ok {
		if d, err := time.ParseDuration(raw); err != nil || !validRollupResolution(d) {
			refuse(EnvRollupResolution, "a whole number of minutes from 1m to 60m")
		} else {
			hc.RollupResolution = d
		}
	}
	if raw, ok := value(EnvRollupMaxDisk); ok {
		n, valid := parseByteSize(raw)
		switch {
		case raw == "0":
			hc.RollupMaxDisk = 0
		case !valid || n < minRollupMaxDisk || n > maxRollupMaxDisk:
			refuse(EnvRollupMaxDisk, "0 (no budget) or a whole number with B, KB, MB or GB (binary) from 64MB to 65536GB")
		default:
			hc.RollupMaxDisk = uint64(n)
		}
	}
	if raw, ok := value(EnvWriterHTTPAddr); ok {
		_, p, err := net.SplitHostPort(raw)
		n, perr := strconv.Atoi(p)
		if err != nil || !listenPortForm.MatchString(p) || perr != nil || n < 1 || n > 65535 {
			refuse(EnvWriterHTTPAddr, "[host]:port with a whole port from 1 to 65535")
		} else {
			port = p
		}
	}
	if len(errs) > 0 {
		return HistoryConfig{}, errors.Join(errs...)
	}
	hc.WriterURL = "http://" + net.JoinHostPort(WriterHost, port)
	return hc, nil
}

func validRawRetention(d time.Duration) bool {
	return d >= minRawRetentionHours*time.Hour && d <= maxRawRetentionHours*time.Hour
}

func validRollupResolution(d time.Duration) bool {
	return d >= minRollupResolution && d <= maxRollupResolution && d%time.Minute == 0
}

// parseByteSize is the writer's (and hostctl's): a positive whole number with a binary unit B, KB,
// MB or GB, any case; ok is false for anything else, an overflow included.
func parseByteSize(s string) (int64, bool) {
	m := byteSizeForm.FindStringSubmatch(strings.ToUpper(s))
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	unit := byteSizeUnits[m[2]]
	if err != nil || n <= 0 || n > math.MaxInt64/unit {
		return 0, false
	}
	return n * unit, true
}

// LogValue renders the configuration without the password.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("raw_url", c.RawURL),
		slog.String("rollup_url", c.RollupURL),
		slog.String("username", c.Username),
		slog.String("password_file", c.PasswordFile),
		slog.Duration("query_timeout", c.QueryTimeout),
		slog.Int("max_concurrent_queries", c.MaxConcurrentQueries),
	)
}

func validBase(s string) bool {
	u, err := parseURL(s)
	return err == nil && u == s
}

// parseURL is from logstore/config.go: the base URL without a trailing slash. The input is never
// echoed: a URL with userinfo would leak it.
func parseURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	switch {
	case err != nil:
		return "", err
	case u.Scheme != "http" && u.Scheme != "https", u.Host == "", u.Opaque != "":
		return "", errors.New("not an absolute http(s) URL with a host")
	case u.User != nil, u.RawQuery != "", u.ForceQuery, u.Fragment != "", u.RawFragment != "":
		return "", errors.New("userinfo, query or fragment")
	case u.Path != "" && u.Path != "/":
		return "", errors.New("a path")
	}
	return u.Scheme + "://" + u.Host, nil
}

// validUsername is hostctl's validStoreUser: 1-64 bytes, each 0x20-0x7E, no ':' (RFC 7617).
func validUsername(s string) bool {
	if len(s) < 1 || len(s) > maxUsernameLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e || s[i] == ':' {
			return false
		}
	}
	return true
}

// readSecret is from logstore/config.go: a readable regular file, trimmed on the right as the store
// trims it, holding 1-1024 bytes. Each error names key, the env key that set path, and never holds
// the file's content.
func readSecret(path, key string) (string, error) {
	bad := func(why string) error {
		return fmt.Errorf("%w: %s %s", ErrInvalidConfig, key, why)
	}
	fi, err := os.Stat(path)
	switch {
	case err != nil:
		return "", bad("is not a readable file")
	case !fi.Mode().IsRegular():
		return "", bad("is not a regular file")
	case fi.Size() > maxSecretFileSize:
		return "", bad("holds more than 1024 bytes")
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: operator-configured secret path
	if err != nil {
		return "", bad("is not a readable file")
	}
	p := strings.TrimRightFunc(string(data), unicode.IsSpace)
	if len(p) < 1 || len(p) > maxSecretLen {
		return "", bad("must hold 1 to 1024 bytes after trailing whitespace is trimmed")
	}
	return p, nil
}
