package logstore

import (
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
	"unicode"
)

// The keys FromEnv reads; L1-M8-B25 and L1-M9-B26 call it, and .env.example documents them (D2).
const (
	EnvURL                  = "LOGSTORE_URL"
	EnvUsername             = "LOGSTORE_USERNAME"
	EnvPasswordFile         = "LOGSTORE_PASSWORD_FILE" //nolint:gosec // G101: an env key name, not a credential
	EnvQueryTimeout         = "LOGSTORE_QUERY_TIMEOUT"
	EnvMaxConcurrentQueries = "LOGSTORE_MAX_CONCURRENT_QUERIES"
	EnvExportMaxLines       = "LOGSTORE_EXPORT_MAX_LINES"
	EnvScanBudget           = "LOGSTORE_SCAN_BUDGET"
)

// The delete key's file (spec L1-M9-B28 D5): read by the backend only, through DeleteKeyFile and
// NewDeleter, never by FromEnv, because the archiver also calls FromEnv and holds no key (D4).
const (
	EnvDeleteKeyFile     = "LOGSTORE_DELETE_KEY_FILE"         //nolint:gosec // G101: an env key name, not a credential
	DefaultDeleteKeyFile = "/run/secrets/logstore_delete_key" //nolint:gosec // G101: a secret's path, not a secret
)

// DeleteKeyFile is the delete key file's path from lookup; unset or empty is the default.
func DeleteKeyFile(lookup func(string) (string, bool)) string {
	if v, ok := lookup(EnvDeleteKeyFile); ok && v != "" {
		return v
	}
	return DefaultDeleteKeyFile
}

// Defaults and accepted ranges (spec §6.3). Out of range is an error, never a clamp.
const (
	DefaultURL                  = "http://logstore:9428"
	DefaultUsername             = "logstore"
	DefaultPasswordFile         = "/run/secrets/logstore_password" //nolint:gosec // G101: a secret's path, not a secret
	DefaultQueryTimeout         = 10 * time.Second
	DefaultMaxConcurrentQueries = 8
	DefaultExportMaxLines       = 1_000_000
	DefaultScanBudget           = 768 << 20

	minQueryTimeout, maxQueryTimeout = time.Second, 120 * time.Second
	minConcurrent, maxConcurrent     = 1, 64
	minExportLines, maxExportLines   = 1000, 10_000_000
	minScanBudget, maxScanBudget     = 16 << 20, 64 << 30
	maxUsernameLen                   = 64
	maxPasswordLen                   = 1024
	maxPasswordFileSize              = 64 << 10 // read no more than this, whatever the file holds
)

// Config is the client's configuration. Build it with FromEnv; the password is read from
// PasswordFile once and is never logged.
type Config struct {
	URL                  string // scheme://host[:port], no trailing slash
	Username             string
	PasswordFile         string
	QueryTimeout         time.Duration
	MaxConcurrentQueries int
	ExportMaxLines       int
	ScanBudget           int64 // _msg bytes one request may scan under a search (D3)

	password string
}

// FromEnv parses spec §6.3's keys through lookup (os.LookupEnv in a binary). An unset or empty
// key takes its default. Every bad value is reported, each naming its key, and none is clamped.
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
	if cfg.URL, err = parseURL(get(EnvURL, DefaultURL)); err != nil {
		bad(EnvURL, "an absolute http or https URL with a host and no userinfo, query, fragment or path")
		cfg.URL = DefaultURL
	}
	if cfg.QueryTimeout, err = time.ParseDuration(get(EnvQueryTimeout, DefaultQueryTimeout.String())); err != nil {
		bad(EnvQueryTimeout, "a Go duration from 1s to 120s")
		cfg.QueryTimeout = DefaultQueryTimeout
	}
	if cfg.MaxConcurrentQueries, err = strconv.Atoi(get(EnvMaxConcurrentQueries, strconv.Itoa(DefaultMaxConcurrentQueries))); err != nil {
		bad(EnvMaxConcurrentQueries, "a whole number from 1 to 64")
		cfg.MaxConcurrentQueries = DefaultMaxConcurrentQueries
	}
	if cfg.ExportMaxLines, err = strconv.Atoi(get(EnvExportMaxLines, strconv.Itoa(DefaultExportMaxLines))); err != nil {
		bad(EnvExportMaxLines, "a whole number from 1000 to 10000000")
		cfg.ExportMaxLines = DefaultExportMaxLines
	}
	if cfg.ScanBudget, err = ParseBytes(get(EnvScanBudget, "768MB")); err != nil {
		bad(EnvScanBudget, "a byte size from 16MB to 64GB in binary units (B, KB, MB, GB)")
		cfg.ScanBudget = DefaultScanBudget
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

// check is the range half of FromEnv, also run by the constructors on a hand-built Config.
func (c Config) check() []error {
	var errs []error
	bad := func(key, want string) {
		errs = append(errs, fmt.Errorf("%w: %s must be %s", ErrInvalidConfig, key, want))
	}
	if u, err := parseURL(c.URL); err != nil || u != c.URL {
		bad(EnvURL, "an absolute http or https URL with a host and no userinfo, query, fragment or path")
	}
	if !validUsername(c.Username) {
		bad(EnvUsername, "1 to 64 bytes of printable ASCII without ':'")
	}
	if c.PasswordFile == "" {
		bad(EnvPasswordFile, "a path")
	}
	if c.QueryTimeout < minQueryTimeout || c.QueryTimeout > maxQueryTimeout {
		bad(EnvQueryTimeout, "a Go duration from 1s to 120s")
	}
	if c.MaxConcurrentQueries < minConcurrent || c.MaxConcurrentQueries > maxConcurrent {
		bad(EnvMaxConcurrentQueries, "a whole number from 1 to 64")
	}
	if c.ExportMaxLines < minExportLines || c.ExportMaxLines > maxExportLines {
		bad(EnvExportMaxLines, "a whole number from 1000 to 10000000")
	}
	if c.ScanBudget < minScanBudget || c.ScanBudget > maxScanBudget {
		bad(EnvScanBudget, "a byte size from 16MB to 64GB in binary units (B, KB, MB, GB)")
	}
	return errs
}

// LogValue renders the configuration without the password.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("url", c.URL),
		slog.String("username", c.Username),
		slog.String("password_file", c.PasswordFile),
		slog.Duration("query_timeout", c.QueryTimeout),
		slog.Int("max_concurrent_queries", c.MaxConcurrentQueries),
		slog.Int("export_max_lines", c.ExportMaxLines),
		slog.Int64("scan_budget", c.ScanBudget),
	)
}

// parseURL returns the base URL without a trailing slash. The input is never echoed: a URL with
// userinfo would leak it.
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

func validUsername(s string) bool {
	if len(s) < 1 || len(s) > maxUsernameLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e || s[i] == ':' { // RFC 7617: no colon in a user-id
			return false
		}
	}
	return true
}

// readSecret reads a readable regular file and trims its right side as the store does
// (strings.TrimRightFunc with unicode.IsSpace, spec §7). Each error names key, the env key that
// set path (L1-M9-B28 D5), and never holds the file's content.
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
	case fi.Size() > maxPasswordFileSize:
		return "", bad("holds more than 1024 bytes")
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: operator-configured secret path
	if err != nil {
		return "", bad("is not a readable file")
	}
	p := strings.TrimRightFunc(string(data), unicode.IsSpace)
	if len(p) < 1 || len(p) > maxPasswordLen {
		return "", bad("must hold 1 to 1024 bytes after trailing whitespace is trimmed")
	}
	return p, nil
}

// byteSize is the agent's byte grammar (apps/agent/internal/config/config.go parseByteSize),
// re-implemented because an internal package cannot be imported across binaries.
var (
	byteSize  = regexp.MustCompile(`^([0-9]+)(B|KB|MB|GB)$`)
	byteUnits = map[string]int64{"B": 1, "KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30}
)

// ParseBytes reads a positive whole number with a binary unit (B, KB, MB, GB), any case: the
// LOGSTORE_SCAN_BUDGET grammar, which ARCHIVER_FLUSH_BYTES shares (spec L1-M8-B25 §6.9).
func ParseBytes(raw string) (int64, error) {
	m := byteSize.FindStringSubmatch(strings.ToUpper(raw))
	if m == nil {
		return 0, errors.New("not a byte size")
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	unit := byteUnits[m[2]]
	if err != nil || n <= 0 || n > math.MaxInt64/unit {
		return 0, errors.New("not a positive byte size in range")
	}
	return n * unit, nil
}
