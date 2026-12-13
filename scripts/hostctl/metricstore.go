package main

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// The metric stores' and the writer's settings and secrets (spec L2-M1-I01 §6.3). init validates the
// thirteen central METRICSTORE_* and METRICS_* keys with its other inputs (D5: unset or empty = the
// .env.example default, every bad value named in one error, exit 2, nothing clamped), derives the
// free-disk floor in bytes that make up hands both stores (D6), and mints the stores' Basic Auth
// password and their delete/force-merge key (D9). Neither secret ever reaches stdout or stderr. The
// writer (L2-M1-B02..B04) and the client (L2-M1-B01) accept exactly these forms (R5).

const (
	metricstoreRawRetentionEnv    = "METRICSTORE_RAW_RETENTION"
	metricstoreRollupRetentionEnv = "METRICSTORE_ROLLUP_RETENTION"
	metricstoreMemoryPercentEnv   = "METRICSTORE_MEMORY_PERCENT"
	metricstoreMemoryLimitEnv     = "METRICSTORE_MEMORY_LIMIT"
	metricstoreMinFreeDiskEnv     = "METRICSTORE_MIN_FREE_DISK"
	metricstoreUsernameEnv        = "METRICSTORE_USERNAME"
	metricstoreQueryTimeoutEnv    = "METRICSTORE_QUERY_TIMEOUT"
	metricstoreMaxQueriesEnv      = "METRICSTORE_MAX_CONCURRENT_QUERIES"
	metricsWriterHTTPAddrEnv      = "METRICS_WRITER_HTTP_ADDR"
	metricsRollupResolutionEnv    = "METRICS_ROLLUP_RESOLUTION"
	metricsRollupDelayEnv         = "METRICS_ROLLUP_DELAY"
	metricsRemovedRetentionEnv    = "METRICS_REMOVED_RETENTION"
	metricsRollupMaxDiskEnv       = "METRICS_ROLLUP_MAX_DISK"

	metricstorePasswordName  = "metricstore_password" //nolint:gosec // G101: a file name, not a credential
	metricstorePasswordRel   = secretsDirName + "/" + metricstorePasswordName
	metricstoreDeleteKeyName = "metricstore_delete_key" //nolint:gosec // G101: a file name, not a credential
	metricstoreDeleteKeyRel  = secretsDirName + "/" + metricstoreDeleteKeyName

	metricstoreFloorFlag = "storage.minFreeDiskSpaceBytes"
)

var listenPort = regexp.MustCompile(`^[0-9]{1,5}$`)

// metricstoreSettings is what init derives from the keys: the floor in bytes both stores get (D6).
type metricstoreSettings struct {
	floorBytes int64
}

// metricstoreFromEnv validates the thirteen keys of spec L2-M1-I01 §6.3's table and the one cross-key
// rule (METRICS_ROLLUP_DELAY below METRICSTORE_RAW_RETENTION, checked only when both parse, so a bad
// retention is reported once under its own name). Every bad value is joined into one error.
func metricstoreFromEnv(env lookupEnv) (metricstoreSettings, error) {
	var s metricstoreSettings
	var errs []error
	value := func(key, def string) string {
		if v := env(key); v != "" {
			return v
		}
		return def
	}
	refuse := func(key, v, want string) { errs = append(errs, fmt.Errorf("%s %q: want %s", key, v, want)) }
	const retentionForm = "a whole number with d, w or y from 1d to 100y (a bare number, h, M or s is refused; the store does not start below 1d)"

	raw := value(metricstoreRawRetentionEnv, "30d")
	rawHours := retentionHoursOf(raw)
	if rawHours == 0 {
		refuse(metricstoreRawRetentionEnv, raw, retentionForm)
	}
	if v := value(metricstoreRollupRetentionEnv, "100y"); retentionHoursOf(v) == 0 {
		refuse(metricstoreRollupRetentionEnv, v, retentionForm)
	}
	if v := value(metricstoreMemoryPercentEnv, "20"); !wholeIn(v, 1, 100) {
		refuse(metricstoreMemoryPercentEnv, v, "a whole number 1-100")
	}
	if v := value(metricstoreMemoryLimitEnv, "0"); v != "0" && !bytesIn(v, 256<<20, 1024<<30) {
		refuse(metricstoreMemoryLimitEnv, v, "unset or 0 (no cap), or a whole number with B, KB, MB or GB (binary) from 256MB to 1024GB")
	}
	floor := value(metricstoreMinFreeDiskEnv, "1GB")
	if n, err := parseByteSize(floor); err == nil && n >= 64<<20 && n <= 1024<<30 {
		s.floorBytes = n
	} else {
		refuse(metricstoreMinFreeDiskEnv, floor, "a whole number with B, KB, MB or GB (binary, 1GB = 1073741824 bytes) from 64MB to 1024GB")
	}
	if v := value(metricstoreUsernameEnv, "metricstore"); !validStoreUser(v) {
		refuse(metricstoreUsernameEnv, v, "1-64 printable ASCII bytes without ':'")
	}
	if v := value(metricstoreQueryTimeoutEnv, "10s"); !durationIn(v, time.Second, 25*time.Second) {
		refuse(metricstoreQueryTimeoutEnv, v, "a Go duration from 1s to 25s")
	}
	if v := value(metricstoreMaxQueriesEnv, "8"); !wholeIn(v, 1, 8) {
		refuse(metricstoreMaxQueriesEnv, v, "a whole number 1-8 (half the stores' -search.maxConcurrentRequests=16)")
	}
	if v := value(metricsWriterHTTPAddrEnv, ":8082"); !validListenAddr(v) {
		refuse(metricsWriterHTTPAddrEnv, v, "[host]:port with a port 1-65535")
	}
	if v := value(metricsRollupResolutionEnv, "1m"); !durationIn(v, time.Minute, time.Hour) || mustDuration(v)%time.Minute != 0 {
		refuse(metricsRollupResolutionEnv, v, "a whole number of minutes from 1m to 60m")
	}
	delay := value(metricsRollupDelayEnv, "24h")
	if d, err := time.ParseDuration(delay); err != nil || d <= 0 {
		refuse(metricsRollupDelayEnv, delay, "a positive Go duration below METRICSTORE_RAW_RETENTION")
	} else if rawHours > 0 && d >= time.Duration(rawHours)*time.Hour {
		refuse(metricsRollupDelayEnv, delay, fmt.Sprintf("a Go duration below the raw tier's retention (%s=%s, %dh), "+
			"or no window is final before it leaves the raw tier", metricstoreRawRetentionEnv, raw, rawHours))
	}
	if v := value(metricsRemovedRetentionEnv, "0"); v != "0" && !durationIn(v, time.Hour, 876000*time.Hour) {
		refuse(metricsRemovedRetentionEnv, v, "0 (keep), or a Go duration from 1h to 876000h")
	}
	if v := value(metricsRollupMaxDiskEnv, "6GB"); v != "0" && !bytesIn(v, 64<<20, 65536<<30) {
		refuse(metricsRollupMaxDiskEnv, v, "0 (no budget), or a whole number with B, KB, MB or GB (binary) from 64MB to 65536GB")
	}
	return s, errors.Join(errs...)
}

// retentionHoursOf is a store retention in hours, or 0 unless it is <n>d|w|y from 1d to 100y.
func retentionHoursOf(v string) int64 {
	m := retentionValue.FindStringSubmatch(v)
	if m == nil {
		return 0
	}
	n, _ := strconv.ParseInt(m[1], 10, 64)
	if h := n * retentionHours[m[2]]; h >= 24 && h <= maxRetentionHours {
		return h
	}
	return 0
}

func wholeIn(v string, lo, hi int) bool {
	n, err := strconv.Atoi(v)
	return wholeNumber.MatchString(v) && err == nil && n >= lo && n <= hi
}

func bytesIn(v string, lo, hi int64) bool {
	n, err := parseByteSize(v)
	return err == nil && n >= lo && n <= hi
}

func durationIn(v string, lo, hi time.Duration) bool {
	d, err := time.ParseDuration(v)
	return err == nil && d >= lo && d <= hi
}

func mustDuration(v string) time.Duration {
	d, _ := time.ParseDuration(v)
	return d
}

// validStoreUser is the L1 client's Basic Auth user rule: 1-64 bytes, each 0x20-0x7E, no ':'.
func validStoreUser(v string) bool {
	if len(v) < 1 || len(v) > 64 || strings.Contains(v, ":") {
		return false
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x20 || v[i] > 0x7e {
			return false
		}
	}
	return true
}

// validListenAddr is [host]:port with a whole port 1-65535; 0 is refused because the healthcheck dials it.
func validListenAddr(v string) bool {
	_, port, err := net.SplitHostPort(v)
	n, perr := strconv.Atoi(port)
	return err == nil && listenPort.MatchString(port) && perr == nil && n >= 1 && n <= 65535
}

// metricstoreLines are init's metric store lines (§6.3): both secrets and the floor make up hands compose.
func metricstoreLines(s metricstoreSettings, passwordVerb, deleteKeyVerb string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "hostctl init: metricstore password %s (%s)\n", passwordVerb, metricstorePasswordRel)
	fmt.Fprintf(&b, "hostctl init: metricstore delete key %s (%s)\n", deleteKeyVerb, metricstoreDeleteKeyRel)
	fmt.Fprintf(&b, "hostctl init: metricstore floor -%s=%d\n", metricstoreFloorFlag, s.floorBytes)
	return b.String()
}
