package logstore

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

// The store's own metrics the archiver's prober reads (spec L1-M8-B25 D6, §6.8; F9).
const (
	metricsPath    = "/metrics"
	maxMetricsBody = 4 << 20 // a reply that reaches this is refused, never truncated (fail closed)

	metricStart    = "vm_app_start_timestamp" // Unix seconds, captured once at process start
	metricReadOnly = "vl_storage_is_read_only"
	metricDropped  = "vl_rows_dropped_total" // one sample per reason, summed
	metricTooLong  = "vl_too_long_lines_skipped_total"
)

// StoreStatus is one reading of the store's /metrics. StartUnix is its epoch: a new value means
// the store restarted, and rows it held only in memory may be gone. Dropped is the sum of every
// rows-dropped sample and the too-long-lines counter, a running total that restarts with it.
type StoreStatus struct {
	StartUnix int64
	ReadOnly  bool
	Dropped   uint64
}

// Prober reads the store's status. It holds no state and no lock.
type Prober interface {
	Status(ctx context.Context) (StoreStatus, error)
}

type prober struct{ c *client }

// NewProber returns the /metrics prober, with the same Basic Auth as the Writer (F9: /metrics
// falls back to Basic Auth when the store sets no -metricsAuthKey).
func NewProber(cfg Config) (Prober, error) {
	c, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	return &prober{c: c}, nil
}

// Status GETs /metrics under ctx. A reply without the start timestamp, or one that reaches the
// 4 MiB cap, is ErrUnavailable; 401/403 is ErrAuth. The body is never logged or quoted.
func (p *prober) Status(ctx context.Context) (StoreStatus, error) {
	body, err := p.c.metrics(ctx, "status")
	if err != nil {
		return StoreStatus{}, err
	}
	return parseStatus(body)
}

// metrics GETs /metrics under ctx, shared by Status and Usage (spec L1-M9-W21 D20): 401/403 is
// ErrAuth, any other non-2xx or a reply that reaches the 4 MiB cap is ErrUnavailable, and the
// body is never quoted in an error.
func (c *client) metrics(ctx context.Context, op string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+metricsPath, nil)
	if err != nil {
		return "", fmt.Errorf("%w: %s: %v", ErrUnavailable, op, err)
	}
	req.SetBasicAuth(c.user, c.pass)
	resp, err := c.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("logstore: %s: %w", op, ctx.Err())
		}
		return "", fmt.Errorf("%w: %s: %v", ErrUnavailable, op, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, errBodyCap))
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return "", fmt.Errorf("%w: %s: status %d", ErrAuth, op, resp.StatusCode)
		}
		return "", fmt.Errorf("%w: %s: status %d", ErrUnavailable, op, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMetricsBody))
	switch {
	case err != nil:
		return "", fmt.Errorf("%w: %s: reading the reply: %v", ErrUnavailable, op, err)
	case len(body) >= maxMetricsBody:
		return "", fmt.Errorf("%w: %s: the reply reaches %d bytes", ErrUnavailable, op, maxMetricsBody)
	}
	return string(body), nil
}

// parseStatus reads the Prometheus text format line by line; comments and other families are
// skipped.
func parseStatus(body string) (StoreStatus, error) {
	var st StoreStatus
	start := false
	sc := bufio.NewScanner(strings.NewReader(body))
	sc.Buffer(make([]byte, 0, 64<<10), maxMetricsBody)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		name, value, ok := sample(line)
		if !ok {
			continue
		}
		switch name {
		case metricStart:
			if value < 0 || value > math.MaxInt64/2 {
				return StoreStatus{}, malformedStatus(metricStart)
			}
			st.StartUnix, start = int64(value), true
		case metricReadOnly:
			st.ReadOnly = value != 0
		case metricDropped, metricTooLong:
			if value > 0 {
				st.Dropped += uint64(value)
			}
		}
	}
	if !start {
		return StoreStatus{}, fmt.Errorf("%w: status: no %s in the reply", ErrUnavailable, metricStart)
	}
	return st, nil
}

// sample splits `name{labels} value [timestamp]` into the family name and the value.
func sample(line string) (string, float64, bool) {
	name, rest := line, ""
	if i := strings.IndexAny(line, "{ "); i >= 0 {
		name, rest = line[:i], line[i:]
	}
	if strings.HasPrefix(rest, "{") {
		end := strings.LastIndexByte(rest, '}')
		if end < 0 {
			return "", 0, false
		}
		rest = rest[end+1:]
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return "", 0, false
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return "", 0, false
	}
	return name, v, true
}

func malformedStatus(what string) error {
	return fmt.Errorf("%w: status: malformed %s", ErrUnavailable, what)
}

// The store's own metrics the admin Archive status card reads (spec L1-M9-W21 D5, D6, §6.3;
// measured on v1.54.0, spec §7 F1–F4).
const (
	metricDataSize   = "vl_data_size_bytes" // type="storage" + type="indexdb"; other types ignored
	metricTotalDisk  = "vl_total_disk_space_bytes"
	metricFreeDisk   = "vl_free_disk_space_bytes"
	metricMaxDisk    = "vl_max_disk_space_usage_bytes" // pct × total in percent mode (F2)
	metricAllowedMem = "vm_allowed_memory_bytes"
	metricMemLimit   = "process_memory_limit_bytes"
	metricFlag       = "flag" // every flag is listed (F3), so only the three below are ever read

	flagMaxDiskPercent = "retention.maxDiskUsagePercent"
	flagRetention      = "retentionPeriod"
	flagMemoryPercent  = "memory.allowedPercent"
)

var retentionGrammar = regexp.MustCompile(`^[0-9]{1,7}[smhdwMy]?$`)

// Usage is one reading of the store's /metrics for the admin status card (spec L1-M9-W21 D5, D6).
type Usage struct {
	DataBytes                  uint64 // vl_data_size_bytes{type="storage"} + {type="indexdb"}
	TotalBytes, FreeBytes      uint64 // vl_total_disk_space_bytes, vl_free_disk_space_bytes
	MaxDiskBytes               uint64 // vl_max_disk_space_usage_bytes (pct × total in percent mode)
	ReadOnly                   bool   // vl_storage_is_read_only != 0
	MaxDiskPercent             int    // flag retention.maxDiskUsagePercent; 0 = bytes mode
	Retention                  string // flag retentionPeriod, verbatim when it matches the grammar, else ""
	MemoryPercent              int    // flag memory.allowedPercent
	AllowedMemory, MemoryLimit uint64 // vm_allowed_memory_bytes, process_memory_limit_bytes; 0 if absent
}

// UsageReader reads the store's size, disk and effective settings. It holds no state and no lock.
type UsageReader interface {
	Usage(ctx context.Context) (Usage, error)
}

type usageReader struct{ c *client }

// NewUsageReader returns the /metrics usage reader, with the same Basic Auth as NewProber (F9).
func NewUsageReader(cfg Config) (UsageReader, error) {
	c, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	return &usageReader{c: c}, nil
}

// Usage GETs /metrics under ctx. A required sample that is absent is ErrUnavailable, never a zero
// (D5); the body, the path label and every flag outside the allowlist are never kept or quoted.
func (u *usageReader) Usage(ctx context.Context) (Usage, error) {
	body, err := u.c.metrics(ctx, "usage")
	if err != nil {
		return Usage{}, err
	}
	return parseUsage(body)
}

func parseUsage(body string) (Usage, error) {
	var u Usage
	seen := map[string]bool{}
	sc := bufio.NewScanner(strings.NewReader(body))
	sc.Buffer(make([]byte, 0, 64<<10), maxMetricsBody)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		name, labels, value, ok := labeledSample(line)
		if !ok {
			continue
		}
		switch name {
		case metricDataSize:
			if t := labelValue(labels, "type"); t == "storage" || t == "indexdb" {
				u.DataBytes += byteCount(value)
				seen[metricDataSize+"/"+t] = true
			}
		case metricTotalDisk:
			u.TotalBytes, seen[name] = byteCount(value), true
		case metricFreeDisk:
			u.FreeBytes, seen[name] = byteCount(value), true
		case metricMaxDisk:
			u.MaxDiskBytes, seen[name] = byteCount(value), true
		case metricReadOnly:
			u.ReadOnly, seen[name] = value != 0, true
		case metricAllowedMem:
			u.AllowedMemory = byteCount(value)
		case metricMemLimit:
			u.MemoryLimit = byteCount(value)
		case metricFlag:
			switch labelValue(labels, "name") {
			case flagMaxDiskPercent:
				u.MaxDiskPercent = wholePercent(labelValue(labels, "value"))
			case flagRetention:
				if v := labelValue(labels, "value"); retentionGrammar.MatchString(v) {
					u.Retention = v
				}
			case flagMemoryPercent:
				u.MemoryPercent = wholePercent(labelValue(labels, "value"))
			}
		}
	}
	for _, req := range []string{metricDataSize + "/storage", metricTotalDisk, metricFreeDisk, metricMaxDisk, metricReadOnly} {
		if !seen[req] {
			return Usage{}, fmt.Errorf("%w: usage: no %s in the reply", ErrUnavailable, req)
		}
	}
	return u, nil
}

// labeledSample splits `name{k="v",…} value [timestamp]`, honouring \", \ and \n inside a quoted
// value. The label text is returned raw for labelValue; nothing is unescaped until asked for.
func labeledSample(line string) (name, labels string, value float64, ok bool) {
	name, rest := line, ""
	if i := strings.IndexAny(line, "{ "); i >= 0 {
		name, rest = line[:i], line[i:]
	}
	if strings.HasPrefix(rest, "{") {
		end, inQuote := -1, false
		for i := 1; i < len(rest) && end < 0; i++ {
			switch c := rest[i]; {
			case inQuote && c == '\\':
				i++
			case c == '"':
				inQuote = !inQuote
			case !inQuote && c == '}':
				end = i
			}
		}
		if end < 0 {
			return "", "", 0, false
		}
		labels, rest = rest[1:end], rest[end+1:]
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return "", "", 0, false
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return "", "", 0, false
	}
	return name, labels, v, true
}

// labelValue returns key's unescaped value in a raw label list, or "" when it is absent or the
// list is malformed.
func labelValue(labels, key string) string {
	for s := labels; s != ""; {
		s = strings.TrimLeft(s, " ,")
		eq := strings.IndexByte(s, '=')
		if eq < 0 || eq+1 >= len(s) || s[eq+1] != '"' {
			return ""
		}
		k := strings.TrimSpace(s[:eq])
		var b strings.Builder
		i := eq + 2
		for ; i < len(s) && s[i] != '"'; i++ {
			if s[i] == '\\' && i+1 < len(s) {
				i++
				switch s[i] {
				case 'n':
					b.WriteByte('\n')
				default:
					b.WriteByte(s[i])
				}
				continue
			}
			b.WriteByte(s[i])
		}
		if i >= len(s) {
			return ""
		}
		if k == key {
			return b.String()
		}
		s = s[i+1:]
	}
	return ""
}

// byteCount converts a sample to bytes: negative is 0, beyond uint64 is its maximum.
func byteCount(v float64) uint64 {
	switch {
	case v <= 0:
		return 0
	case v >= math.MaxUint64:
		return math.MaxUint64
	default:
		return uint64(v)
	}
}

// wholePercent parses a whole number 0–100; anything else is 0, which is not an error (§6.3).
func wholePercent(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > 100 {
		return 0
	}
	return n
}
