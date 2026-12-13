package metricstore

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

const (
	metricsPath     = "/metrics"
	maxMetricsReply = 4 << 20 // a /metrics reply over it is ErrUnavailable (probe.go's cap)
)

// The families Usage reads: the record's five (measurements.md:361; F11) plus the start time.
const (
	familyDataSize  = "vm_data_size_bytes"
	familyFree      = "vm_free_disk_space_bytes"
	familyFloor     = "vm_free_disk_space_limit_bytes"
	familyReadOnly  = "vm_storage_is_read_only"
	familyIgnored   = "vm_rows_ignored_total"
	familyStart     = "vm_app_start_timestamp"
	reasonSmallTime = "small_timestamp"
	reasonBigTime   = "big_timestamp"

	// The flag family is display only (spec L2-M2-B05 §6.2): it never fails Usage.
	familyFlag    = "flag"
	flagRetention = "retentionPeriod"
)

// retentionFlagForm is the store's -retentionPeriod as Usage shows it; anything else shows as "".
var retentionFlagForm = regexp.MustCompile(`^[0-9]{1,9}[smhdwyM]?$`)

// Usage is one tier's disk and ingest figures (D15) and its start time. A required sample that is
// absent, repeated, negative or non-finite is ErrUnavailable, never a zero.
type Usage struct {
	DataBytes             uint64 // Σ vm_data_size_bytes{type=~"storage/.*|indexdb/.*"}
	FreeBytes             uint64 // vm_free_disk_space_bytes{path=…}
	FloorBytes            uint64 // vm_free_disk_space_limit_bytes{path=…}: below it the tier turns read-only
	ReadOnly              bool   // vm_storage_is_read_only{path=…} != 0
	IgnoredSmallTimestamp uint64 // vm_rows_ignored_total{reason="small_timestamp"}: older than the retention
	IgnoredBigTimestamp   uint64 // vm_rows_ignored_total{reason="big_timestamp"}: beyond now + futureRetention (2d)
	StartUnix             int64  // vm_app_start_timestamp: the store's start, Unix seconds; changes on every restart (spec L2-M1-B02 D2)
	Retention             string // flag{name="retentionPeriod"}'s value, e.g. "30d", "100y"; "" when absent, repeated or not ^[0-9]{1,9}[smhdwyM]?$ (display only, never required; spec L2-M2-B05 §6.2)
}

// Usage reads tier's /metrics with Basic Auth. It takes no read slot.
func (c *Client) Usage(ctx context.Context, tier Tier) (Usage, error) {
	if err := tier.Validate(); err != nil {
		return Usage{}, err
	}
	var u Usage
	r := request{op: "usage", tier: tier, method: http.MethodGet, path: metricsPath}
	err := c.send(ctx, r, func(body io.Reader) error {
		b, err := readCapped(body, maxMetricsReply, fmt.Errorf("%w: usage %s: the reply is over 4 MiB", ErrUnavailable, tier))
		if err != nil {
			return err
		}
		if u, err = parseUsage(b); err != nil {
			return fmt.Errorf("usage %s: %w", tier, err)
		}
		return nil
	})
	if err != nil {
		return Usage{}, err
	}
	return u, nil
}

// parseUsage reads the Prometheus text line by line, skipping comments and other families. No
// label value (the path) is kept, and no reply text reaches an error.
func parseUsage(body []byte) (Usage, error) {
	var (
		u                Usage
		data             float64
		storage, indexdb bool
		seen             = map[string]int{}
		retention        string
		retentions       int
	)
	missing := func(family string) error {
		return fmt.Errorf("%w: %s is absent, repeated or out of range", ErrUnavailable, family)
	}
	sc := bufio.NewScanner(bytes.NewReader(body))
	sc.Buffer(make([]byte, 0, 64<<10), maxMetricsReply)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		name := line
		if i := strings.IndexAny(line, "{ "); i >= 0 {
			name = line[:i]
		}
		switch name {
		case familyDataSize, familyFree, familyFloor, familyReadOnly, familyIgnored, familyStart:
		case familyFlag: // before the value-range refusal below: a flag line never errors
			if _, labels, _, _ := labeledSample(line); labelValue(labels, "name") == flagRetention {
				retention, retentions = labelValue(labels, "value"), retentions+1
			}
			continue
		default:
			continue
		}
		_, labels, v, ok := labeledSample(line)
		// Only the required samples are judged; another type or reason is skipped.
		dataType, reason := labelValue(labels, "type"), labelValue(labels, "reason")
		isStorage, isIndex := strings.HasPrefix(dataType, "storage/"), strings.HasPrefix(dataType, "indexdb/")
		switch {
		case name == familyDataSize && !isStorage && !isIndex,
			name == familyIgnored && reason != reasonSmallTime && reason != reasonBigTime:
			continue
		case !ok || v < 0 || v >= math.MaxInt64:
			return Usage{}, missing(name)
		}
		switch name {
		case familyDataSize:
			storage, indexdb, data = storage || isStorage, indexdb || isIndex, data+v
		case familyIgnored:
			if reason == reasonSmallTime {
				u.IgnoredSmallTimestamp = uint64(v)
			} else {
				u.IgnoredBigTimestamp = uint64(v)
			}
			seen[reason]++
		case familyFree:
			u.FreeBytes = uint64(v)
			seen[name]++
		case familyFloor:
			u.FloorBytes = uint64(v)
			seen[name]++
		case familyReadOnly:
			u.ReadOnly = v != 0
			seen[name]++
		case familyStart:
			u.StartUnix = int64(v)
			seen[name]++
		}
	}
	if sc.Err() != nil {
		return Usage{}, fmt.Errorf("%w: reading the reply", ErrUnavailable)
	}
	if !storage || !indexdb || data >= math.MaxInt64 {
		return Usage{}, missing(familyDataSize)
	}
	u.DataBytes = uint64(data)
	if u.StartUnix <= 0 {
		seen[familyStart] = 0 // the start time is a Unix second: 0 is no start
	}
	for _, req := range []string{familyFree, familyFloor, familyReadOnly, familyStart, reasonSmallTime, reasonBigTime} {
		if seen[req] != 1 {
			if strings.HasSuffix(req, "_timestamp") {
				req = familyIgnored + `{reason="` + req + `"}`
			}
			return Usage{}, missing(req)
		}
	}
	if retentions == 1 && retentionFlagForm.MatchString(retention) {
		u.Retention = retention
	}
	return u, nil
}

// labeledSample is from logstore/probe.go: it splits `name{k="v",…} value [timestamp]`, honouring
// \", \ and \n inside a quoted value. The label text is returned raw for labelValue, also when the
// value is not finite (ok is then false).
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
	return name, labels, v, err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) // labels kept to name a bad value
}

// labelValue is from logstore/probe.go: key's unescaped value in a raw label list, or "" when it
// is absent or the list is malformed.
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
