package logstore

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// L2 (L1-M8-B25 AC2; D6, §6.8) — Status reads the start epoch, read-only and the summed drop
// counters behind Basic Auth, and fails closed: no epoch or a reply at the cap is ErrUnavailable,
// 401 is ErrAuth, and no reply text reaches an error.
func TestProberStatus(t *testing.T) {
	const echo = "echoed-query-text"
	good := "# HELP x\nvm_app_start_timestamp 1763550000\nvm_app_uptime_seconds 12\n" +
		`vl_rows_dropped_total{reason="too_small_timestamp"} 3` + "\n" +
		`vl_rows_dropped_total{reason="too_big_timestamp"} 4` + "\n" +
		"vl_too_long_lines_skipped_total 5\nvl_storage_is_read_only 1\n"
	for _, c := range []struct {
		name   string
		status int
		body   string
		want   StoreStatus
		err    error
	}{
		{"parsed", 200, good, StoreStatus{StartUnix: 1763550000, ReadOnly: true, Dropped: 12}, nil},
		{"no epoch", 200, "vl_storage_is_read_only 0\n" + echo + " 1\n", StoreStatus{}, ErrUnavailable},
		{"refused", 401, echo, StoreStatus{}, ErrAuth},
		{"server error", 503, echo, StoreStatus{}, ErrUnavailable},
		{"over the cap", 200, "vm_app_start_timestamp 1\n" + strings.Repeat("#"+echo+"\n", maxMetricsBody/len(echo)), StoreStatus{}, ErrUnavailable},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if u, p, ok := r.BasicAuth(); r.URL.Path != "/metrics" || !ok || u != "logstore" || p != "pw" {
				w.WriteHeader(http.StatusTeapot)
				return
			}
			w.WriteHeader(c.status)
			_, _ = w.Write([]byte(c.body))
		}))
		p, err := NewProber(testConfig(t, srv.URL, "pw"))
		if err != nil {
			t.Fatal(err)
		}
		got, err := p.Status(t.Context())
		srv.Close()
		if got != c.want || !errors.Is(err, c.err) || (err != nil && strings.Contains(err.Error(), echo)) {
			t.Errorf("%s: %+v, %v; want %+v, %v without the reply text", c.name, got, err, c.want, c.err)
		}
	}
}

// T4 (L1-M9-W21 AC5; D5, §6.3) — Usage sums storage + indexdb only, keeps the three allowlisted
// flags, and never lets the path label or another flag's value (the store lists every flag, its
// Basic Auth username included, spec §7 F3) reach a field; a missing required sample fails closed.
func TestUsage(t *testing.T) {
	const secret = "sentinel-secret"
	const total = `vl_total_disk_space_bytes{path="/` + secret + `"} 100000` + "\n"
	body := "# HELP vl_data_size_bytes x\n" +
		`vl_data_size_bytes{type="storage"} 1072` + "\n" + `vl_data_size_bytes{type="indexdb"} 1203` + "\n" +
		`vl_data_size_bytes{type="storage/small"} 7777` + "\n" + total +
		`vl_free_disk_space_bytes{path="/` + secret + `"} 60000` + "\n" +
		`vl_max_disk_space_usage_bytes{path="/` + secret + `"} 80000` + "\n" +
		`vl_storage_is_read_only{path="/` + secret + `"} 1` + "\n" +
		`flag{name="retention.maxDiskUsagePercent", value="80", is_set="true"} 1` + "\n" +
		`flag{name="retentionPeriod", value="30d", is_set="true"} 1` + "\n" +
		`flag{name="memory.allowedPercent", value="10", is_set="true"} 1` + "\n" +
		`flag{name="httpAuth.username", value="` + secret + `\"}", is_set="true"} 1` + "\n" +
		"vm_allowed_memory_bytes 794840268\nprocess_memory_limit_bytes 7948402688\n"
	for _, c := range []struct {
		name string
		body string
		want Usage
		err  error
	}{
		{"parsed", body, Usage{DataBytes: 2275, TotalBytes: 100000, FreeBytes: 60000, MaxDiskBytes: 80000, ReadOnly: true,
			MaxDiskPercent: 80, Retention: "30d", MemoryPercent: 10, AllowedMemory: 794840268, MemoryLimit: 7948402688}, nil},
		{"no total disk", strings.Replace(body, total, "", 1), Usage{}, ErrUnavailable},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(c.body)) }))
		u, err := NewUsageReader(testConfig(t, srv.URL, "pw"))
		if err != nil {
			t.Fatal(err)
		}
		got, err := u.Usage(t.Context())
		srv.Close()
		if got != c.want || !errors.Is(err, c.err) || strings.Contains(fmt.Sprintf("%+v %v", got, err), secret) {
			t.Errorf("%s: %+v, %v; want %+v, %v, and no label or flag text", c.name, got, err, c.want, c.err)
		}
	}
}
