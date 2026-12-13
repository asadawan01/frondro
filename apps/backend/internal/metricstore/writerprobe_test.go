package metricstore

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

// writerFixture is the writer's /metrics as packages/metrics prints it, with a host label the probe
// must skip and a marker no error may carry.
const writerFixture = `# HELP metrics_writer_rollup_budget_exceeded 1 while the rollup tier is over METRICS_ROLLUP_MAX_DISK.
# TYPE metrics_writer_rollup_budget_exceeded gauge
metrics_writer_rollup_budget_exceeded 1
# TYPE metrics_writer_rollup_gap_windows_total counter
metrics_writer_rollup_gap_windows_total{host_id="host_a"} 3
metrics_writer_rollup_gap_windows_total{host_id="host_b"} 0
metrics_writer_rollup_gap_windows_total{host_id="marker.bad host"} 9
metrics_writer_rollup_lag_seconds{host_id="host_a"} 90000
`

// T6 (L2-M2-B05 AC5; D7c, §6.6) — the probe reads the budget gauge and the gaps per valid host; an
// absent, repeated or non-finite gauge, a non-2xx reply and an over-cap reply are ErrUnavailable,
// and no error carries reply text.
func TestWriterProbe(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		body   string
		want   *WriterStatus
	}{
		{"ok", 200, writerFixture, &WriterStatus{BudgetExceeded: true, GapWindows: map[string]uint64{"host_a": 3, "host_b": 0}}},
		{"gauge 0, no gaps", 200, "metrics_writer_rollup_budget_exceeded 0\n", &WriterStatus{GapWindows: map[string]uint64{}}},
		{"gauge absent", 200, strings.Replace(writerFixture, "\nmetrics_writer_rollup_budget_exceeded 1\n", "\n", 1), nil},
		{"gauge repeated", 200, writerFixture + "metrics_writer_rollup_budget_exceeded 0\n", nil},
		{"gauge NaN", 200, strings.Replace(writerFixture, "\nmetrics_writer_rollup_budget_exceeded 1\n", "\nmetrics_writer_rollup_budget_exceeded NaN\n", 1), nil},
		{"status 503", 503, "marker " + writerFixture, nil},
		{"over 4 MiB", 200, writerFixture + strings.Repeat("# marker padding\n", maxMetricsReply/17+1), nil},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/metrics" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(c.status)
			_, _ = w.Write([]byte(c.body))
		}))
		got, err := NewWriterProbe(srv.URL).Status(t.Context())
		srv.Close()
		switch {
		case c.want != nil && (err != nil || !reflect.DeepEqual(got, *c.want)):
			t.Errorf("%s: %+v, %v; want %+v", c.name, got, err, *c.want)
		case c.want == nil && (!errors.Is(err, ErrUnavailable) || strings.Contains(err.Error(), "marker")):
			t.Errorf("%s: %+v, %v; want ErrUnavailable without reply text", c.name, got, err)
		}
	}
}
