package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/metrics"
)

// U15 (AC8; D19; L2-M1-B03 D12) — /health/live is always 200; /health/ready is 503 starting before
// the consume, not_ready naming the failing check (store unavailable, auth, read_only, stale; rollup
// unavailable; consumer stale; nats disconnected) with no error text, 200 when all are ok; /metrics
// serves the eighteen families.
func TestReadinessAndHandler(t *testing.T) {
	h := newHarness(t, nil)
	nc := h.connect("probe", nil, "")
	clock := time.Unix(1_795_000_000, 0)
	m := metrics.NewMetricsWriter()
	w, err := newWriter(testTuning(), idleRollup(), cleanupConfig{}, deps{Conn: nc, Store: newFakeStore(1000), Metrics: m, Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(handler(w, m.Registry))
	defer srv.Close()
	get := func(path string) (int, string) {
		resp, err := http.Get(srv.URL + path) //nolint:gosec // G107: a loopback test server
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	ready := func(step string, code int, status, check, value string) {
		t.Helper()
		got, body := get("/health/ready")
		var r struct {
			Status string            `json:"status"`
			Checks map[string]string `json:"checks"`
		}
		if err := json.Unmarshal([]byte(body), &r); err != nil || got != code || r.Status != status || r.Checks[check] != value ||
			strings.Contains(body, "secret-detail") {
			t.Errorf("%s: %d %s; want %d, status %s, %s=%s, no error text", step, got, body, code, status, check, value)
		}
	}
	probeOf := func(p *prober) func(probeResult) {
		return func(r probeResult) { p.mu.Lock(); p.last = r; p.mu.Unlock() }
	}
	probe, rollProbe := probeOf(w.prober), probeOf(w.rprober)
	fail := func(sentinel error) error { return fmt.Errorf("%w: secret-detail", sentinel) }

	if code, body := get("/health/live"); code != http.StatusOK || !strings.Contains(body, `"live"`) {
		t.Errorf("/health/live: %d %s", code, body)
	}
	ready("before the consume", 503, "starting", "consumer", "starting")
	w.consuming.Store(true)
	w.lastInfo.Store(clock.UnixNano())
	ready("no probe yet", 503, "not_ready", "store", "starting")
	probe(probeResult{started: clock, err: fail(metricstore.ErrUnavailable)})
	ready("store down", 503, "not_ready", "store", "unavailable")
	probe(probeResult{started: clock, err: fail(metricstore.ErrAuth)})
	ready("credentials refused", 503, "not_ready", "store", "auth")
	probe(probeResult{started: clock, epoch: 1, readOnly: true})
	ready("read-only", 503, "not_ready", "store", "read_only")
	probe(probeResult{started: clock.Add(-4 * time.Second), epoch: 1})
	ready("an old probe", 503, "not_ready", "store", "stale")
	probe(probeResult{started: clock, epoch: 1})
	ready("no rollup probe yet", 503, "not_ready", "rollup", "starting")
	rollProbe(probeResult{started: clock, err: fail(metricstore.ErrUnavailable)})
	ready("rollup tier down, the raw tier ok", 503, "not_ready", "rollup", "unavailable")
	rollProbe(probeResult{started: clock, epoch: 1})
	ready("all ok", 200, "ready", "rollup", "ok")
	w.lastInfo.Store(clock.Add(-16 * time.Second).UnixNano())
	ready("an old consumer info", 503, "not_ready", "consumer", "stale")
	w.lastInfo.Store(clock.UnixNano())
	nc.Close()
	ready("nats closed", 503, "not_ready", "nats", "disconnected")
	if code, _ := get("/health/live"); code != http.StatusOK {
		t.Errorf("/health/live while not ready: %d", code)
	}

	if code, body := get("/metrics"); code != http.StatusOK || strings.Count(body, "# TYPE metrics_writer_") != 18 {
		t.Errorf("/metrics: %d, %d families; want the eighteen", code, strings.Count(body, "# TYPE metrics_writer_"))
	}
}
