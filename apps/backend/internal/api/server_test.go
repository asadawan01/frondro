package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/asadawan01/frondro/packages/metrics"
)

type fakeDeps struct {
	natsUp           atomic.Bool
	jsCalls, cfCalls atomic.Int32
	jsErr, cfErr     error
	jsBlocks         bool
}

func (f *fakeDeps) deps(readyTimeout time.Duration) Deps {
	return Deps{
		Metrics:       metrics.NewBackend().Registry.Handler(),
		NATSConnected: f.natsUp.Load,
		JetStream: func(ctx context.Context) error {
			f.jsCalls.Add(1)
			if f.jsBlocks {
				<-ctx.Done()
				return ctx.Err()
			}
			return f.jsErr
		},
		Centrifugo: func(ctx context.Context) error {
			f.cfCalls.Add(1)
			if err := ctx.Err(); err != nil { // a probe started after the deadline fails
				return err
			}
			return f.cfErr
		},
		ReadyTimeout: readyTimeout,
	}
}

func do(t *testing.T, h http.Handler, method, path string) (*http.Response, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	res := rec.Result()
	b, _ := io.ReadAll(res.Body)
	return res, string(b)
}

// T5.1 — the routes, and readiness as the conjunction of every check: 503 names the failing
// check, JetStream is skipped (never called) while NATS is down, and no body carries error
// text (spec AC2, AC5, D17; invariant 2).
func TestHealthRoutes(t *testing.T) {
	const ready = `{"status":"ready","checks":{"config":"ok","nats":"ok","jetstream":"ok","centrifugo":"ok"}}`
	rows := []struct {
		name     string
		natsUp   bool
		cfErr    error
		status   int
		body     string
		jsCalled bool
	}{
		{"all_ok", true, nil, http.StatusOK, ready, true},
		{"centrifugo_fails", true, errors.New("secret-detail"), http.StatusServiceUnavailable,
			`{"status":"not_ready","checks":{"config":"ok","nats":"ok","jetstream":"ok","centrifugo":"fail"}}`, true},
		{"nats_down", false, nil, http.StatusServiceUnavailable,
			`{"status":"not_ready","checks":{"config":"ok","nats":"fail","jetstream":"skipped","centrifugo":"ok"}}`, false},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			f := &fakeDeps{cfErr: r.cfErr}
			f.natsUp.Store(r.natsUp)
			h := NewHandler(f.deps(0))

			res, body := do(t, h, http.MethodGet, "/health/ready")
			if res.StatusCode != r.status || strings.TrimSpace(body) != r.body || strings.Contains(body, "secret-detail") {
				t.Errorf("ready: %d %s, want %d %s", res.StatusCode, body, r.status, r.body)
			}
			if res.Header.Get("Content-Type") != "application/json" || res.Header.Get("Cache-Control") != "no-store" {
				t.Errorf("ready headers %v, want application/json and no-store", res.Header)
			}
			if called := f.jsCalls.Load() > 0; called != r.jsCalled {
				t.Errorf("JetStream probe called = %v, want %v", called, r.jsCalled)
			}
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				if res, _ := do(t, h, method, "/health/live"); res.StatusCode != http.StatusOK {
					t.Errorf("%s /health/live = %d, want 200", method, res.StatusCode)
				}
			}
			if _, body := do(t, h, http.MethodGet, "/health/live"); strings.TrimSpace(body) != `{"status":"live"}` {
				t.Errorf("live body %s", body)
			}
			if res, _ := do(t, h, http.MethodPost, "/health/ready"); res.StatusCode != http.StatusMethodNotAllowed {
				t.Errorf("POST /health/ready = %d, want 405", res.StatusCode)
			}
			res, body = do(t, h, http.MethodGet, "/metrics")
			if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != metrics.ContentType ||
				!strings.Contains(body, metrics.NATSNoResponderTotal) {
				t.Errorf("metrics: %d %q, want 200 with the backend registry\n%s", res.StatusCode, res.Header.Get("Content-Type"), body)
			}
		})
	}
}

// T5.2 — a hung JetStream probe cannot hold readiness past ReadyTimeout, and it does not
// starve the Centrifugo probe, which runs concurrently (spec AC2, D17; invariant 5).
func TestReadinessBoundedAndConcurrent(t *testing.T) {
	f := &fakeDeps{jsBlocks: true}
	f.natsUp.Store(true)
	h := NewHandler(f.deps(200 * time.Millisecond))
	start := time.Now()
	res, body := do(t, h, http.MethodGet, "/health/ready")
	if elapsed := time.Since(start); res.StatusCode != http.StatusServiceUnavailable || elapsed > 700*time.Millisecond {
		t.Errorf("ready: %d after %v, want 503 within 700ms", res.StatusCode, elapsed)
	}
	if !strings.Contains(body, `"jetstream":"fail"`) || !strings.Contains(body, `"centrifugo":"ok"`) || f.cfCalls.Load() != 1 {
		t.Errorf("body %s with %d Centrifugo calls, want jetstream fail and centrifugo ok from one call", body, f.cfCalls.Load())
	}
}
