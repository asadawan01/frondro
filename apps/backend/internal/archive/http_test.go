package archive

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/packages/metrics"
)

// U13 (AC8; D12) — under the committed grants minus $JS.API.INFO, readiness is 503 "starting"
// through the fence, 200 once consuming with the store up, and 503 when the prober fails or the
// store is read-only; /health/live is 200 throughout and no request is refused.
func TestReadinessWithoutAccountInfo(t *testing.T) {
	h, store := newHarness(t, nil), newFakeStore()
	g := natsgrants.Grants{Publish: slices.DeleteFunc(slices.Clone(h.grants.Publish), func(s string) bool { return s == "$JS.API.INFO" }),
		Subscribe: h.grants.Subscribe}
	if len(g.Publish) != len(h.grants.Publish)-1 {
		t.Fatalf("the committed archiver grants hold no $JS.API.INFO to remove: %v", h.grants.Publish)
	}
	// One message left pending by a "previous run", so the start fences.
	cfg := testConfig()
	cfg.AckWait = time.Second
	cons, err := h.js.CreateOrUpdateConsumer(context.Background(), StreamArchive, natsjs.ConsumerConfig{Durable: ConsumerArchiver,
		AckPolicy: natsjs.AckExplicitPolicy, AckWait: cfg.AckWait, MaxAckPending: cfg.MaxAckPending, MaxDeliver: -1})
	if err != nil {
		t.Fatal(err)
	}
	h.send(batch("host_a", cid(1), entries(100, 2, stdout)))
	if msgs, err := cons.Fetch(1); err != nil {
		t.Fatal(err)
	} else {
		for range msgs.Messages() {
		}
	}

	m := metrics.NewArchiver()
	a, err := New(cfg, Deps{Conn: h.archiverConn(&g), Writer: store, Reader: store, Store: store, Metrics: m, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Stop(context.Background()) })
	srv := httptest.NewServer(Handler(a, m.Registry))
	t.Cleanup(srv.Close)
	get := func(path string) (int, map[string]any) {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, body
	}
	expect := func(what string, code int, status, storeCheck string) {
		t.Helper()
		await(t, 5*time.Second, what, func() bool {
			c, body := get("/health/ready")
			live, _ := get("/health/live")
			if live != http.StatusOK {
				t.Fatalf("/health/live %d during %s", live, what)
			}
			checks, _ := body["checks"].(map[string]any)
			return c == code && body["status"] == status && (storeCheck == "" || checks["store"] == storeCheck)
		})
	}
	expect("the fence", http.StatusServiceUnavailable, "starting", "")
	expect("consuming with the store up", http.StatusOK, "ready", "ok")
	store.set(func(f *fakeStore) { f.probeErr = true })
	expect("a failing prober", http.StatusServiceUnavailable, "not_ready", checkUnavailable)
	store.set(func(f *fakeStore) { f.probeErr, f.readOnly = false, true })
	expect("a read-only store", http.StatusServiceUnavailable, "not_ready", checkReadOnly)
	if c, _ := get("/metrics"); c != http.StatusOK {
		t.Errorf("/metrics %d", c)
	}
	if n := h.violate.count(); n != 0 {
		t.Errorf("%d permissions violations; want none without $JS.API.INFO", n)
	}
}
