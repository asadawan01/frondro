package centrifugo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/metrics"
)

// T4 — Info proves API reachability and the key: it sends the documented request, fails on
// a non-200, on an HTTP-200 error object and on a hang past ctx, and never leaks the key
// (spec MVP-M1-B01 AC2, D4, G4, G5).
func TestInfo(t *testing.T) {
	const key = "t4-api-key-never-logged" // gitleaks:allow (L2-M4-X08 D1)
	release := make(chan struct{})
	var method, path, gotKey, contentType, body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("X-Test-Case") {
		case "unauthorized":
			w.WriteHeader(http.StatusUnauthorized)
		case "api_error":
			_, _ = io.WriteString(w, `{"error":{"code":103,"message":"permission denied"}}`)
		case "hang":
			select {
			case <-r.Context().Done():
			case <-release:
			}
		default:
			b, _ := io.ReadAll(r.Body)
			method, path, gotKey, contentType, body = r.Method, r.URL.Path, r.Header.Get("X-API-Key"),
				r.Header.Get("Content-Type"), string(b)
			_, _ = io.WriteString(w, `{"result":{"nodes":[]}}`)
		}
	}))
	defer srv.Close()
	defer close(release) // runs first, so Close never waits on a hung handler

	call := func(testCase string, timeout time.Duration) error {
		hc := &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
			r.Header.Set("X-Test-Case", testCase)
			return http.DefaultTransport.RoundTrip(r)
		})}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return NewClient(srv.URL+"/api/", key, hc).Info(ctx)
	}

	if err := call("ok", 2*time.Second); err != nil {
		t.Fatalf("Info on 200 result: %v", err)
	}
	if method != http.MethodPost || path != "/api/info" || gotKey != key || body != "{}" || contentType != "application/json" {
		t.Errorf("request %s %s key=%q content-type=%q body=%q, want POST /api/info with the key, JSON and {}",
			method, path, gotKey, contentType, body)
	}

	for _, tc := range []struct {
		name   string
		within time.Duration
		isAPI  bool
	}{
		{"unauthorized", 2 * time.Second, true},
		{"api_error", 2 * time.Second, true},
		{"hang", 700 * time.Millisecond, false},
	} {
		start := time.Now()
		err := call(tc.name, 200*time.Millisecond)
		switch {
		case err == nil:
			t.Errorf("%s: Info returned nil", tc.name)
		case time.Since(start) > tc.within:
			t.Errorf("%s: Info returned after %v, want within %v", tc.name, time.Since(start), tc.within)
		case tc.isAPI && !errors.Is(err, ErrAPI):
			t.Errorf("%s: error %v, want ErrAPI", tc.name, err)
		case strings.Contains(err.Error(), key):
			t.Errorf("%s: error %q contains the API key", tc.name, err)
		}
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// publishServer stands in for the Centrifugo server API: it records every request and answers
// as the X-Test-Case header dictates, the branch-selection convention TestInfo already uses. A
// per-channel case set with onChannel overrides the header, so one client can see one host's
// channel fail while another's succeeds (spec L1-M2-B06 T4).
type publishServer struct {
	*httptest.Server
	mu        sync.Mutex
	calls     []publishCall
	byChannel map[string]string // channel → test case; guarded by mu
	release   chan struct{}
}

type publishCall struct {
	method, path, key, contentType string
	channel                        string
	data                           json.RawMessage
}

func newPublishServer(t *testing.T) *publishServer {
	t.Helper()
	ps := &publishServer{release: make(chan struct{})}
	ps.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var decoded struct {
			Channel string          `json:"channel"`
			Data    json.RawMessage `json:"data"`
		}
		_ = json.Unmarshal(raw, &decoded)
		ps.mu.Lock()
		ps.calls = append(ps.calls, publishCall{
			method: r.Method, path: r.URL.Path, key: r.Header.Get("X-API-Key"),
			contentType: r.Header.Get("Content-Type"), channel: decoded.Channel, data: decoded.Data,
		})
		testCase, ok := ps.byChannel[decoded.Channel]
		if !ok {
			testCase = r.Header.Get("X-Test-Case")
		}
		ps.mu.Unlock()

		switch testCase {
		case "server_error":
			w.WriteHeader(http.StatusInternalServerError)
		case "rate_limited":
			w.WriteHeader(http.StatusTooManyRequests)
		case "unauthorized":
			w.WriteHeader(http.StatusUnauthorized)
		case "bad_request":
			w.WriteHeader(http.StatusBadRequest)
		case "api_error": // Centrifugo reports API errors with HTTP 200
			_, _ = io.WriteString(w, `{"error":{"code":102,"message":"unknown channel"}}`)
		case "internal_error": // a temporary code: transport error mode maps it to HTTP 500
			_, _ = io.WriteString(w, `{"error":{"code":100,"message":"internal server error"}}`)
		case "undecodable":
			_, _ = io.WriteString(w, `not json at all`)
		case "no_result":
			_, _ = io.WriteString(w, `{}`)
		case "hang":
			select {
			case <-r.Context().Done():
			case <-ps.release:
			}
		default:
			_, _ = io.WriteString(w, `{"result":{}}`)
		}
	}))
	t.Cleanup(ps.Close)
	t.Cleanup(func() { close(ps.release) }) // LIFO: released before Close waits on a hung handler
	return ps
}

// client returns a Client whose every request carries the named test case.
func (s *publishServer) client(testCase, key string) *Client {
	hc := &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		r.Header.Set("X-Test-Case", testCase)
		return http.DefaultTransport.RoundTrip(r)
	})}
	return NewClient(s.URL+"/api", key, hc)
}

// onChannel answers every later publish to channel as testCase, whatever the client's header.
func (s *publishServer) onChannel(channel, testCase string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byChannel == nil {
		s.byChannel = map[string]string{}
	}
	s.byChannel[channel] = testCase
}

func (s *publishServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

// arrivals counts the requests that reached the server for channel (Info's {} decodes to "").
func (s *publishServer) arrivals(channel string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		if c.channel == channel {
			n++
		}
	}
	return n
}

// waitArrivals polls until want requests for channel have reached the server, or fails after 2 s.
func (s *publishServer) waitArrivals(t *testing.T, channel string, want int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); s.arrivals(channel) < want; {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d held publishes to %s reached the server: the cap is below the lanes",
				s.arrivals(channel), want, channel)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// hold starts n publishes on c to channel, which the server holds open; they end at cleanup.
func hold(t *testing.T, c *Client, channel string, n int) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() }) // before the server's cleanups (LIFO)
	for range n {
		wg.Add(1)
		go func() { defer wg.Done(); _ = c.Publish(ctx, channel, LogBatch{}) }()
	}
}

func (s *publishServer) last(t *testing.T) publishCall {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.calls) == 0 {
		t.Fatal("no publish request reached the server")
	}
	return s.calls[len(s.calls)-1]
}

const testKey = "b07-api-key-never-logged" // gitleaks:allow (L2-M4-X08 D1)

// T7 — Publish sends the documented request: POST {apiURL}/publish with the key, JSON and a
// {channel, data} body whose data is the envelope verbatim, and it succeeds only on an HTTP
// 200 carrying a result (spec AC1, §7 research cache).
func TestPublishRequestShape(t *testing.T) {
	srv := newPublishServer(t)
	env := LogBatchEnvelope(protoBatch(
		protoEntry(101, time.Now().UnixNano(), messagingv1.LogEntry_STREAM_STDOUT, []byte("request started"))))
	channel := LogsChannel(testHostID, testContainerID)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.client("ok", testKey).Publish(ctx, channel, env); err != nil {
		t.Fatalf("Publish on 200 result: %v", err)
	}

	call := srv.last(t)
	if call.method != http.MethodPost || call.path != "/api/publish" ||
		call.key != testKey || call.contentType != "application/json" {
		t.Errorf("request %s %s key=%q content-type=%q, want POST /api/publish with the key and JSON",
			call.method, call.path, call.key, call.contentType)
	}
	if call.channel != channel {
		t.Errorf("channel %q, want %q", call.channel, channel)
	}
	want, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshalling the envelope: %v", err)
	}
	if string(call.data) != string(want) {
		t.Errorf("data = %s, want the envelope verbatim %s", call.data, want)
	}

	// A 200 without a result is not a success: an error body must never read as delivered. It is
	// retried, never a refusal (spec L1-M2-B09 D7).
	if err := srv.client("no_result", testKey).Publish(ctx, channel, env); !errors.Is(err, ErrAPI) || errors.Is(err, ErrRejected) {
		t.Errorf("Publish on a resultless 200: %v, want ErrAPI and not ErrRejected", err)
	}
}

// T8 — failure classification decides what a retry can fix. Since spec L1-M2-B09 D7 only a
// refusal is final and wraps ErrRejected (itself an ErrAPI): any non-200 other than a 5xx or a
// 429, and an HTTP-200 error with a non-temporary code. A transport error, a 5xx, a 429, a
// temporary code (100) and an undecodable reply are repeated. No error carries the API key
// (spec AC4, D6; L1-M2-B09 AC5).
func TestPublishFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		name         string
		wantRequests int
		rejected     bool
	}{
		{"server_error", DefaultPublishAttempts, false},
		{"rate_limited", DefaultPublishAttempts, false},
		{"unauthorized", 1, true},
		{"bad_request", 1, true},
		{"api_error", 1, true},
		{"internal_error", DefaultPublishAttempts, false},
		{"undecodable", DefaultPublishAttempts, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newPublishServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			err := srv.client(tc.name, testKey).Publish(ctx, LogsChannel(testHostID, testContainerID), LogBatch{})
			switch {
			case err == nil:
				t.Fatal("Publish returned nil")
			case srv.count() != tc.wantRequests:
				t.Errorf("%d requests, want %d", srv.count(), tc.wantRequests)
			case !errors.Is(err, ErrAPI):
				t.Errorf("error %v, want ErrAPI", err)
			case errors.Is(err, ErrRejected) != tc.rejected:
				t.Errorf("error %v: ErrRejected = %v, want %v", err, !tc.rejected, tc.rejected)
			case strings.Contains(err.Error(), testKey):
				t.Errorf("error %q contains the API key", err)
			}
		})
	}

	t.Run("transport_error", func(t *testing.T) {
		var attempts int
		hc := &http.Client{Transport: roundTripper(func(*http.Request) (*http.Response, error) {
			attempts++
			return nil, errors.New("connection refused")
		})}
		c := NewClient("http://127.0.0.1:1/api", testKey, hc)
		err := c.Publish(context.Background(), LogsChannel(testHostID, testContainerID), LogBatch{})
		switch {
		case err == nil:
			t.Fatal("Publish returned nil")
		case attempts != DefaultPublishAttempts:
			t.Errorf("%d attempts, want %d: a transport error is retryable", attempts, DefaultPublishAttempts)
		case errors.Is(err, ErrRejected):
			t.Errorf("error %v is ErrRejected: a transport error is never a refusal", err)
		case strings.Contains(err.Error(), testKey):
			t.Errorf("error %q contains the API key", err)
		}
	})
}

// T9 — a Centrifugo outage is bounded well inside the consumer's AckWait, and every failed
// attempt is counted, so the handler's error reaches the nak long before the server would
// redeliver a batch that is still in flight (spec AC4, D6, R1).
func TestPublishRetryBudget(t *testing.T) {
	// The budget is asserted against the consumer's constant, never a copied number.
	worst := time.Duration(DefaultPublishAttempts) * DefaultPublishTimeout
	for i, backoff := 1, DefaultPublishBackoff; i < DefaultPublishAttempts; i, backoff = i+1, backoff*2 {
		worst += backoff
	}
	if worst >= jetstream.DefaultAckWait {
		t.Errorf("worst-case publish budget %v is not inside jetstream.DefaultAckWait %v",
			worst, jetstream.DefaultAckWait)
	}
	t.Logf("worst-case publish budget %v against AckWait %v", worst, jetstream.DefaultAckWait)

	srv := newPublishServer(t)
	c := srv.client("server_error", testKey)
	m := metrics.NewBackend()
	c.PublishErrors = m.CentrifugoPublishErrorsTotal

	start := time.Now()
	err := c.Publish(context.Background(), LogsChannel(testHostID, testContainerID), LogBatch{})
	elapsed := time.Since(start)
	switch {
	case err == nil:
		t.Fatal("Publish against a permanently failing server returned nil: the consumer would ack")
	case srv.count() != DefaultPublishAttempts:
		t.Errorf("%d requests, want exactly %d", srv.count(), DefaultPublishAttempts)
	case m.CentrifugoPublishErrorsTotal.Value() != uint64(DefaultPublishAttempts):
		t.Errorf("centrifugo_publish_errors_total = %d, want %d (once per failed attempt)",
			m.CentrifugoPublishErrorsTotal.Value(), DefaultPublishAttempts)
	case elapsed >= jetstream.DefaultAckWait:
		t.Errorf("Publish took %v, past jetstream.DefaultAckWait %v", elapsed, jetstream.DefaultAckWait)
	}
	t.Logf("three failed attempts took %v", elapsed)
}

// T10 — a shutting-down consumer is not held for the rest of the budget: a cancelled parent
// context ends the retry during the backoff, with no further request (spec AC4, D6).
func TestPublishStopsOnContextCancel(t *testing.T) {
	srv := newPublishServer(t)
	c := srv.client("server_error", testKey)
	c.PublishBackoff = 10 * time.Second // only a cancel can end this wait

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	defer cancel()

	start := time.Now()
	err := c.Publish(ctx, LogsChannel(testHostID, testContainerID), LogBatch{})
	elapsed := time.Since(start)
	switch {
	case !errors.Is(err, context.Canceled):
		t.Errorf("error %v, want context.Canceled", err)
	case elapsed > 2*time.Second:
		t.Errorf("Publish returned after %v, want promptly after the cancel", elapsed)
	case srv.count() != 1:
		t.Errorf("%d requests, want 1: no attempt may follow the cancel", srv.count())
	}
}

// T-C — the stats budget (spec MVP-M3-B12 AC4, D4): one attempt, never retried, bounded by
// StatsPublishTimeout. A failing publish that repeated at the Default* budget would outlive the
// 1 s sample cadence and build the backlog the stats path must never have.
func TestStatsPublishBudget(t *testing.T) {
	if StatsPublishAttempts != 1 || StatsPublishTimeout >= DefaultPublishTimeout {
		t.Fatalf("stats budget is %d × %v, want one attempt shorter than the %v log-path attempt",
			StatsPublishAttempts, StatsPublishTimeout, DefaultPublishTimeout)
	}
	statsClient := func(srv *publishServer, testCase string) *Client {
		c := srv.client(testCase, testKey)
		c.PublishAttempts, c.PublishTimeout = StatsPublishAttempts, StatsPublishTimeout
		return c
	}
	channel := StatsChannel(testHostID, testContainerID)
	env := StatsEnvelope(protoStats(nil, nil, nil))

	// A 500 is retryable for the log path; the stats path never repeats it.
	srv := newPublishServer(t)
	start := time.Now()
	if err := statsClient(srv, "server_error").Publish(context.Background(), channel, env); err == nil {
		t.Fatal("Publish against a failing server returned nil")
	}
	if srv.count() != StatsPublishAttempts || time.Since(start) > 2*StatsPublishTimeout {
		t.Errorf("%d requests in %v, want %d within %v: a stats publish is never retried",
			srv.count(), time.Since(start), StatsPublishAttempts, 2*StatsPublishTimeout)
	}

	// A hung Centrifugo is bounded by the per-attempt deadline, not by the caller's patience.
	hung := newPublishServer(t)
	start = time.Now()
	err := statsClient(hung, "hang").Publish(context.Background(), channel, env)
	elapsed := time.Since(start)
	switch {
	case err == nil:
		t.Fatal("Publish against a hung server returned nil")
	case elapsed < StatsPublishTimeout:
		t.Errorf("Publish returned after %v, before the %v attempt deadline", elapsed, StatsPublishTimeout)
	case elapsed > StatsPublishTimeout+2*time.Second:
		t.Errorf("Publish took %v, want it bounded by StatsPublishTimeout %v", elapsed, StatsPublishTimeout)
	case hung.count() != StatsPublishAttempts:
		t.Errorf("%d requests, want %d", hung.count(), StatsPublishAttempts)
	}
	t.Logf("one stats attempt against a hung server took %v", elapsed)
}

// B13 T1 — every publish path has its own capped transport (spec L1-M2-B13 AC1, AC2; D1–D3): three
// distinct *http.Transport values, none the shared unbounded default, each capped at its path's
// lane concurrency (never 0, which is unlimited), with its own budget (invariant 6) and the
// shared error handle.
func TestNewPublishClients(t *testing.T) {
	errs := metrics.NewBackend().CentrifugoPublishErrorsTotal
	for _, tc := range []struct{ lanes, logs, stats, status int }{
		{1, 3, 1, 1},
		{64, 129, 64, 1},
		{0, 3, 1, 1}, // floored at one lane
	} {
		t.Run(fmt.Sprintf("lanes=%d", tc.lanes), func(t *testing.T) {
			pubs := NewPublishClients("http://centrifugo:8000/api/", testKey, tc.lanes, errs)
			seen := map[*http.Transport]string{}
			for _, p := range []struct {
				name     string
				c        *Client
				cap      int
				attempts int
				timeout  time.Duration
			}{
				{"Logs", pubs.Logs, tc.logs, 0, 0},
				{"Stats", pubs.Stats, tc.stats, StatsPublishAttempts, StatsPublishTimeout},
				{"Status", pubs.Status, tc.status, HostStatusPublishAttempts, HostStatusPublishTimeout},
			} {
				tr, ok := p.c.hc.Transport.(*http.Transport)
				switch {
				case !ok || tr == nil || http.RoundTripper(tr) == http.DefaultTransport:
					t.Errorf("%s: transport %T, want its own *http.Transport", p.name, p.c.hc.Transport)
					continue
				case seen[tr] != "":
					t.Errorf("%s shares its transport with %s", p.name, seen[tr])
				case tr.MaxConnsPerHost != p.cap || tr.MaxIdleConnsPerHost != p.cap || tr.MaxIdleConns != p.cap:
					t.Errorf("%s: MaxConnsPerHost %d, MaxIdleConnsPerHost %d, MaxIdleConns %d, want all %d",
						p.name, tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost, tr.MaxIdleConns, p.cap)
				case p.c.hc.Timeout != DefaultHTTPTimeout:
					t.Errorf("%s: http timeout %v, want %v", p.name, p.c.hc.Timeout, DefaultHTTPTimeout)
				case p.c.PublishAttempts != p.attempts || p.c.PublishTimeout != p.timeout || p.c.PublishBackoff != 0:
					t.Errorf("%s: budget %d × %v (backoff %v), want %d × %v", p.name,
						p.c.PublishAttempts, p.c.PublishTimeout, p.c.PublishBackoff, p.attempts, p.timeout)
				case p.c.PublishErrors != errs || p.c.apiURL != "http://centrifugo:8000/api" || p.c.apiKey != testKey:
					t.Errorf("%s: error handle, URL %q or key differ from the shared ones", p.name, p.c.apiURL)
				}
				seen[tr] = p.name
			}
		})
	}
}

// B13 T2 — each cap is hard and admits exactly its lanes (spec L1-M2-B13 AC3; D2, D3, D5): the
// cap's worth of held publishes all reach Centrifugo, the next one never does and returns within
// its ctx, and on Logs readiness Info still gets through with every lane held.
func TestPublishTransportCap(t *testing.T) {
	const lanes = 2
	for _, tc := range []struct {
		name string
		pick func(PublishClients) *Client
		cap  int
	}{
		{"Logs", func(p PublishClients) *Client { return p.Logs }, 2*lanes + 1},
		{"Stats", func(p PublishClients) *Client { return p.Stats }, lanes},
		{"Status", func(p PublishClients) *Client { return p.Status }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newPublishServer(t)
			held := LogsChannel(testHostID, testContainerID)
			srv.onChannel(held, "hang")
			c := tc.pick(NewPublishClients(srv.URL+"/api", testKey, lanes, nil))
			c.PublishAttempts, c.PublishTimeout = 1, 4*time.Second // held past the whole case (§7)

			fill := tc.cap
			if tc.name == "Logs" {
				fill = 2 * lanes // every logs and events lane busy
				hold(t, c, held, fill)
				srv.waitArrivals(t, held, fill)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				err := c.Info(ctx)
				cancel()
				if err != nil {
					t.Fatalf("Info with every lane held: %v, want nil from the readiness slot", err)
				}
				fill = 1 // and the readiness slot itself admits one more publish
			}
			hold(t, c, held, fill)
			srv.waitArrivals(t, held, tc.cap)

			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			start := time.Now()
			err := c.Publish(ctx, held, LogBatch{})
			switch elapsed := time.Since(start); {
			case err == nil:
				t.Error("the publish past the cap returned nil")
			case elapsed > time.Second:
				t.Errorf("the publish past the cap returned after %v, want within its ctx", elapsed)
			case srv.arrivals(held) != tc.cap:
				t.Errorf("%d publishes reached Centrifugo, want exactly the cap %d", srv.arrivals(held), tc.cap)
			}
		})
	}
}

// B13 T3 — paths are isolated across hosts (spec L1-M2-B13 AC4; design §8 two-host rule): while
// noisy host A holds every stats connection, host B's log and status publishes and readiness Info
// complete promptly. It fails if any two paths share a capped transport.
func TestPublishPathsIsolated(t *testing.T) {
	const lanes, hostA, hostB = 2, "host_01", "host_02"
	srv := newPublishServer(t)
	noisy := StatsChannel(hostA, testContainerID)
	srv.onChannel(noisy, "hang")
	pubs := NewPublishClients(srv.URL+"/api", testKey, lanes, nil)
	pubs.Stats.PublishTimeout = 4 * time.Second // held past the whole case (§7)
	hold(t, pubs.Stats, noisy, lanes)
	srv.waitArrivals(t, noisy, lanes)

	for _, tc := range []struct {
		name string
		call func(context.Context) error
	}{
		{"host B log publish", func(ctx context.Context) error {
			return pubs.Logs.Publish(ctx, LogsChannel(hostB, testContainerID), LogBatch{})
		}},
		{"host B status publish", func(ctx context.Context) error {
			return pubs.Status.Publish(ctx, EventsChannel(hostB), LogBatch{})
		}},
		{"readiness Info", pubs.Logs.Info},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if err := tc.call(ctx); err != nil {
			t.Errorf("%s while host A holds every stats connection: %v, want nil within 1 s", tc.name, err)
		}
		cancel()
	}
}
