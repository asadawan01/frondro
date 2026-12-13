package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/demand"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/packages/logging"
)

// Every case here drives the real handler over httptest against the real demand manager with an
// injected Control fake and an injected clock, so nothing sleeps and no NATS server is needed:
// the wire itself is proved once, by the integration case.

const (
	proxySecretValue = "b10-api-centrifugo-proxy-secret-0123456789" //nolint:gosec // G101: a fixture
	proxyPath        = "/centrifugo/subscribe"
	refreshPath      = "/centrifugo/sub_refresh"
	proxyUser        = "admin"
	proxyHost        = "host_01"
	refusedJSON      = `{"error":{"code":403,"message":"forbidden"}}`
	// expiredJSON is the measured body that ends a subscription: the whole reply, so a hybrid
	// carrying expire_at:0 alongside it would fail here (spec MVP-M3-B11 D11, §7 R-6).
	expiredJSON = `{"result":{"expired":true}}`
)

// proxyControl is the agent as far as these cases are concerned: it records every stream-control
// RPC as "<op> <stream_type>", can fail the first Start*, and honours a dead context the way
// natsclient does.
type proxyControl struct {
	mu       sync.Mutex
	calls    []string
	startErr error
}

func (c *proxyControl) record(ctx context.Context, op, streamType string) (string, error) {
	c.mu.Lock()
	c.calls = append(c.calls, op+" "+streamType)
	startErr := c.startErr
	c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("proxy control: %w", err)
	}
	if op == "start" && startErr != nil {
		return "", startErr
	}
	return "gen-1", nil
}

func (c *proxyControl) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...)
}

func (c *proxyControl) fail(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.startErr, c.calls = err, nil
}

func (c *proxyControl) StartLogStream(ctx context.Context, _, _ string, _ time.Duration, _ natsclient.StreamOptions) (string, error) {
	return c.record(ctx, "start", "logs")
}

func (c *proxyControl) RenewLogStream(ctx context.Context, _, _ string, _ time.Duration) (string, error) {
	return c.record(ctx, "renew", "logs")
}

func (c *proxyControl) StopLogStream(ctx context.Context, _, _ string) error {
	_, err := c.record(ctx, "stop", "logs")
	return err
}

func (c *proxyControl) StartStatsStream(ctx context.Context, _, _ string, _ time.Duration) (string, error) {
	return c.record(ctx, "start", "stats")
}

func (c *proxyControl) RenewStatsStream(ctx context.Context, _, _ string, _ time.Duration) (string, error) {
	return c.record(ctx, "renew", "stats")
}

func (c *proxyControl) StopStatsStream(ctx context.Context, _, _ string) error {
	_, err := c.record(ctx, "stop", "stats")
	return err
}

// countingDemand wraps the real manager so a case can count Acquire and Release per key and see
// whether Release ran on a live context, while the entry-level consequences stay real.
type countingDemand struct {
	inner DemandManager
	mu    sync.Mutex
	err   error // when set, Acquire fails with it instead of reaching the manager
	got   []string
	live  []bool // per Release: was the context still alive
}

func (d *countingDemand) Acquire(ctx context.Context, k demand.Key) error {
	d.mu.Lock()
	d.got = append(d.got, "acquire "+string(k.StreamType)+" "+k.ContainerID)
	err := d.err
	d.mu.Unlock()
	if err != nil {
		return err
	}
	return d.inner.Acquire(ctx, k)
}

func (d *countingDemand) Renew(k demand.Key) error {
	d.mu.Lock()
	d.got = append(d.got, "renew "+string(k.StreamType)+" "+k.ContainerID)
	d.mu.Unlock()
	return d.inner.Renew(k)
}

func (d *countingDemand) Release(ctx context.Context, k demand.Key) {
	d.mu.Lock()
	d.got = append(d.got, "release "+string(k.StreamType)+" "+k.ContainerID)
	d.live = append(d.live, ctx.Err() == nil)
	d.mu.Unlock()
	d.inner.Release(ctx, k)
}

func (d *countingDemand) snapshot() ([]string, []bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.got...), append([]bool(nil), d.live...)
}

func (d *countingDemand) reset(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.err, d.got, d.live = err, nil, nil
}

// fakeMembership is the host registry as these cases need it: it answers from hosts, or fails
// with err (spec L1-M1-B03 D8).
type fakeMembership struct {
	mu    sync.Mutex
	hosts map[string]bool
	err   error
}

func (m *fakeMembership) Registered(_ context.Context, hostID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hosts[hostID] && m.err == nil, m.err
}

type proxyFixture struct {
	proxy      *centrifugoProxy
	authorizer *fakeAuthorizer
	hosts      *fakeMembership
	control    *proxyControl
	demand     *countingDemand
	logs       *bytes.Buffer
	handler    http.Handler // the secret middleware in front of the handler, as routes.go wires it
	refresh    http.Handler // the same, in front of sub_refresh — one proxy serves both hooks
}

// newProxyFixture builds the handler on the real demand manager frozen at fixtureNow, so
// expire_at is exact. The manager is never Started: no renewal loop, no goroutine, no clock.
func newProxyFixture(t *testing.T) *proxyFixture {
	t.Helper()
	logs := &bytes.Buffer{}
	log := logging.New(logs, slog.LevelDebug)
	control := &proxyControl{}
	manager, err := demand.New(demand.Config{
		Control: control, RenewInterval: 20 * time.Second, LeaseDuration: 45 * time.Second,
		EntryTTL: 150 * time.Second, MaxEntries: 1024, MaxEntriesPerHost: 256, Now: func() time.Time { return fixtureNow }, Logger: log,
	})
	if err != nil {
		t.Fatalf("demand.New: %v", err)
	}
	authorizer := &fakeAuthorizer{allow: true}
	counting := &countingDemand{inner: manager}
	members := &fakeMembership{hosts: map[string]bool{proxyHost: true}} // every host the cases name; host_02 is not
	p := &centrifugoProxy{log: log, authorizer: authorizer, demand: counting, hosts: members,
		ttl: defaultSubscriptionTTL, now: func() time.Time { return fixtureNow }}
	return &proxyFixture{proxy: p, authorizer: authorizer, hosts: members, control: control, demand: counting, logs: logs,
		handler: proxySecret(log, proxySecretValue, http.HandlerFunc(p.subscribe)),
		refresh: proxySecret(log, proxySecretValue, http.HandlerFunc(p.subRefresh))}
}

// hookBody is the measured request body (spec §6.1).
func hookBody(user, channel string) string {
	return fmt.Sprintf(`{"client":"c-9f","transport":"websocket","protocol":"json","encoding":"json","user":%q,"channel":%q}`,
		user, channel)
}

// postHook runs one subscribe-hook request through h; a nil secret omits the header entirely, and
// ctx replaces the request context when it is not nil.
func postHook(h http.Handler, method string, secret *string, body string, ctx context.Context) (*http.Response, string) {
	return postHookTo(h, method, proxyPath, secret, body, ctx)
}

// postHookTo is postHook for either hook path.
func postHookTo(h http.Handler, method, path string, secret *string, body string, ctx context.Context) (*http.Response, string) {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if secret != nil {
		req.Header.Set(HeaderProxySecret, *secret)
	}
	if ctx != nil {
		req = req.WithContext(ctx)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	res := rec.Result()
	b, _ := io.ReadAll(res.Body)
	return res, string(b)
}

// subscribeTo is the ordinary call: POST, correct secret, the fixture user, one channel.
func (f *proxyFixture) subscribeTo(channel string) (*http.Response, string) {
	secret := proxySecretValue
	return postHook(f.handler, http.MethodPost, &secret, hookBody(proxyUser, channel), nil)
}

// refreshTo mirrors subscribeTo on the sub_refresh hook.
func (f *proxyFixture) refreshTo(channel string) (*http.Response, string) {
	secret := proxySecretValue
	return postHookTo(f.refresh, http.MethodPost, refreshPath, &secret, hookBody(proxyUser, channel), nil)
}

// allowJSON is the exact allow body for a subscribe answered at fixtureNow, and for a refresh
// too: both carry E = defaultSubscriptionTTL from the same clock.
func allowJSON() string {
	return fmt.Sprintf(`{"result":{"expire_at":%d}}`, fixtureNow.Add(defaultSubscriptionTTL).Unix())
}

// newProxyRouteFixture builds the whole root mux the way main does, for the cases that are about
// the route rather than the handler: the method, the missing cookie and the secret middleware.
func newProxyRouteFixture(t *testing.T) (*authFixture, http.Handler, *proxyControl) {
	t.Helper()
	f := newAuthFixture(t, &fakeAuthorizer{allow: true})
	control := &proxyControl{}
	manager, err := demand.New(demand.Config{
		Control: control, RenewInterval: 20 * time.Second, LeaseDuration: 45 * time.Second,
		EntryTTL: 150 * time.Second, MaxEntries: 1024, MaxEntriesPerHost: 256, Logger: f.deps.Logger,
	})
	if err != nil {
		t.Fatalf("demand.New: %v", err)
	}
	f.deps.Demand, f.deps.CentrifugoProxySecret = manager, proxySecretValue
	f.deps.Hosts = hosts.NewRegistry(&countingHosts{})
	return f, newHandler(f.deps, protectedRoutes(f.deps)), control
}

// T20 — the Done-when clause's first half: an authorized logs: subscribe answers exactly the
// expiring allow, with expire_at = now + 15 s present and in the future, and acquires demand —
// exactly one StartLogStream, after exactly one CanViewContainer call (spec MVP-M3-B10 AC1, AC4,
// D11, D15).
func TestSubscribeAllowsAuthorizedLogsChannel(t *testing.T) {
	f := newProxyFixture(t)
	res, body := f.subscribeTo(centrifugo.LogsChannel(proxyHost, containerID))

	if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != allowJSON() ||
		res.Header.Get("Content-Type") != "application/json" || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("POST = %d %s (Content-Type %q, Cache-Control %q), want 200 %s as uncacheable JSON",
			res.StatusCode, body, res.Header.Get("Content-Type"), res.Header.Get("Cache-Control"), allowJSON())
	}
	if expireAt := fixtureNow.Add(defaultSubscriptionTTL).Unix(); expireAt <= fixtureNow.Unix() {
		t.Errorf("expire_at %d is not in the future of %d", expireAt, fixtureNow.Unix())
	}
	if got := f.control.snapshot(); len(got) != 1 || got[0] != "start logs" {
		t.Errorf("control calls %v, want exactly one `start logs`", got)
	}
	want := authzCall{"container", proxyUser, proxyHost, containerID}
	if got := f.authorizer.take(); len(got) != 1 || got[0] != want {
		t.Errorf("authz calls %v, want exactly %v", got, want)
	}
}

// T21 — a stats: subscribe acquires stats demand and nothing else, so the two namespaces cannot
// be crossed (spec AC1, D13).
func TestSubscribeStatsChannelAcquiresStatsDemand(t *testing.T) {
	f := newProxyFixture(t)
	res, body := f.subscribeTo(centrifugo.StatsChannel(proxyHost, containerID))
	if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != allowJSON() {
		t.Fatalf("POST = %d %s, want 200 %s", res.StatusCode, body, allowJSON())
	}
	if got := f.control.snapshot(); len(got) != 1 || got[0] != "start stats" {
		t.Errorf("control calls %v, want exactly one `start stats`", got)
	}
}

// T22 — events:<host_id> is host-authorized and allowed with an expiry, and makes no demand call
// of any kind: it names no container and no agent stream, so demand.StreamType stays closed at
// its two members (spec AC5, AC3, D13).
func TestSubscribeEventsChannelAcquiresNoDemand(t *testing.T) {
	f := newProxyFixture(t)
	res, body := f.subscribeTo(centrifugo.EventsChannel(proxyHost))
	if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != allowJSON() {
		t.Fatalf("POST = %d %s, want 200 %s", res.StatusCode, body, allowJSON())
	}
	want := authzCall{"host", proxyUser, proxyHost, ""}
	if got := f.authorizer.take(); len(got) != 1 || got[0] != want {
		t.Errorf("authz calls %v, want exactly %v (CanViewHost, never CanViewContainer)", got, want)
	}
	demandCalls, _ := f.demand.snapshot()
	if len(demandCalls) != 0 || len(f.control.snapshot()) != 0 {
		t.Errorf("demand calls %v and control calls %v, want none of either", demandCalls, f.control.snapshot())
	}
}

// T23 — the Done-when clause's second half: a malformed or wildcard-bearing channel is refused
// with the one 403 object, before the authorizer is asked and before any NATS call exists (spec
// AC1, AC2, AC3, D10).
func TestSubscribeRefusesMalformedChannel(t *testing.T) {
	f := newProxyFixture(t)
	for _, channel := range []string{
		"", "logs", "logz:" + proxyHost + ":" + containerID, "logs:" + proxyHost,
		"logs:" + proxyHost + ":" + containerID + ":tail", "events:" + proxyHost + ":" + containerID,
		"logs::" + containerID, "logs:" + proxyHost + ":", "logs:*:" + containerID,
		"logs:" + proxyHost + ":*", "logs:" + proxyHost + ":>", "stats:" + proxyHost + ":a.b",
		"logs:" + proxyHost + ":a#b", "logs:" + proxyHost + ":a$b",
		"logs:" + strings.Repeat("h", 65) + ":" + containerID,
		"logs:" + proxyHost + ":" + strings.Repeat("c", 65),
	} {
		res, body := f.subscribeTo(channel)
		if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != refusedJSON {
			t.Errorf("%q: %d %s, want 200 %s", channel, res.StatusCode, body, refusedJSON)
		}
	}
	// An empty user is the same refusal, and it too precedes every other step (D8).
	secret := proxySecretValue
	res, body := postHook(f.handler, http.MethodPost, &secret,
		hookBody("", centrifugo.LogsChannel(proxyHost, containerID)), nil)
	if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != refusedJSON {
		t.Errorf("empty user: %d %s, want 200 %s", res.StatusCode, body, refusedJSON)
	}
	demandCalls, _ := f.demand.snapshot()
	if got := f.authorizer.take(); len(got) != 0 || len(demandCalls) != 0 || len(f.control.snapshot()) != 0 {
		t.Errorf("authz %v, demand %v, control %v; want no call of any kind before a parse refusal",
			got, demandCalls, f.control.snapshot())
	}
}

// T24 — a denied authorization is the same clean refusal and acquires no demand, on both the
// container-scoped and the host-scoped channel: invariant 2's whole point (spec AC1, AC3, D5).
func TestSubscribeDeniedAuthorizationAcquiresNoDemand(t *testing.T) {
	f := newProxyFixture(t)
	f.authorizer.script(false, nil)
	for _, channel := range []string{
		centrifugo.LogsChannel(proxyHost, containerID),
		centrifugo.StatsChannel(proxyHost, containerID),
		centrifugo.EventsChannel(proxyHost),
	} {
		res, body := f.subscribeTo(channel)
		if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != refusedJSON {
			t.Errorf("%q: %d %s, want 200 %s", channel, res.StatusCode, body, refusedJSON)
		}
	}
	if got := f.authorizer.take(); len(got) != 3 {
		t.Errorf("%d authz calls, want one per channel", len(got))
	}
	demandCalls, _ := f.demand.snapshot()
	if len(demandCalls) != 0 || len(f.control.snapshot()) != 0 {
		t.Errorf("demand %v, control %v; want none of either after a denial", demandCalls, f.control.snapshot())
	}
}

// T25 — an authorizer *error* is transient, not a refusal: a non-200 with an empty body, which
// the SDK retries, and still zero demand (spec AC3, D10).
func TestSubscribeAuthorizerErrorIsTransient(t *testing.T) {
	f := newProxyFixture(t)
	f.authorizer.script(true, errors.New("policy backend down"))
	res, body := f.subscribeTo(centrifugo.LogsChannel(proxyHost, containerID))
	if res.StatusCode != http.StatusServiceUnavailable || body != "" {
		t.Errorf("authorizer error: %d %q, want 503 and an empty body", res.StatusCode, body)
	}
	demandCalls, _ := f.demand.snapshot()
	if len(demandCalls) != 0 || len(f.control.snapshot()) != 0 {
		t.Errorf("demand %v, control %v; want none of either", demandCalls, f.control.snapshot())
	}
}

// T26 — every Acquire error answers 503 with an empty body and releases exactly once, on a
// context that is still alive even when the request's own is dead, so no pending entry is left
// for the renewal loop to keep alive for a browser that never subscribed. A failed Start* is
// followed by a fresh Start* on the next subscribe, which is how the entry is proved gone (spec
// AC6, D12; MVP-M3-B09 H1).
func TestSubscribeReleasesDemandOnAcquireError(t *testing.T) {
	channel := centrifugo.LogsChannel(proxyHost, containerID)
	wantRelease := "release logs " + containerID

	t.Run("start_error_leaves_no_entry", func(t *testing.T) {
		f := newProxyFixture(t)
		f.control.fail(errors.New("agent unavailable"))
		res, body := f.subscribeTo(channel)
		got, live := f.demand.snapshot()
		if res.StatusCode != http.StatusServiceUnavailable || body != "" {
			t.Fatalf("failed Start*: %d %q, want 503 and an empty body", res.StatusCode, body)
		}
		if len(got) != 2 || got[1] != wantRelease || len(live) != 1 || !live[0] {
			t.Fatalf("demand calls %v, live contexts %v; want one acquire then exactly one %q on a live context",
				got, live, wantRelease)
		}
		// The courtesy Stop* is what Release does to a real entry: the entry is gone, so the
		// next subscribe must send a new Start* rather than joining a pending one.
		f.control.fail(nil)
		f.demand.reset(nil)
		if res, _ := f.subscribeTo(channel); res.StatusCode != http.StatusOK {
			t.Fatalf("subscribe after a released failure: %d, want 200", res.StatusCode)
		}
		if calls := f.control.snapshot(); len(calls) != 1 || calls[0] != "start logs" {
			t.Errorf("control calls after the retry %v, want exactly one new `start logs`", calls)
		}
	})

	for _, row := range []struct {
		name string
		err  error
	}{
		{"demand_full", demand.ErrDemandFull},
		{"closed", demand.ErrClosed},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newProxyFixture(t)
			f.demand.reset(row.err)
			res, body := f.subscribeTo(channel)
			got, live := f.demand.snapshot()
			if res.StatusCode != http.StatusServiceUnavailable || body != "" {
				t.Fatalf("%v: %d %q, want 503 and an empty body", row.err, res.StatusCode, body)
			}
			if len(got) != 2 || got[1] != wantRelease || len(live) != 1 || !live[0] {
				t.Errorf("%v: demand calls %v, live %v; want exactly one %q on a live context",
					row.err, got, live, wantRelease)
			}
		})
	}

	// A Centrifugo proxy timeout cancels the request context; the compensating Release must still
	// run, which is what context.WithoutCancel buys (D12, D14).
	t.Run("cancelled_request", func(t *testing.T) {
		f := newProxyFixture(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		secret := proxySecretValue
		res, body := postHook(f.handler, http.MethodPost, &secret, hookBody(proxyUser, channel), ctx)
		got, live := f.demand.snapshot()
		if res.StatusCode != http.StatusServiceUnavailable || body != "" {
			t.Fatalf("cancelled request: %d %q, want 503 and an empty body", res.StatusCode, body)
		}
		if len(got) != 2 || got[1] != wantRelease || len(live) != 1 || !live[0] {
			t.Errorf("cancelled request: demand calls %v, live %v; want exactly one %q on a live context",
				got, live, wantRelease)
		}
	})
}

// T27 — the shared secret is the whole authentication of the caller, so an absent, empty, wrong
// or case-shifted header is 401 with an empty body before the body is parsed, the authorizer is
// asked or demand is touched; only the exact value gets through (spec AC7, D7).
func TestSubscribeRequiresProxySecret(t *testing.T) {
	channel := centrifugo.LogsChannel(proxyHost, containerID)
	empty, wrong, shifted := "", proxySecretValue+"x", strings.ToUpper(proxySecretValue)
	for _, row := range []struct {
		name   string
		secret *string
	}{
		{"absent", nil},
		{"empty", &empty},
		{"wrong", &wrong},
		{"case_shifted", &shifted},
	} {
		f := newProxyFixture(t)
		res, body := postHook(f.handler, http.MethodPost, row.secret, hookBody(proxyUser, channel), nil)
		demandCalls, _ := f.demand.snapshot()
		if res.StatusCode != http.StatusUnauthorized || body != "" {
			t.Errorf("%s: %d %q, want 401 and an empty body", row.name, res.StatusCode, body)
		}
		if got := f.authorizer.take(); len(got) != 0 || len(demandCalls) != 0 || len(f.control.snapshot()) != 0 {
			t.Errorf("%s: authz %v, demand %v, control %v; want no call of any kind",
				row.name, got, demandCalls, f.control.snapshot())
		}
	}

	f := newProxyFixture(t)
	if res, body := f.subscribeTo(channel); res.StatusCode != http.StatusOK || strings.TrimSpace(body) != allowJSON() {
		t.Errorf("correct secret: %d %s, want 200 %s", res.StatusCode, body, allowJSON())
	}

	// A backend with no configured secret authenticates nobody, whatever the caller presents.
	unset := proxySecret(logging.New(io.Discard, slog.LevelDebug), "", http.HandlerFunc(f.proxy.subscribe))
	for _, secret := range []*string{nil, &empty} {
		if res, body := postHook(unset, http.MethodPost, secret, hookBody(proxyUser, channel), nil); res.StatusCode != http.StatusUnauthorized || body != "" {
			t.Errorf("unconfigured secret: %d %q, want 401 and an empty body", res.StatusCode, body)
		}
	}
}

// T28 — the route answers 405 to anything but POST, which the method in the mux pattern is what
// buys (spec AC7).
func TestSubscribeRejectsNonPOST(t *testing.T) {
	_, h, control := newProxyRouteFixture(t)
	secret := proxySecretValue
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		res, _ := postHook(h, method, &secret, "", nil)
		if res.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s %s: %d, want 405", method, proxyPath, res.StatusCode)
		}
	}
	if calls := control.snapshot(); len(calls) != 0 {
		t.Errorf("control calls %v on non-POST requests, want none", calls)
	}
}

// T29 — the hook needs no obs_session cookie and is not a protected route: it sits on the root
// mux, outside withSession, where scopeOf would reject it anyway (spec AC7, D6).
func TestSubscribeNeedsNoSession(t *testing.T) {
	f, h, control := newProxyRouteFixture(t)
	secret := proxySecretValue
	before := time.Now()
	res, body := postHook(h, http.MethodPost, &secret,
		hookBody(proxyUser, centrifugo.LogsChannel(proxyHost, containerID)), nil)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("no cookie: %d %s, want 200", res.StatusCode, body)
	}
	var reply struct {
		Result *struct {
			ExpireAt *int64 `json:"expire_at"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(body), &reply); err != nil {
		t.Fatalf("decoding %q: %v", body, err)
	}
	if reply.Result == nil || reply.Result.ExpireAt == nil {
		t.Fatalf("body %s, want a result carrying expire_at", body)
	}
	if got := *reply.Result.ExpireAt; got <= before.Unix() || got > before.Add(defaultSubscriptionTTL+time.Second).Unix() {
		t.Errorf("expire_at %d, want just after %d and within 15s of it", got, before.Unix())
	}
	if calls := control.snapshot(); len(calls) != 1 || calls[0] != "start logs" {
		t.Errorf("control calls %v, want exactly one `start logs` through the wired route", calls)
	}

	for _, rt := range protectedRoutes(f.deps) {
		if strings.Contains(rt.pattern, proxyPath) {
			t.Errorf("protectedRoutes carries %q; the hook must not sit behind withSession", rt.pattern)
		}
	}
	if _, err := scopeOf("POST " + proxyPath); err == nil {
		t.Errorf("scopeOf(%q) returned no error; a non-/api/ pattern is not a protected row", proxyPath)
	}
}

// T30 — the inbound body is bounded and strict about being JSON, but forward-compatible about
// its contents: an unknown field a later Centrifugo adds must not break every subscribe (spec
// §6.1; MVP_DESIGN.md §2 invariant 5).
func TestSubscribeRejectsBadBody(t *testing.T) {
	channel := centrifugo.LogsChannel(proxyHost, containerID)
	for _, row := range []struct {
		name, body string
	}{
		{"not_json", "not json at all"},
		{"empty", ""},
		{"truncated", `{"user":"admin","channel":`},
		{"over_4kib", fmt.Sprintf(`{"client":%q,"user":%q,"channel":%q}`, strings.Repeat("x", 5000), proxyUser, channel)},
	} {
		f := newProxyFixture(t)
		secret := proxySecretValue
		res, body := postHook(f.handler, http.MethodPost, &secret, row.body, nil)
		demandCalls, _ := f.demand.snapshot()
		if res.StatusCode != http.StatusBadRequest || body != "" {
			t.Errorf("%s: %d %q, want 400 and an empty body", row.name, res.StatusCode, body)
		}
		if len(demandCalls) != 0 {
			t.Errorf("%s: demand calls %v, want none", row.name, demandCalls)
		}
	}

	f := newProxyFixture(t)
	secret := proxySecretValue
	forward := fmt.Sprintf(`{"client":"c-9f","transport":"websocket","protocol":"json","encoding":"json",`+
		`"user":%q,"channel":%q,"future_field":{"nested":true}}`, proxyUser, channel)
	if res, body := postHook(f.handler, http.MethodPost, &secret, forward, nil); res.StatusCode != http.StatusOK ||
		strings.TrimSpace(body) != allowJSON() {
		t.Errorf("unknown field: %d %s, want 200 %s", res.StatusCode, body, allowJSON())
	}
}

// T31 — no path can answer {"result":{}}: a non-positive ttl seam refuses instead, and hands the
// demand it had already acquired back, so the forbidden non-expiring subscription is
// unrepresentable (spec AC4, D15, §7 G1).
func TestSubscribeNeverEmitsEmptyResult(t *testing.T) {
	for _, ttl := range []time.Duration{0, -time.Second} {
		f := newProxyFixture(t)
		f.proxy.ttl = ttl
		res, body := f.subscribeTo(centrifugo.LogsChannel(proxyHost, containerID))
		if res.StatusCode != http.StatusServiceUnavailable || body != "" {
			t.Errorf("ttl %v: %d %q, want 503 and an empty body, never a result", ttl, res.StatusCode, body)
		}
		if strings.Contains(body, "result") {
			t.Errorf("ttl %v: body %q carries a result", ttl, body)
		}
		got, _ := f.demand.snapshot()
		if len(got) != 2 || !strings.HasPrefix(got[1], "release ") {
			t.Errorf("ttl %v: demand calls %v, want the acquired demand released", ttl, got)
		}
	}
}

// T32 — a nil collaborator is a wiring fault answered as transient at request time, never a
// panic while the routes are built (the realtime.go:98-100 convention).
func TestSubscribeNilCollaboratorsFailAtRequestTime(t *testing.T) {
	deps := Deps{Metrics: http.NotFoundHandler(), CentrifugoProxySecret: proxySecretValue}
	h := newHandler(deps, nil) // no panic here is half the case
	secret := proxySecretValue
	res, body := postHook(h, http.MethodPost, &secret,
		hookBody(proxyUser, centrifugo.LogsChannel(proxyHost, containerID)), nil)
	if res.StatusCode != http.StatusServiceUnavailable || body != "" {
		t.Errorf("zero Deps: %d %q, want 503 and an empty body", res.StatusCode, body)
	}

	f := newProxyFixture(t)
	f.proxy.demand = nil
	if res, body := f.subscribeTo(centrifugo.LogsChannel(proxyHost, containerID)); res.StatusCode != http.StatusServiceUnavailable || body != "" {
		t.Errorf("nil demand manager: %d %q, want 503 and an empty body", res.StatusCode, body)
	}
	// events: needs no demand manager at all, so it is still answered.
	if res, body := f.subscribeTo(centrifugo.EventsChannel(proxyHost)); res.StatusCode != http.StatusOK ||
		strings.TrimSpace(body) != allowJSON() {
		t.Errorf("nil demand manager, events channel: %d %s, want 200 %s", res.StatusCode, body, allowJSON())
	}
}

// T33 — nothing this endpoint logs carries the username or the shared secret, on the allow, the
// refuse or the 401 path; what it does carry is the request id, the channel ids and the outcome
// (spec §6.7; MVP_DESIGN.md §2 invariant 2).
func TestSubscribeLogsCarryNoUserOrSecret(t *testing.T) {
	f := newProxyFixture(t)
	hookUser := "leakable-user-name"
	secret := proxySecretValue

	if res, _ := postHook(f.handler, http.MethodPost, &secret,
		hookBody(hookUser, centrifugo.LogsChannel(proxyHost, containerID)), nil); res.StatusCode != http.StatusOK {
		t.Fatalf("allow: %d, want 200", res.StatusCode)
	}
	f.authorizer.script(false, nil)
	if res, _ := postHook(f.handler, http.MethodPost, &secret,
		hookBody(hookUser, centrifugo.LogsChannel(proxyHost, containerID)), nil); res.StatusCode != http.StatusOK {
		t.Fatalf("refuse: %d, want 200", res.StatusCode)
	}
	wrong := secret + "x"
	if res, _ := postHook(f.handler, http.MethodPost, &wrong, hookBody(hookUser, "logs:*:x"), nil); res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("401: %d, want 401", res.StatusCode)
	}

	logs := f.logs.String()
	for _, leak := range []string{hookUser, proxySecretValue} {
		if strings.Contains(logs, leak) {
			t.Errorf("the logs carry %q:\n%s", leak, logs)
		}
	}
	line := logLine(f.logs, "centrifugo subscribe allowed")
	if line == nil || line["outcome"] != outcomeAllowed || line[logging.KeyHostID] != proxyHost ||
		line[logging.KeyContainerID] != containerID || line["stream_type"] != "logs" {
		t.Errorf("allowed line %v, want the outcome, the two ids and the stream type\n%s", line, logs)
	}
	if line := logLine(f.logs, "centrifugo subscribe refused"); line == nil || line["outcome"] != outcomeRefused ||
		line["reason"] != reasonForbidden {
		t.Errorf("refused line %v, want outcome %q and reason %q\n%s", line, outcomeRefused, reasonForbidden, logs)
	}
}

// The sub_refresh hook (spec MVP-M3-B11). Every case below drives the same real handler over the
// same real demand manager as the subscribe cases above, so what a refresh does to demand is
// observed through the entry's own consequences — the courtesy Stop*, the next Start* — rather
// than through a fake's bookkeeping.

// refreshUser is deliberately distinctive: nothing this endpoint logs may carry it.
const refreshUser = "leakable-refresh-user"

// refreshAs posts one refresh for an arbitrary user through the fixture's wired hook.
func (f *proxyFixture) refreshAs(user, channel string) (*http.Response, string) {
	secret := proxySecretValue
	return postHookTo(f.refresh, http.MethodPost, refreshPath, &secret, hookBody(user, channel), nil)
}

// T36 — case 1: an allowed refresh extends the subscription and renews the demand it already
// holds. Exactly one Renew, no second Acquire, no RPC of any kind on the wire (Renew touches
// expiresAt under a mutex), and the reply is byte-for-byte the measured allow. The line is debug,
// because at ~54 s per subscription an info line here would bury the refusals (spec AC1, AC4, D6).
func TestSubRefreshAllowedRenewsDemand(t *testing.T) {
	f := newProxyFixture(t)
	channel := centrifugo.LogsChannel(proxyHost, containerID)
	if res, body := f.subscribeTo(channel); res.StatusCode != http.StatusOK {
		t.Fatalf("subscribe: %d %s, want 200", res.StatusCode, body)
	}
	f.demand.reset(nil)
	f.authorizer.take()

	res, body := f.refreshAs(refreshUser, channel)
	if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != allowJSON() {
		t.Fatalf("refresh: %d %s, want 200 %s", res.StatusCode, body, allowJSON())
	}
	got, _ := f.demand.snapshot()
	wantRenew := "renew logs " + containerID
	if len(got) != 1 || got[0] != wantRenew {
		t.Errorf("demand calls %v, want exactly one %q and no acquire or release", got, wantRenew)
	}
	if calls := f.control.snapshot(); len(calls) != 1 || calls[0] != "start logs" {
		t.Errorf("control calls %v, want only the subscribe's own `start logs`: a refresh sends no RPC", calls)
	}
	line := logLine(f.logs, "centrifugo sub refresh allowed")
	if line == nil || line["level"] != "DEBUG" || line["outcome"] != outcomeAllowed ||
		line[logging.KeyHostID] != proxyHost || line[logging.KeyContainerID] != containerID {
		t.Errorf("allowed line %v, want a DEBUG line carrying the outcome and both ids\n%s", line, f.logs.String())
	}
	for _, leak := range []string{refreshUser, proxySecretValue} {
		if strings.Contains(f.logs.String(), leak) {
			t.Errorf("the logs carry %q:\n%s", leak, f.logs.String())
		}
	}
}

// T37 — case 2: authorization is re-decided by channel kind on every refresh, exactly as
// subscribe decides it — never a fabricated container id for an events: channel (spec AC2, D1;
// MVP_DESIGN.md §2 invariant 2).
func TestSubRefreshAuthorizesByChannelKind(t *testing.T) {
	for _, row := range []struct {
		name, channel string
		want          authzCall
		holdsDemand   bool
	}{
		{"logs", centrifugo.LogsChannel(proxyHost, containerID),
			authzCall{"container", proxyUser, proxyHost, containerID}, true},
		{"stats", centrifugo.StatsChannel(proxyHost, containerID),
			authzCall{"container", proxyUser, proxyHost, containerID}, true},
		{"events", centrifugo.EventsChannel(proxyHost), authzCall{"host", proxyUser, proxyHost, ""}, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newProxyFixture(t)
			if res, body := f.subscribeTo(row.channel); res.StatusCode != http.StatusOK {
				t.Fatalf("subscribe: %d %s, want 200", res.StatusCode, body)
			}
			f.demand.reset(nil)
			f.authorizer.take()

			res, body := f.refreshTo(row.channel)
			if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != allowJSON() {
				t.Fatalf("refresh: %d %s, want 200 %s", res.StatusCode, body, allowJSON())
			}
			if got := f.authorizer.take(); len(got) != 1 || got[0] != row.want {
				t.Errorf("authz calls %v, want exactly %v", got, row.want)
			}
			got, _ := f.demand.snapshot()
			if !row.holdsDemand && len(got) != 0 {
				t.Errorf("demand calls %v on an events: refresh, want none: it holds no demand", got)
			}
		})
	}
}

// T38 — case 3: a refresh refused on authorization hands the demand back exactly once, for the
// key its own channel names, and never renews. An events: refusal releases nothing, because it
// acquired nothing; a repeated refusal cannot drive the count below zero (spec AC2, AC3, D2, D3).
func TestSubRefreshRefusedReleasesDemandExactlyOnce(t *testing.T) {
	channel := centrifugo.LogsChannel(proxyHost, containerID)
	wantRelease := "release logs " + containerID

	t.Run("sole_viewer_revoked", func(t *testing.T) {
		f := newProxyFixture(t)
		if res, _ := f.subscribeTo(channel); res.StatusCode != http.StatusOK {
			t.Fatalf("subscribe: %d, want 200", res.StatusCode)
		}
		f.demand.reset(nil)
		f.authorizer.script(false, nil)

		res, body := f.refreshTo(channel)
		if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != expiredJSON {
			t.Fatalf("revoked refresh: %d %s, want 200 %s", res.StatusCode, body, expiredJSON)
		}
		got, _ := f.demand.snapshot()
		if len(got) != 1 || got[0] != wantRelease {
			t.Errorf("demand calls %v, want exactly one %q and no renew", got, wantRelease)
		}
		// The courtesy Stop* is what the last reference leaving does, so its arrival is the entry
		// being gone — the demand released rather than leaked.
		if calls := f.control.snapshot(); len(calls) != 2 || calls[1] != "stop logs" {
			t.Errorf("control calls %v, want the start then exactly one `stop logs`", calls)
		}
		if line := logLine(f.logs, "centrifugo sub refresh expired"); line == nil ||
			line["outcome"] != outcomeExpired || line["reason"] != reasonRevoked {
			t.Errorf("expired line %v, want outcome %q and reason %q\n%s", line, outcomeExpired,
				reasonRevoked, f.logs.String())
		}
	})

	t.Run("events_refusal_releases_nothing", func(t *testing.T) {
		f := newProxyFixture(t)
		f.authorizer.script(false, nil)
		res, body := f.refreshTo(centrifugo.EventsChannel(proxyHost))
		if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != expiredJSON {
			t.Fatalf("revoked events refresh: %d %s, want 200 %s", res.StatusCode, body, expiredJSON)
		}
		got, _ := f.demand.snapshot()
		if len(got) != 0 || len(f.control.snapshot()) != 0 {
			t.Errorf("demand %v, control %v; want none of either: events: holds no demand to release",
				got, f.control.snapshot())
		}
	})

	t.Run("repeated_refusal_keeps_accounting_sane", func(t *testing.T) {
		f := newProxyFixture(t)
		if res, _ := f.subscribeTo(channel); res.StatusCode != http.StatusOK {
			t.Fatalf("subscribe: %d, want 200", res.StatusCode)
		}
		f.authorizer.script(false, nil)
		for i := range 3 {
			if res, body := f.refreshTo(channel); res.StatusCode != http.StatusOK ||
				strings.TrimSpace(body) != expiredJSON {
				t.Fatalf("refusal %d: %d %s, want 200 %s", i+1, res.StatusCode, body, expiredJSON)
			}
		}
		// Release on a key already gone is a no-op, so three refusals send one Stop*, and the
		// next subscribe starts a clean entry rather than joining a negative one.
		if calls := f.control.snapshot(); len(calls) != 2 || calls[1] != "stop logs" {
			t.Errorf("control calls %v after three refusals, want exactly one `stop logs`", calls)
		}
		f.authorizer.script(true, nil)
		if res, _ := f.subscribeTo(channel); res.StatusCode != http.StatusOK {
			t.Fatalf("subscribe after the refusals: %d, want 200", res.StatusCode)
		}
		if calls := f.control.snapshot(); len(calls) != 3 || calls[2] != "start logs" {
			t.Errorf("control calls %v, want exactly one new `start logs`", calls)
		}
	})
}

// T39 — case 4: the failure D2 exists to prevent. Two browsers on one container, one of them
// revoked: the refusal drops that viewer's reference and no more, so the entry survives, no Stop*
// is sent, and the co-viewer's own next refresh still renews rather than restarting the Docker
// stream (spec AC3, §6.2).
func TestSubRefreshRefusalKeepsCoViewerDemand(t *testing.T) {
	f := newProxyFixture(t)
	channel := centrifugo.LogsChannel(proxyHost, containerID)
	for i := range 2 {
		if res, _ := f.subscribeTo(channel); res.StatusCode != http.StatusOK {
			t.Fatalf("subscribe %d: %d, want 200", i+1, res.StatusCode)
		}
	}
	f.demand.reset(nil)
	f.authorizer.script(false, nil)

	if res, body := f.refreshTo(channel); res.StatusCode != http.StatusOK ||
		strings.TrimSpace(body) != expiredJSON {
		t.Fatalf("revoked refresh: %d %s, want 200 %s", res.StatusCode, body, expiredJSON)
	}
	got, _ := f.demand.snapshot()
	if len(got) != 1 || got[0] != "release logs "+containerID {
		t.Errorf("demand calls %v, want exactly one release", got)
	}
	if calls := f.control.snapshot(); len(calls) != 1 || calls[0] != "start logs" {
		t.Errorf("control calls %v, want no `stop logs`: one viewer's revocation must not close "+
			"the other's Docker stream", calls)
	}

	f.authorizer.script(true, nil)
	f.demand.reset(nil)
	if res, body := f.refreshTo(channel); res.StatusCode != http.StatusOK ||
		strings.TrimSpace(body) != allowJSON() {
		t.Fatalf("co-viewer refresh: %d %s, want 200 %s", res.StatusCode, body, allowJSON())
	}
	got, _ = f.demand.snapshot()
	if len(got) != 1 || got[0] != "renew logs "+containerID {
		t.Errorf("demand calls %v, want a renew: the entry the co-viewer holds is still there", got)
	}
	if calls := f.control.snapshot(); len(calls) != 1 {
		t.Errorf("control calls %v, want still just the one start", calls)
	}
}

// T40 — case 5: an entry that expired under a live viewer is the self-healing branch. Renew
// answers ErrNoDemand, the handler re-acquires — exactly one Start*, one allow, and a warn line
// naming the lapse — and an Acquire that fails hands back what it asked for and answers transient
// (spec AC4, D5, D6; MVP-M3-B10 D12).
func TestSubRefreshReacquiresOnErrNoDemand(t *testing.T) {
	channel := centrifugo.LogsChannel(proxyHost, containerID)

	t.Run("entry_absent_reacquires", func(t *testing.T) {
		f := newProxyFixture(t)
		res, body := f.refreshTo(channel)
		if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != allowJSON() {
			t.Fatalf("lapsed refresh: %d %s, want 200 %s", res.StatusCode, body, allowJSON())
		}
		got, _ := f.demand.snapshot()
		if len(got) != 2 || got[0] != "renew logs "+containerID || got[1] != "acquire logs "+containerID {
			t.Errorf("demand calls %v, want a renew then exactly one acquire", got)
		}
		if calls := f.control.snapshot(); len(calls) != 1 || calls[0] != "start logs" {
			t.Errorf("control calls %v, want exactly one `start logs`", calls)
		}
		line := logLine(f.logs, "centrifugo sub refresh allowed")
		if line == nil || line["level"] != "WARN" || line["reason"] != reasonDemandLapsed {
			t.Errorf("lapse line %v, want a WARN line with reason %q\n%s", line, reasonDemandLapsed,
				f.logs.String())
		}
	})

	t.Run("acquire_failure_releases_then_503", func(t *testing.T) {
		f := newProxyFixture(t)
		f.demand.reset(demand.ErrDemandFull)
		res, body := f.refreshTo(channel)
		if res.StatusCode != http.StatusServiceUnavailable || body != "" {
			t.Fatalf("failed re-acquire: %d %q, want 503 and an empty body", res.StatusCode, body)
		}
		got, live := f.demand.snapshot()
		if len(got) != 3 || got[2] != "release logs "+containerID || len(live) != 1 || !live[0] {
			t.Errorf("demand calls %v, live contexts %v; want renew, acquire, then exactly one "+
				"compensating release on a live context", got, live)
		}
	})
}

// T41 — case 6: {"result":{}} is unreachable. Both reply fields carry omitempty, so the zero
// result marshals to exactly the body that makes a subscription non-expiring and kills the
// heartbeat silently; the one writer refuses it, and the only path that can produce a degenerate
// result — the ttl seam — answers 503 instead, releasing nothing (spec AC4, D11, §7 R-5/G-a).
func TestSubRefreshNeverEmitsEmptyResult(t *testing.T) {
	channel := centrifugo.LogsChannel(proxyHost, containerID)

	t.Run("degenerate_ttl_answers_transient", func(t *testing.T) {
		for _, ttl := range []time.Duration{0, -time.Second} {
			f := newProxyFixture(t)
			if res, _ := f.subscribeTo(channel); res.StatusCode != http.StatusOK {
				t.Fatalf("subscribe: %d, want 200", res.StatusCode)
			}
			f.demand.reset(nil)
			f.proxy.ttl = ttl

			res, body := f.refreshTo(channel)
			if res.StatusCode != http.StatusServiceUnavailable || body != "" {
				t.Errorf("ttl %v: %d %q, want 503 and an empty body, never a result", ttl, res.StatusCode, body)
			}
			got, _ := f.demand.snapshot()
			if len(got) != 1 || got[0] != "renew logs "+containerID {
				t.Errorf("ttl %v: demand calls %v; a kept subscription's reference must not be "+
					"released", ttl, got)
			}
		}
	})

	t.Run("guarded_writer", func(t *testing.T) {
		rec := httptest.NewRecorder()
		if err := writeRefresh(rec, refreshResult{}); err == nil || rec.Body.Len() != 0 {
			t.Errorf("writeRefresh(zero) = %v writing %q, want an error and nothing written",
				err, rec.Body.String())
		}
		for _, row := range []struct {
			res  refreshResult
			want string
		}{
			{refreshResult{ExpireAt: 1789646415}, `{"result":{"expire_at":1789646415}}`},
			{refreshResult{Expired: true}, expiredJSON},
		} {
			rec := httptest.NewRecorder()
			if err := writeRefresh(rec, row.res); err != nil {
				t.Fatalf("writeRefresh(%+v): %v", row.res, err)
			}
			if got := strings.TrimSpace(rec.Body.String()); got != row.want {
				t.Errorf("writeRefresh(%+v) wrote %s, want exactly %s", row.res, got, row.want)
			}
		}
	})
}

// T42 — case 7: every transient fault answers a non-200 with an empty body, which keeps the
// subscription alive — and therefore must release nothing, or a backend blip would hand back a
// reference a live viewer still owns (spec AC3, D3, §6.2).
func TestSubRefreshTransientKeepsSubscriptionAndReleasesNothing(t *testing.T) {
	channel := centrifugo.LogsChannel(proxyHost, containerID)
	for _, row := range []struct {
		name string
		br   func(*testing.T, *proxyFixture)
	}{
		{"authorizer_error", func(_ *testing.T, f *proxyFixture) {
			f.authorizer.script(true, errors.New("policy backend down"))
		}},
		{"nil_authorizer", func(_ *testing.T, f *proxyFixture) { f.proxy.authorizer = nil }},
		{"nil_demand", func(_ *testing.T, f *proxyFixture) { f.proxy.demand = nil }},
		{"renew_error", func(t *testing.T, f *proxyFixture) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := f.demand.inner.(*demand.Manager).Close(ctx); err != nil {
				t.Fatalf("closing the manager: %v", err)
			}
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newProxyFixture(t)
			if res, _ := f.subscribeTo(channel); res.StatusCode != http.StatusOK {
				t.Fatalf("subscribe: %d, want 200", res.StatusCode)
			}
			f.demand.reset(nil)
			row.br(t, f)

			res, body := f.refreshTo(channel)
			if res.StatusCode != http.StatusServiceUnavailable || body != "" {
				t.Fatalf("%s: %d %q, want 503 and an empty body", row.name, res.StatusCode, body)
			}
			got, _ := f.demand.snapshot()
			for _, call := range got {
				if strings.HasPrefix(call, "release ") {
					t.Errorf("%s: demand calls %v carry a release; a kept subscription's demand "+
						"must not be handed back", row.name, got)
				}
			}
			if calls := f.control.snapshot(); len(calls) != 1 {
				t.Errorf("%s: control calls %v, want only the subscribe's own start", row.name, calls)
			}
		})
	}
}

// T43 — case 8: everything the handler cannot make sense of ends the subscription rather than
// retrying it forever, and does so before a demand.Key exists — the one untrusted string goes
// through ParseChannel first (spec AC2; MVP_DESIGN.md §2 invariants 4 and 5).
func TestSubRefreshInvalidInputEndsSubscription(t *testing.T) {
	f := newProxyFixture(t)
	for _, row := range []struct{ name, user, channel string }{
		{"empty_user", "", centrifugo.LogsChannel(proxyHost, containerID)},
		{"unknown_namespace", proxyUser, "logz:" + proxyHost + ":" + containerID},
		{"missing_segment", proxyUser, "logs:" + proxyHost},
		{"wildcard", proxyUser, "logs:" + proxyHost + ":*"},
		{"invalid_host_id", proxyUser, "logs:" + strings.Repeat("h", 65) + ":" + containerID},
		{"invalid_container_id", proxyUser, "logs:" + proxyHost + ":a#b"},
	} {
		res, body := f.refreshAs(row.user, row.channel)
		if res.StatusCode != http.StatusOK || strings.TrimSpace(body) != expiredJSON {
			t.Errorf("%s: %d %s, want 200 %s", row.name, res.StatusCode, body, expiredJSON)
		}
	}
	got, _ := f.demand.snapshot()
	if calls := f.authorizer.take(); len(calls) != 0 || len(got) != 0 || len(f.control.snapshot()) != 0 {
		t.Errorf("authz %v, demand %v, control %v; want no call of any kind before the input is "+
			"understood", calls, got, f.control.snapshot())
	}

	secret := proxySecretValue
	over := fmt.Sprintf(`{"client":%q,"user":%q,"channel":%q}`, strings.Repeat("x", 5000), proxyUser,
		centrifugo.LogsChannel(proxyHost, containerID))
	res, body := postHookTo(f.refresh, http.MethodPost, refreshPath, &secret, over, nil)
	if res.StatusCode != http.StatusBadRequest || body != "" {
		t.Errorf("over-4KiB body: %d %q, want 400 and an empty body", res.StatusCode, body)
	}
}

// T44 — case 9: the refresh hook is wired exactly as the subscribe hook is — POST only, behind
// the shared secret, on the root mux and out of reach of the session middleware (spec AC5;
// MVP-M3-B10 D6, D7).
func TestSubRefreshRouteSecretAndMethod(t *testing.T) {
	f, h, control := newProxyRouteFixture(t)
	secret := proxySecretValue
	body := hookBody(proxyUser, centrifugo.LogsChannel(proxyHost, containerID))

	res, got := postHookTo(h, http.MethodPost, refreshPath, &secret, body, nil)
	if res.StatusCode != http.StatusOK || !strings.Contains(got, "expire_at") {
		t.Fatalf("wired refresh: %d %s, want 200 with an expire_at", res.StatusCode, got)
	}
	if calls := control.snapshot(); len(calls) != 1 || calls[0] != "start logs" {
		t.Errorf("control calls %v, want the lapsed refresh's one `start logs`", calls)
	}

	wrong := secret + "x"
	for _, row := range []struct {
		name   string
		secret *string
	}{{"absent", nil}, {"wrong", &wrong}} {
		res, got := postHookTo(h, http.MethodPost, refreshPath, row.secret, body, nil)
		if res.StatusCode != http.StatusUnauthorized || got != "" {
			t.Errorf("%s secret: %d %q, want 401 and an empty body", row.name, res.StatusCode, got)
		}
	}
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		if res, _ := postHookTo(h, method, refreshPath, &secret, "", nil); res.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s %s: %d, want 405", method, refreshPath, res.StatusCode)
		}
	}
	for _, rt := range protectedRoutes(f.deps) {
		if strings.Contains(rt.pattern, refreshPath) {
			t.Errorf("protectedRoutes carries %q; the hook must not sit behind withSession", rt.pattern)
		}
	}
	if _, err := scopeOf("POST " + refreshPath); err == nil {
		t.Errorf("scopeOf(%q) returned no error; a non-/api/ pattern is not a protected row", refreshPath)
	}
}

// T45 — case 10: the cross-file contract between deploy/centrifugo/config.json and this package.
// Nothing in `make gates` validates that file and `centrifugo checkconfig` returns exit 0 on a
// misspelled key, so the three things that silently break the heartbeat are asserted here: an
// endpoint no route serves, a timeout below the backend's own NATS bound, and a namespace that
// expires subscriptions without enabling the hook that renews them (spec AC5, D4, §7 R-3/G-b).
func TestCentrifugoProxyConfigMatchesRoutes(t *testing.T) {
	// BACKEND_NATS_REQUEST_TIMEOUT: the re-acquire branch sends an inline Start* bounded by it,
	// so Centrifugo's own timeout must sit above it or every recovery becomes a proxy timeout.
	const natsRequestBound = 5 * time.Second

	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "deploy", "centrifugo", "config.json"))
	if err != nil {
		t.Fatalf("reading the Centrifugo config: %v", err)
	}
	var cfg struct {
		Channel struct {
			Proxy map[string]struct {
				Endpoint string `json:"endpoint"`
				Timeout  string `json:"timeout"`
				HTTP     struct {
					StaticHeaders map[string]string `json:"static_headers"`
				} `json:"http"`
			} `json:"proxy"`
			Namespaces []map[string]any `json:"namespaces"`
		} `json:"channel"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("parsing the Centrifugo config: %v", err)
	}

	_, h, _ := newProxyRouteFixture(t)
	secret := proxySecretValue
	body := hookBody(proxyUser, centrifugo.LogsChannel(proxyHost, containerID))
	for _, name := range []string{"subscribe", "sub_refresh"} {
		proxy, ok := cfg.Channel.Proxy[name]
		if !ok {
			t.Fatalf("channel.proxy.%s is absent; without it Centrifugo makes no %s call at all", name, name)
		}
		endpoint, err := url.Parse(proxy.Endpoint)
		if err != nil {
			t.Fatalf("%s endpoint %q: %v", name, proxy.Endpoint, err)
		}
		// The configured path must be a path this backend actually serves.
		if res, got := postHookTo(h, http.MethodPost, endpoint.Path, &secret, body, nil); res.StatusCode != http.StatusOK {
			t.Errorf("%s endpoint %q: the wired mux answers %d %s, want 200 — the config points at "+
				"a route this backend does not serve", name, proxy.Endpoint, res.StatusCode, got)
		}
		timeout, err := time.ParseDuration(proxy.Timeout)
		if err != nil {
			t.Fatalf("%s timeout %q: %v", name, proxy.Timeout, err)
		}
		if timeout <= natsRequestBound {
			t.Errorf("%s timeout %v, want more than the %v NATS request bound it wraps", name,
				timeout, natsRequestBound)
		}
		// The static-header block is per-proxy, not global: a missing one un-authenticates the caller.
		if value := proxy.HTTP.StaticHeaders[HeaderProxySecret]; value == "" {
			t.Errorf("%s carries no %s static header (headers: %v)", name, HeaderProxySecret,
				proxy.HTTP.StaticHeaders)
		}
	}

	for _, ns := range cfg.Channel.Namespaces {
		if ns["subscribe_proxy_enabled"] != true {
			continue
		}
		if ns["sub_refresh_proxy_enabled"] != true {
			t.Errorf("namespace %v expires subscriptions but does not enable the sub_refresh proxy; "+
				"Centrifugo would unsubscribe every one of them ~9.6s after the TTL", ns["name"])
		}
	}
}

// unregisteredHost is a well-formed host id no registry in these cases holds (spec L1-M1-B03 D8).
const unregisteredHost = "host_02"

// assertNothingAsked fails if the authorizer, the demand manager or the agent saw any call.
func (f *proxyFixture) assertNothingAsked(t *testing.T) {
	t.Helper()
	if calls := f.authorizer.take(); len(calls) != 0 {
		t.Errorf("authorizer calls %v, want none", calls)
	}
	if got, _ := f.demand.snapshot(); len(got) != 0 {
		t.Errorf("demand calls %v, want none: no Acquire, Renew or Release", got)
	}
	if calls := f.control.snapshot(); len(calls) != 0 {
		t.Errorf("agent RPCs %v, want none", calls)
	}
}

// T1 (spec L1-M1-B03) — a well-formed channel whose host is unregistered is refused on both hooks
// with the existing wire shapes, before the authorizer, any demand call or any RPC. The stats
// refresh runs on an empty demand manager, the post-restart state in which the ErrNoDemand branch
// would otherwise re-Acquire (AC1, AC4; D6).
func TestProxyRefusesUnregisteredHost(t *testing.T) {
	for _, row := range []struct {
		name, channel string
		refresh       bool
		body, msg     string
	}{
		{"subscribe_logs", centrifugo.LogsChannel(unregisteredHost, containerID), false, refusedJSON, "centrifugo subscribe refused"},
		{"subscribe_events", centrifugo.EventsChannel(unregisteredHost), false, refusedJSON, "centrifugo subscribe refused"},
		{"refresh_stats_with_no_demand", centrifugo.StatsChannel(unregisteredHost, containerID), true, expiredJSON, "centrifugo sub refresh expired"},
		{"refresh_events", centrifugo.EventsChannel(unregisteredHost), true, expiredJSON, "centrifugo sub refresh expired"},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newProxyFixture(t)
			call := f.subscribeTo
			if row.refresh {
				call = f.refreshTo
			}
			if res, body := call(row.channel); res.StatusCode != http.StatusOK || strings.TrimSpace(body) != row.body {
				t.Errorf("POST = %d %s, want 200 %s", res.StatusCode, body, row.body)
			}
			f.assertNothingAsked(t)
			var lines []map[string]any
			for _, line := range strings.Split(f.logs.String(), "\n") {
				var m map[string]any
				if json.Unmarshal([]byte(line), &m) == nil && m["msg"] == row.msg {
					lines = append(lines, m)
				}
			}
			if len(lines) != 1 || lines[0]["reason"] != reasonUnregisteredHost || lines[0][logging.KeyHostID] != unregisteredHost {
				t.Errorf("%q lines %v, want exactly one with reason %s and host_id %s", row.msg, lines, reasonUnregisteredHost, unregisteredHost)
			}
		})
	}
}

// T2 (spec L1-M1-B03) — a registry failure is never "unregistered": both hooks answer the
// transient 503 with an empty body (a refresh keeps the subscription, never expired), asking
// neither the authorizer nor the demand manager. A nil Deps.Hosts behind a fully wired handler is
// the same fault, not a panic (AC3; D4, §7 gotcha 1).
func TestProxyRegistryFailureIsTransient(t *testing.T) {
	channel := centrifugo.LogsChannel(proxyHost, containerID)
	secret := proxySecretValue
	for _, row := range []struct {
		name string
		call func(*proxyFixture) (*http.Response, string)
	}{
		{"subscribe_registry_error", func(f *proxyFixture) (*http.Response, string) {
			f.hosts.err = errors.New("registry unavailable")
			return f.subscribeTo(channel)
		}},
		{"refresh_registry_error", func(f *proxyFixture) (*http.Response, string) {
			f.hosts.err = errors.New("registry unavailable")
			return f.refreshTo(channel)
		}},
		{"subscribe_with_no_registry_wired", func(f *proxyFixture) (*http.Response, string) {
			h := NewHandler(Deps{Logger: f.proxy.log, Metrics: http.NotFoundHandler(), Authorizer: f.authorizer,
				Demand: f.demand, CentrifugoProxySecret: proxySecretValue})
			return postHook(h, http.MethodPost, &secret, hookBody(proxyUser, channel), nil)
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newProxyFixture(t)
			if res, body := row.call(f); res.StatusCode != http.StatusServiceUnavailable || body != "" {
				t.Errorf("POST = %d %q, want 503 and an empty body", res.StatusCode, body)
			}
			f.assertNothingAsked(t)
		})
	}
}
