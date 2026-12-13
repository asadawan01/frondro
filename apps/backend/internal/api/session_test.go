package api

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/packages/metrics"
)

// T2 — every /api/ path, registered or not, returns 401 for each kind of missing or bad session
// before any handler, validation or authz runs; health and metrics stay open; nil auth deps
// fail closed (spec MVP-M1-B03 AC1, AC4, D1, D11, D12).
func TestSessionRequired(t *testing.T) {
	authorizer := &fakeAuthorizer{allow: true}
	f := newAuthFixture(t, authorizer)
	calls := &atomic.Int32{}
	h := newHandler(f.deps, standIns(calls))

	variants := map[string]*http.Cookie{
		"none":         nil,
		"garbage":      {Name: SessionCookieName, Value: "not-a-token"}, //nolint:gosec // G124: a request cookie
		"other_key":    sessionFor(t, newSessions(t, "b03-a-different-signing-key-0123456789abc", fixtureNow), "admin"),
		"expired":      sessionFor(t, newSessions(t, fixtureKey, fixtureNow.Add(-auth.DefaultSessionTTL)), "admin"),
		"unknown_user": sessionFor(t, f.sessions, "ghost"),
	}
	paths := []struct{ method, path string }{
		{http.MethodGet, "/api/v1/me"},
		{http.MethodGet, "/api/v1/hosts"},
		{http.MethodGet, "/api/v1/hosts/host.01/standin"},
		{http.MethodGet, "/api/v1/standin"},
		{http.MethodGet, "/api/v1/hosts/host_01/standin"},
		{http.MethodGet, "/api/v1/hosts/host_01/containers/" + containerID + "/standin"},
		{http.MethodPost, "/api/v1/realtime/token"},
		{http.MethodPatch, "/api/v1/admin/standin/tok_01"},
		{http.MethodGet, "/api/x"},
	}
	for name, cookie := range variants {
		for _, p := range paths {
			if res, body := serve(h, p.method, p.path, "", "", cookie); res.StatusCode != http.StatusUnauthorized ||
				strings.TrimSpace(body) != `{"version":1,"error":"unauthenticated"}` {
				t.Errorf("%s session, %s %s: %d %s, want 401 unauthenticated", name, p.method, p.path, res.StatusCode, body)
			}
		}
	}
	if calls.Load() != 0 || len(authorizer.take()) != 0 {
		t.Errorf("without a session: %d handler runs and authz calls made, want none", calls.Load())
	}

	valid := sessionFor(t, f.sessions, "admin")
	if res, _ := serve(h, http.MethodGet, "/api/x", "", "", valid); res.StatusCode != http.StatusNotFound {
		t.Errorf("valid session, /api/x: %d, want 404", res.StatusCode)
	}
	if res, _ := serve(h, http.MethodGet, "/api/v1/standin", "", "", valid); res.StatusCode != http.StatusOK || calls.Load() != 1 {
		t.Errorf("valid session, /api/v1/standin: %d after %d handler runs, want 200 after 1", res.StatusCode, calls.Load())
	}
	for _, open := range []string{"/health/live", "/metrics"} {
		if res, _ := serve(h, http.MethodGet, open, "", "", nil); res.StatusCode != http.StatusOK {
			t.Errorf("%s without a session: %d, want 200", open, res.StatusCode)
		}
	}
	nilAuth := newHandler(Deps{Metrics: metrics.NewBackend().Registry.Handler()}, standIns(calls))
	if res, _ := serve(nilAuth, http.MethodGet, "/api/v1/standin", "", "", valid); res.StatusCode != http.StatusUnauthorized {
		t.Errorf("nil Auth and Sessions: %d, want 401", res.StatusCode)
	}
}
