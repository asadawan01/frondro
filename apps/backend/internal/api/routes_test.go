package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/packages/logging"
)

var containerID = strings.Repeat("0123456789abcdef", 4)

type authzCall struct{ method, user, hostID, containerID string }

// fakeAuthorizer records every call and answers with a scripted (allow, err); deny refuses a host
// id (host calls) or a container id (container calls).
type fakeAuthorizer struct {
	mu    sync.Mutex
	calls []authzCall
	allow bool
	err   error
	deny  map[string]bool
}

func (f *fakeAuthorizer) record(c authzCall) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
	key := c.hostID
	if c.method == "container" {
		key = c.containerID
	}
	return f.allow && !f.deny[key], f.err
}

func (f *fakeAuthorizer) CanViewHost(_ context.Context, u auth.User, hostID string) (bool, error) {
	return f.record(authzCall{"host", u.Username, hostID, ""})
}

func (f *fakeAuthorizer) CanViewContainer(_ context.Context, u auth.User, hostID, cid string) (bool, error) {
	return f.record(authzCall{"container", u.Username, hostID, cid})
}

func (f *fakeAuthorizer) CanAdminister(_ context.Context, u auth.User) (bool, error) {
	return f.record(authzCall{"admin", u.Username, "", ""})
}

func (f *fakeAuthorizer) script(allow bool, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allow, f.err = allow, err
}

func (f *fakeAuthorizer) take() []authzCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

// standIns are test-only protected rows, one per scope, whose handler counts its runs.
func standIns(calls *atomic.Int32) []apiRoute {
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	return []apiRoute{
		{"GET /api/v1/standin", h},
		{"GET /api/v1/hosts/{hostId}/standin", h},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}/standin", h},
		{"GET /api/v1/admin/standin", h},
		{"PATCH /api/v1/admin/standin/{tokenId}", h},
	}
}

// requestFor turns a route pattern into a method and a path for hostID and containerID; any other
// wildcard becomes id_01.
func requestFor(pattern, hostID string) (method, path string) {
	method, path = http.MethodGet, pattern
	if m, rest, ok := strings.Cut(pattern, " "); ok {
		method, path = m, strings.TrimSpace(rest)
	}
	segments := strings.Split(strings.NewReplacer("{hostId}", hostID, "{containerId}", containerID).Replace(path), "/")
	for i, s := range segments {
		if strings.HasPrefix(s, "{") {
			segments[i] = "id_01"
		}
	}
	return method, strings.Join(segments, "/")
}

func logLine(logs *bytes.Buffer, msg string) map[string]any {
	for _, line := range strings.Split(logs.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil && m["msg"] == msg {
			return m
		}
	}
	return nil
}

// T3 — the authz guard: on every scoped stand-in and every scoped row of the real route table,
// false is 403 and an error is 500 without running the handler, after exactly one call carrying
// the session user and path ids (an admin row: the user only, its log line no host or username);
// ids are validated before authz, an admin id never; unscoped rows never call it; a nil
// authorizer denies (spec MVP-M1-B03 AC1, AC4, D1, D2, D12, D13; spec L1-M7-B20 AC4, D8, D10, D13).
func TestAuthzGuard(t *testing.T) {
	authorizer := &fakeAuthorizer{}
	f := newAuthFixture(t, authorizer)
	calls := &atomic.Int32{}
	routes := append(standIns(calls), protectedRoutes(f.deps)...)
	h := newHandler(f.deps, routes)
	cookie := sessionFor(t, f.sessions, "admin")

	scoped := 0
	for _, rt := range routes {
		scope, _ := scopeOf(rt.pattern)
		if scope == scopeNone {
			continue
		}
		scoped++
		want := authzCall{"host", "admin", "host_01", ""}
		switch scope {
		case scopeContainer:
			want = authzCall{"container", "admin", "host_01", containerID}
		case scopeAdmin:
			want = authzCall{"admin", "admin", "", ""}
		}
		method, path := requestFor(rt.pattern, "host_01")

		authorizer.script(false, nil)
		res, body := serve(h, method, path, "", "", cookie)
		if got := authorizer.take(); res.StatusCode != http.StatusForbidden || strings.TrimSpace(body) != `{"version":1,"error":"forbidden"}` ||
			len(got) != 1 || got[0] != want {
			t.Errorf("%s deny: %d %s after calls %v, want 403 forbidden after exactly %v", rt.pattern, res.StatusCode, body, got, want)
		}

		authorizer.script(true, errors.New("secret-detail"))
		f.logs.Reset()
		res, body = serve(h, method, path, "", "", cookie)
		got, line := authorizer.take(), logLine(f.logs, "authorization check failed")
		if res.StatusCode != http.StatusInternalServerError || strings.TrimSpace(body) != `{"version":1,"error":"internal_error"}` || len(got) != 1 {
			t.Errorf("%s error: %d %s after %d calls, want 500 internal_error after 1", rt.pattern, res.StatusCode, body, len(got))
		}
		if line == nil || line["level"] != "ERROR" || line[logging.KeyRequestID] != res.Header.Get(HeaderRequestID) {
			t.Errorf("%s error: log line %v, want Error with request_id\n%s", rt.pattern, line, f.logs)
			continue
		}
		if scope == scopeAdmin {
			_, host := line[logging.KeyHostID]
			_, container := line[logging.KeyContainerID]
			named := slices.ContainsFunc(slices.Collect(maps.Values(line)), func(v any) bool { return v == "admin" })
			if host || container || named {
				t.Errorf("%s error: log line %v carries a host_id, a container_id or the username", rt.pattern, line)
			}
		} else if line[logging.KeyHostID] != "host_01" || (scope == scopeContainer && line[logging.KeyContainerID] != containerID) {
			t.Errorf("%s error: log line %v, want host_id and any container_id", rt.pattern, line)
		}
	}
	if scoped < 4 || calls.Load() != 0 {
		t.Fatalf("%d scoped rows, %d handler runs on deny or error; want at least the 4 stand-ins and no runs", scoped, calls.Load())
	}

	authorizer.script(true, nil)
	for _, p := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/hosts/host_01/standin"},
		{http.MethodGet, "/api/v1/hosts/host_01/containers/" + containerID + "/standin"},
		{http.MethodGet, "/api/v1/admin/standin"},
		{http.MethodPatch, "/api/v1/admin/standin/Not.A~Valid%20HostId"}, // D8: the admin scope validates no id
	} {
		if res, _ := serve(h, p.method, p.path, "", "", cookie); res.StatusCode != http.StatusOK || len(authorizer.take()) != 1 {
			t.Errorf("allow, %s %s: %d, want 200 after one authz call", p.method, p.path, res.StatusCode)
		}
	}
	for path, code := range map[string]string{
		"/api/v1/hosts/host%2E01/standin":                                    "invalid_host_id",
		"/api/v1/hosts/host%2E01/containers/" + containerID + "/standin":     "invalid_host_id",
		"/api/v1/hosts/host_01/containers/a%20b/standin":                     "invalid_container_id",
		"/api/v1/hosts/" + strings.Repeat("h", 65) + "/containers/x/standin": "invalid_host_id",
	} {
		if res, body := serve(h, http.MethodGet, path, "", "", cookie); res.StatusCode != http.StatusBadRequest ||
			strings.TrimSpace(body) != `{"version":1,"error":"`+code+`"}` {
			t.Errorf("%s: %d %s, want 400 %s", path, res.StatusCode, body, code)
		}
	}
	if res, _ := serve(h, http.MethodGet, "/api/v1/standin", "", "", cookie); res.StatusCode != http.StatusOK {
		t.Errorf("unscoped stand-in: %d, want 200", res.StatusCode)
	}
	if got := authorizer.take(); len(got) != 0 || calls.Load() != 5 {
		t.Errorf("invalid ids and the unscoped row made authz calls %v and %d handler runs; want none and 5", got, calls.Load())
	}

	d := f.deps
	d.Authorizer = nil
	nilAuthz := newHandler(d, standIns(calls))
	for _, path := range []string{"/api/v1/hosts/host_01/standin", "/api/v1/admin/standin"} {
		if res, _ := serve(nilAuthz, http.MethodGet, path, "", "", cookie); res.StatusCode != http.StatusForbidden {
			t.Errorf("nil Authorizer, %s: %d, want 403", path, res.StatusCode)
		}
	}
}

// T2 (spec L1-M7-B20) — a non-admin is refused on an admin route through every real layer: the
// file's role → Lookup → CanAdminister → the guard; the role never reaches the view checks, and
// /me carries it (spec L1-M7-B20 AC1, AC4, AC5).
func TestAdminScopeRealPolicy(t *testing.T) {
	f := newAuthFixture(t, authz.AllowAuthenticated())
	calls := &atomic.Int32{}
	h := newHandler(f.deps, append(standIns(calls), protectedRoutes(f.deps)...))
	viewer, admin := sessionFor(t, f.sessions, "viewer"), sessionFor(t, f.sessions, "admin")
	const forbidden = `{"version":1,"error":"forbidden"}`

	for _, r := range []struct {
		cookie       *http.Cookie
		method, path string
		status       int
		body         string
	}{
		{viewer, http.MethodGet, "/api/v1/admin/standin", http.StatusForbidden, forbidden},
		{viewer, http.MethodPatch, "/api/v1/admin/standin/tok_01", http.StatusForbidden, forbidden},
		{nil, http.MethodGet, "/api/v1/admin/standin", http.StatusUnauthorized, `{"version":1,"error":"unauthenticated"}`},
		{viewer, http.MethodGet, "/api/v1/me", http.StatusOK, `{"version":1,"user":{"username":"viewer","role":"viewer"},"centralVersion":"dev"}`},
		{admin, http.MethodGet, "/api/v1/me", http.StatusOK, `{"version":1,"user":{"username":"admin","role":"admin"},"centralVersion":"dev"}`},
	} {
		if res, body := serve(h, r.method, r.path, "", "", r.cookie); res.StatusCode != r.status || strings.TrimSpace(body) != r.body {
			t.Errorf("%s %s: %d %s, want %d %s", r.method, r.path, res.StatusCode, body, r.status, r.body)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("%d handler runs on a refused admin route, want none", calls.Load())
	}
	for _, r := range []struct {
		cookie       *http.Cookie
		method, path string
	}{
		{viewer, http.MethodGet, "/api/v1/hosts/host_01/standin"},
		{admin, http.MethodGet, "/api/v1/admin/standin"},
		{admin, http.MethodPatch, "/api/v1/admin/standin/tok_01"},
	} {
		if res, body := serve(h, r.method, r.path, "", "", r.cookie); res.StatusCode != http.StatusOK {
			t.Errorf("%s %s: %d %s, want 200", r.method, r.path, res.StatusCode, body)
		}
	}
	if calls.Load() != 3 {
		t.Errorf("%d handler runs, want 3", calls.Load())
	}
}

// fakeCounter is a scripted persistence.UserCounter that records the name each call leaves out.
type fakeCounter struct {
	n      int
	err    error
	except []string
}

func (c *fakeCounter) CountUsersExcept(_ context.Context, username string) (int, error) {
	c.except = append(c.except, username)
	return c.n, c.err
}

// W17-T6 — the people count through the real route table: any signed-in role reads it, it leaves
// out exactly the sre-agent identity, and it fails closed with no detail (spec L2-M4-W17 AC3, D2, D4).
func TestUserCountRoute(t *testing.T) {
	f := newAuthFixture(t, authz.AllowAuthenticated())
	viewer := sessionFor(t, f.sessions, "viewer")
	for _, r := range []struct {
		name    string
		counter *fakeCounter // nil → Deps.Users nil
		cookie  *http.Cookie
		status  int
		body    string
		asked   []string
	}{
		{"viewer", &fakeCounter{n: 2}, viewer, http.StatusOK, `{"version":1,"people":2}`, []string{"sre-agent"}},
		{"signed_out", &fakeCounter{n: 2}, nil, http.StatusUnauthorized, `{"version":1,"error":"unauthenticated"}`, nil},
		{"nil_users", nil, viewer, http.StatusInternalServerError, internalJSON, nil},
		{"store_error", &fakeCounter{err: errors.New("secret-detail")}, viewer, http.StatusInternalServerError, internalJSON, []string{"sre-agent"}},
	} {
		t.Run(r.name, func(t *testing.T) {
			d := f.deps
			if r.counter != nil {
				d.Users = r.counter
			}
			res, body := serve(newHandler(d, protectedRoutes(d)), http.MethodGet, "/api/v1/users/count", "", "", r.cookie)
			if res.StatusCode != r.status || strings.TrimSpace(body) != r.body {
				t.Errorf("%d %s, want %d %s", res.StatusCode, body, r.status, r.body)
			}
			if r.counter != nil && !slices.Equal(r.counter.except, r.asked) {
				t.Errorf("counter asked to leave out %q, want %q", r.counter.except, r.asked)
			}
		})
	}
}

// T4 — a route's scope comes from its path: the admin subtree (none or one {…Id}, or exactly
// hosts/{hostId}/containers/{containerId} under it, spec L1-M9-B28 D1, R1, or hosts/{hostId} with at
// most one literal segment after it, spec L2-M5-B12 D10), else its wildcards; any
// other set, a %, or a non-literal first three segments make newHandler panic naming the pattern,
// so no route can escape the guard and no pattern that can match an admin URL skips the admin
// check (spec MVP-M1-B03 AC4, D1; spec L1-M7-B20 AC3, D6, D7, D9).
func TestScopeOf(t *testing.T) {
	for _, r := range []struct {
		pattern string
		want    routeScope
		ok      bool
	}{
		{"GET /api/v1/hosts", scopeNone, true},
		{"GET /api/v1/hosts/{hostId}", scopeHost, true},
		{"GET /api/v1/hosts/{hostId}/containers/{containerId}", scopeContainer, true},
		{"/api/v1/hosts/{hostId}/containers/{containerId}/logs", scopeContainer, true},
		{"GET /api/v1/things/{id}", scopeNone, false},
		{"GET /api/v1/containers/{containerId}", scopeNone, false},
		{"GET /api/v1/containers/{containerId}/hosts/{hostId}", scopeNone, false},
		{"GET /api/v1/hosts/{hostId...}", scopeNone, false},
		{"GET /api/v1/{$}", scopeNone, false},
		{"GET /v1/hosts/{hostId}", scopeNone, false},
		{"GET /api/v1/admin", scopeAdmin, true},
		{"GET /api/v1/admin/mcp-tokens", scopeAdmin, true},
		{"PATCH /api/v1/admin/mcp-tokens/{tokenId}", scopeAdmin, true},
		{"/api/v1/admin/", scopeAdmin, true},
		{"GET /api/v1/administrators", scopeNone, true},
		{"GET /api/v1/admin/hosts/{hostId}", scopeAdmin, true},
		{"POST /api/v1/admin/hosts/{hostId}/token", scopeAdmin, true},
		{"GET /api/v1/admin/x/{hostId}", scopeNone, false},
		{"GET /api/v1/admin/x/hosts/{hostId}", scopeNone, false},
		{"GET /api/v1/admin/hosts/{containerId}", scopeNone, false},
		{"GET /api/v1/admin/hosts/{hostId...}", scopeNone, false},
		{"GET /api/v1/admin/hosts/{hostId}/a/b", scopeNone, false},
		{"DELETE /api/v1/admin/hosts/{hostId}/tokens/{tokenId}", scopeNone, false},
		{"GET /api/v1/admin/hosts/{hostId}/containers/{containerId}", scopeAdmin, true},
		{"DELETE /api/v1/admin/hosts/{hostId}/containers/{containerId}/logs", scopeAdmin, true},
		{"GET /api/v1/admin/containers/{containerId}/hosts/{hostId}", scopeNone, false},
		{"GET /api/v1/admin/x/hosts/{hostId}/containers/{containerId}", scopeNone, false},
		{"GET /api/v1/admin/hosts/{hostId}/containers/{containerId}/t/{tokenId}", scopeNone, false},
		{"DELETE /api/v1/admin/a/{aId}/b/{bId}", scopeNone, false},
		{"GET /api/v1/admin/{token}", scopeNone, false},
		{"GET /api/v1/admin/{tokenId...}", scopeNone, false},
		{"GET /api/v1/tokens/{tokenId}", scopeNone, false},
		{"GET /api/v1/hosts/{hostId}/tokens/{tokenId}", scopeNone, false},
		{"GET /api/v1/%61dmin/x", scopeNone, false},
		{"GET /api/{version}/admin/x", scopeNone, false},
		{"GET /api/v1/{resource}/x", scopeNone, false},
		{"/api/v1/", scopeNone, false},
	} {
		if got, err := scopeOf(r.pattern); (err == nil) != r.ok || got != r.want {
			t.Errorf("scopeOf(%q) = %v, %v; want %v, ok=%v", r.pattern, got, err, r.want, r.ok)
		}
	}

	// One negative control per refusal family: an unknown wildcard, a wildcard outside the admin
	// prefix, a view wildcard under it, and an escaped admin literal.
	for _, pattern := range []string{"GET /api/v1/hosts/{host}", "GET /api/v1/tokens/{tokenId}",
		"GET /api/v1/admin/archive/{hostId}", "GET /api/v1/%61dmin/x"} {
		panicked := func() (msg string) {
			defer func() { msg = fmt.Sprint(recover()) }()
			newHandler(Deps{Metrics: http.NotFoundHandler()}, []apiRoute{{pattern, http.NotFoundHandler()}})
			return ""
		}()
		if !strings.Contains(panicked, pattern) {
			t.Errorf("newHandler with %q: recovered %q, want a panic naming the pattern", pattern, panicked)
		}
	}
}
