package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore/metricstorefake"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
)

// adminMCPToken is a real MCP token store in t.TempDir() holding one admin token minted at run
// time (no token literal, D-78).
func adminMCPToken(t *testing.T) (persistence.MCPTokens, string) {
	t.Helper()
	store, err := persistence.OpenMCPTokens(filepath.Join(t.TempDir(), "mcp-tokens.json"), nil)
	if err != nil {
		t.Fatalf("OpenMCPTokens: %v", err)
	}
	token, sum := auth.NewMCPToken()
	if _, err := store.CreateMCPToken(context.Background(), persistence.MCPTokenInput{Label: "api test", Owner: "admin",
		ExpiresAt: time.Now().Add(24 * time.Hour), SHA256: sum}); err != nil {
		t.Fatalf("CreateMCPToken: %v", err)
	}
	return store, token
}

// newMCPFixture is the resource fixture with adminMCPToken's store; enabled sets Deps.MCPEnabled.
func newMCPFixture(t *testing.T, enabled bool) (*resourceFixture, string) {
	t.Helper()
	store, token := adminMCPToken(t)
	rf := newResourceFixture(t)
	rf.deps.MCPEnabled, rf.deps.MCPTokens = enabled, store
	return rf, token
}

// mcpRequest sends one MCP request through the real root mux built from d.
func mcpRequest(d Deps, method, body, bearer string, cookie *http.Cookie) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", "2025-11-25")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	NewHandler(d).ServeHTTP(rec, req)
	return rec
}

func toolCall(name string) string {
	return `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + name + `","arguments":{}}}`
}

// T17–T19 — the mount and the credential boundary: disabled is ServeMux's 404 on every method;
// enabled refuses a missing bearer and a cookie alone with the bearer 401 and a non-POST with 405,
// before anything is asked; a valid token reaches the tools as its user, over the same gated
// requests, registry and authorizer as REST (spec L1-M6-B18 AC2, AC1; D11, D17, D18).
func TestMCPRoute(t *testing.T) {
	t.Run("disabled_is_404", func(t *testing.T) {
		rf, token := newMCPFixture(t, false)
		for _, method := range []string{http.MethodPost, http.MethodGet} {
			if rec := mcpRequest(rf.deps, method, toolCall("list_hosts"), token, nil); rec.Code != http.StatusNotFound {
				t.Errorf("%s /mcp disabled = %d %s, want 404", method, rec.Code, rec.Body)
			}
		}
	})

	t.Run("unauthenticated_is_401", func(t *testing.T) {
		rf, _ := newMCPFixture(t, true)
		for name, cookie := range map[string]*http.Cookie{"no_header": nil, "session_cookie_only": rf.cookie} {
			rec := mcpRequest(rf.deps, http.MethodPost, toolCall("list_hosts"), "", cookie)
			if rec.Code != http.StatusUnauthorized || !slices.Equal(rec.Result().Header.Values("WWW-Authenticate"), []string{"Bearer"}) {
				t.Errorf("%s: %d, WWW-Authenticate %q; want 401 Bearer", name, rec.Code, rec.Result().Header.Values("WWW-Authenticate"))
			}
		}
		if rec := mcpRequest(rf.deps, http.MethodGet, "", "", nil); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("GET /mcp enabled = %d, want 405", rec.Code)
		}
		nilStore, token := newMCPFixture(t, true) // fail closed: enabled with no store (spec L1-M7-B21 D20)
		nilStore.deps.MCPTokens = nil
		if rec := mcpRequest(nilStore.deps, http.MethodPost, toolCall("list_hosts"), token, nil); rec.Code != http.StatusUnauthorized {
			t.Errorf("a valid token with a nil MCPTokens = %d, want 401", rec.Code)
		}
		if a, z := rf.agent.take(), rf.authz.take(); len(a) != 0 || len(z) != 0 {
			t.Errorf("agent calls %v, authz calls %v; want none before authentication", a, z)
		}
	})

	t.Run("token_reaches_the_tools", func(t *testing.T) {
		rf, token := newMCPFixture(t, true)
		rec := mcpRequest(rf.deps, http.MethodPost, toolCall("list_hosts"), token, nil)
		if body := rec.Body.String(); rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" ||
			!strings.Contains(body, `"hostId":"host_01"`) || !strings.Contains(body, `"hostId":"host_02"`) {
			t.Errorf("list_hosts = %d %q %s; want 200 application/json with both hosts", rec.Code, rec.Header().Get("Content-Type"), body)
		}
		if calls := rf.authz.take(); len(calls) != 2 || calls[0].user != "admin" || calls[1].user != "admin" {
			t.Errorf("authz calls %+v; want one per host, as the token's user admin", calls)
		}
		if rec := mcpRequest(rf.deps, http.MethodPost, toolCall("list_containers"), token, nil); rec.Code != http.StatusOK {
			t.Fatalf("list_containers = %d %s", rec.Code, rec.Body)
		}
		var asked []string
		for _, c := range rf.agent.take() {
			if c.method == "containers.list" && c.requestID != "" {
				asked = append(asked, c.hostID)
			}
		}
		if slices.Sort(asked); !slices.Equal(asked, []string{"host_01", "host_02"}) {
			t.Errorf("Deps.Requests listed %v with a request id; want host_01 and host_02", asked)
		}
	})

	// T7 of L2-M2-B06 (AC4; D2, D3, D13): get_container_stats_history reads Deps.MetricsHistory as
	// the token's owner, and the direct form asks no agent.
	t.Run("metrics_history_reaches_the_reader", func(t *testing.T) {
		f := newStatsHistoryFixture(t, map[string][]float64{"rollup rate container_cpu_usage_seconds_total": {0, 0.125}})
		store, token := adminMCPToken(t)
		f.deps.MCPEnabled, f.deps.MCPTokens = true, store
		rec := mcpRequest(f.deps, http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":`+
			`"get_container_stats_history","arguments":{"container":"`+containerID+`","host":"host_01",`+
			`"since":"2026-11-24T04:00:00Z","until":"2026-11-24T14:00:00Z","points":10}}}`, token, nil)
		if body := rec.Body.String(); rec.Code != http.StatusOK || strings.Contains(body, `"isError":true`) ||
			!strings.Contains(body, `"stepSeconds":3600`) || !strings.Contains(body, `"tier":"rollup"`) {
			t.Errorf("get_container_stats_history = %d %s; want 200 with 1 h steps and a rollup segment", rec.Code, body)
		}
		calls := f.store.Calls()
		if len(calls) == 0 || slices.ContainsFunc(calls, func(c metricstorefake.Call) bool { return c.Caller != "admin" }) {
			t.Errorf("store calls %+v; want some, every one as the token owner admin", calls)
		}
		if a := f.agent.take(); len(a) != 0 {
			t.Errorf("agent calls %v; want none in the direct form", a)
		}
	})
}
