package mcp

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/packages/logging"
)

const sessionKey = "b16-session-signing-key-0123456789abcdef" //nolint:gosec // G101: a test fixture, not a credential

var t0 = time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)

// fakeProvider knows admin and other, records every Lookup, and returns err for all when set.
type fakeProvider struct {
	err     error
	lookups []string
}

func (p *fakeProvider) Authenticate(context.Context, string, string) (auth.User, error) {
	return auth.User{}, auth.ErrInvalidCredentials
}

func (p *fakeProvider) Lookup(_ context.Context, username string) (auth.User, error) {
	p.lookups = append(p.lookups, username)
	switch {
	case p.err != nil:
		return auth.User{}, p.err
	case username == "admin" || username == "other":
		return auth.User{Username: username}, nil
	}
	return auth.User{}, auth.ErrUnknownUser
}

// countingStore wraps the real store: it counts MCPTokenByHash calls and fails them with err
// when set (spec L1-M7-B21 §10.2).
type countingStore struct {
	persistence.MCPTokens
	byHash int
	err    error
}

func (s *countingStore) MCPTokenByHash(ctx context.Context, sum [32]byte) (persistence.MCPToken, error) {
	s.byHash++
	if s.err != nil {
		return persistence.MCPToken{}, s.err
	}
	return s.MCPTokens.MCPTokenByHash(ctx, sum)
}

type fixture struct {
	provider *fakeProvider
	store    *countingStore
	now      time.Time // the one clock the store and the bearer share
	logs     *bytes.Buffer
	handler  http.Handler
	calls    int
	user     auth.User
	sawAuth  bool
}

// newFixture wraps a recording next in RequireBearer over a real token store in t.TempDir(), a
// clock at t0 and a request id of rid-1.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{provider: &fakeProvider{}, logs: &bytes.Buffer{}, now: t0}
	clock := func() time.Time { return f.now }
	store, err := persistence.OpenMCPTokens(filepath.Join(t.TempDir(), "t.json"), clock)
	if err != nil {
		t.Fatalf("OpenMCPTokens: %v", err)
	}
	f.store = &countingStore{MCPTokens: store}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls++
		f.user, _ = auth.UserFromContext(r.Context())
		f.sawAuth = len(r.Header.Values("Authorization")) > 0
		w.WriteHeader(http.StatusNoContent)
	})
	f.handler = RequireBearer(logging.New(f.logs, slog.LevelDebug), f.store, f.provider,
		func(context.Context) string { return "rid-1" }, clock, next)
	return f
}

// storedToken mints a token at run time (D-78) and stores its record for owner.
func (f *fixture) storedToken(t *testing.T, owner string, exp time.Time) (string, persistence.MCPToken) {
	t.Helper()
	token, sum := auth.NewMCPToken()
	rec, err := f.store.CreateMCPToken(context.Background(), persistence.MCPTokenInput{Label: "test", Owner: owner, ExpiresAt: exp, SHA256: sum})
	if err != nil {
		t.Fatalf("CreateMCPToken: %v", err)
	}
	return token, rec
}

// adminTokenStore is a real store on the wall clock holding one admin token, for fixtures that
// only need to get past the bearer.
func adminTokenStore(t *testing.T) (persistence.MCPTokens, string) {
	t.Helper()
	store, err := persistence.OpenMCPTokens(filepath.Join(t.TempDir(), "t.json"), nil)
	if err != nil {
		t.Fatalf("OpenMCPTokens: %v", err)
	}
	token, sum := auth.NewMCPToken()
	if _, err := store.CreateMCPToken(context.Background(), persistence.MCPTokenInput{Label: "test", Owner: "admin",
		ExpiresAt: time.Now().Add(24 * time.Hour), SHA256: sum}); err != nil {
		t.Fatalf("CreateMCPToken: %v", err)
	}
	return store, token
}

// reset clears what one call records, so a fixture can serve a sequence of calls.
func (f *fixture) reset() {
	f.calls, f.user, f.sawAuth, f.provider.lookups, f.store.byHash = 0, auth.User{}, false, nil, 0
	f.logs.Reset()
}

func sessionToken(t *testing.T, username string) string {
	t.Helper()
	s, err := auth.NewSessions(auth.SessionsConfig{SigningKey: []byte(sessionKey), Now: func() time.Time { return t0 }})
	if err != nil {
		t.Fatalf("NewSessions: %v", err)
	}
	token, _, err := s.Issue(auth.User{Username: username})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	return token
}

// serve sends POST /mcp with each authorization value as its own header and an optional
// obs_session cookie (the browser session's name, written out because mcp never imports api).
func (f *fixture) serve(authorization []string, cookie string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{}`))
	for _, v := range authorization {
		req.Header.Add("Authorization", v)
	}
	if cookie != "" {
		req.AddCookie(&http.Cookie{Name: "obs_session", Value: cookie}) //nolint:gosec // G124: a request cookie
	}
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	return rec
}

// refused asserts the uniform 401: the bare challenge, the unauthenticated body, no next, no log,
// and Lookup reached only when lookedUp. It never prints a token.
func (f *fixture) refused(t *testing.T, what string, rec *httptest.ResponseRecorder, lookedUp bool) {
	t.Helper()
	res := rec.Result()
	if res.StatusCode != http.StatusUnauthorized || !slices.Equal(res.Header.Values("WWW-Authenticate"), []string{"Bearer"}) ||
		strings.TrimSpace(rec.Body.String()) != `{"version":1,"error":"unauthenticated"}` ||
		res.Header.Get("Cache-Control") != "no-store" || res.Header.Get("Content-Type") != "application/json" {
		t.Errorf("%s: %d, WWW-Authenticate %q, body %s; want 401, exactly Bearer, unauthenticated, no-store JSON",
			what, res.StatusCode, res.Header.Values("WWW-Authenticate"), rec.Body.String())
	}
	if f.calls != 0 || f.logs.Len() != 0 || (len(f.provider.lookups) > 0) != lookedUp {
		t.Errorf("%s: next ran %d times, %d log bytes, lookups %v; want no next, no log, lookup %v",
			what, f.calls, f.logs.Len(), f.provider.lookups, lookedUp)
	}
}

// RequireBearer accepts only one Bearer MCP token whose stored record is live and whose owner is
// known, never a cookie, and refuses everything else with the uniform 401; a store or Lookup error
// is 500 with one request-id log line (spec L1-M6-B16 AC1, AC3, D5, D16, D17; spec L1-M7-B21 AC1,
// AC5, §6.3).
func TestRequireBearer(t *testing.T) {
	t.Run("stored_token_yields_its_owner", func(t *testing.T) {
		f := newFixture(t)
		cookie, _ := f.storedToken(t, "other", t0.Add(time.Hour)) // a cookie that would authenticate if it were read
		token, _ := f.storedToken(t, "admin", t0.Add(time.Hour))
		rec := f.serve([]string{"Bearer " + token}, cookie)
		if rec.Code != http.StatusNoContent || f.calls != 1 || f.user.Username != "admin" || f.sawAuth ||
			!slices.Equal(f.provider.lookups, []string{"admin"}) {
			t.Errorf("%d, next ran %d times as %q, saw Authorization %v, lookups %v; want 204, once as admin, no header, [admin]",
				rec.Code, f.calls, f.user.Username, f.sawAuth, f.provider.lookups)
		}
	})

	t.Run("cookie_alone", func(t *testing.T) {
		for _, kind := range []string{"session", "mcp"} {
			f := newFixture(t)
			cookie := sessionToken(t, "admin")
			if kind == "mcp" {
				cookie, _ = f.storedToken(t, "admin", t0.Add(time.Hour))
			}
			f.refused(t, "a valid "+kind+" cookie and no header", f.serve(nil, cookie), false)
		}
	})

	t.Run("session_token_refused", func(t *testing.T) {
		f := newFixture(t)
		f.refused(t, "a session token as the bearer", f.serve([]string{"Bearer " + sessionToken(t, "admin")}, ""), false)
		if f.store.byHash != 0 {
			t.Errorf("a session token reached the store %d times, want 0", f.store.byHash)
		}
	})

	t.Run("not_one_bearer_header", func(t *testing.T) {
		f := newFixture(t)
		valid, _ := f.storedToken(t, "admin", t0.Add(time.Hour))
		for _, row := range []struct {
			name   string
			values []string
		}{
			{"basic_scheme", []string{"Basic " + valid}},
			{"bearer_without_a_token", []string{"Bearer   "}},
			{"bearer_no_space", []string{"Bearer"}},
			{"two_values", []string{"Bearer " + valid, "Bearer " + valid}},
		} {
			f.reset()
			f.refused(t, row.name, f.serve(row.values, ""), false)
		}
		f.reset() // the control: the scheme is case-insensitive (RFC 9110 §11.1)
		if rec := f.serve([]string{"bEaReR " + valid}, ""); rec.Code != http.StatusNoContent || f.user.Username != "admin" {
			t.Errorf("lower-case scheme: %d as %q, want 204 as admin", rec.Code, f.user.Username)
		}
	})

	t.Run("unknown_user_and_store_error", func(t *testing.T) {
		f := newFixture(t)
		ghost, _ := f.storedToken(t, "ghost", t0.Add(time.Hour))
		f.refused(t, "an owner the provider does not know", f.serve([]string{"Bearer " + ghost}, ""), true)

		for _, leg := range []struct {
			name     string
			fail     func(*fixture)
			lookedUp bool
		}{
			{"lookup_error", func(f *fixture) {
				f.provider.err = fmt.Errorf("persistence: reading users: %w", errors.New("disk failure"))
			}, true},
			{"store_error", func(f *fixture) {
				f.store.err = fmt.Errorf("persistence: reading tokens: %w", errors.New("disk failure"))
			}, false},
		} {
			f := newFixture(t)
			token, rec := f.storedToken(t, "admin", t0.Add(time.Hour))
			leg.fail(f)
			resp := f.serve([]string{"Bearer " + token}, "")
			res := resp.Result()
			if res.StatusCode != http.StatusInternalServerError || len(res.Header.Values("WWW-Authenticate")) != 0 ||
				strings.TrimSpace(resp.Body.String()) != `{"version":1,"error":"internal_error"}` || f.calls != 0 ||
				(len(f.provider.lookups) > 0) != leg.lookedUp {
				t.Errorf("%s: %d, WWW-Authenticate %q, body %s, next ran %d times, lookups %v; want 500 internal_error, no challenge, no next, lookup %v",
					leg.name, res.StatusCode, res.Header.Values("WWW-Authenticate"), resp.Body.String(), f.calls, f.provider.lookups, leg.lookedUp)
			}
			lines := strings.Split(strings.TrimSpace(f.logs.String()), "\n")
			var record map[string]any
			if len(lines) != 1 || json.Unmarshal([]byte(lines[0]), &record) != nil || record["request_id"] != "rid-1" {
				t.Errorf("%s: %d log lines, request_id %v; want one JSON record with rid-1", leg.name, len(lines), record["request_id"])
			}
			if logged := f.logs.String(); strings.Contains(logged, token) || strings.Contains(logged, hex.EncodeToString(rec.SHA256[:])) ||
				strings.Contains(logged, "admin") {
				t.Errorf("%s: the log line carries the token, its digest or the owner", leg.name)
			}
		}
	})

	// T10 — the store is read on every call: a delete, the expiry instant, a re-date and an earlier
	// re-date take effect on the very next call; a malformed token never reaches the store (spec
	// L1-M7-B21 AC1, AC5; D7, D8).
	t.Run("next_call_after_change", func(t *testing.T) {
		ctx := context.Background()
		f := newFixture(t)
		a, recA := f.storedToken(t, "admin", t0.Add(2*time.Hour))
		b, recB := f.storedToken(t, "admin", t0.Add(time.Hour))
		accepted := func(what, token string) {
			t.Helper()
			f.reset()
			if rec := f.serve([]string{"Bearer " + token}, ""); rec.Code != http.StatusNoContent || f.user.Username != "admin" {
				t.Errorf("%s: %d as %q, want 204 as admin", what, rec.Code, f.user.Username)
			}
		}
		refusedNext := func(what, token string, byHash int) {
			t.Helper()
			f.reset()
			f.refused(t, what, f.serve([]string{"Bearer " + token}, ""), false)
			if f.store.byHash != byHash {
				t.Errorf("%s: %d store lookups, want %d", what, f.store.byHash, byHash)
			}
		}
		accepted("A", a)
		accepted("B", b)
		if err := f.store.DeleteMCPToken(ctx, recA.ID); err != nil {
			t.Fatalf("DeleteMCPToken: %v", err)
		}
		refusedNext("A after its delete", a, 1)
		f.now = t0.Add(time.Hour)
		refusedNext("B at its expiry instant", b, 1)
		if _, err := f.store.SetMCPTokenExpiry(ctx, recB.ID, f.now.Add(2*time.Hour)); err != nil {
			t.Fatalf("SetMCPTokenExpiry: %v", err)
		}
		accepted("B re-dated after its expiry", b)
		if _, err := f.store.SetMCPTokenExpiry(ctx, recB.ID, f.now.Add(time.Hour)); err != nil {
			t.Fatalf("SetMCPTokenExpiry: %v", err)
		}
		f.now = f.now.Add(time.Hour)
		refusedNext("B re-dated earlier, at its new expiry", b, 1)
		unknown, _ := auth.NewMCPToken()
		refusedNext("a well-formed token never stored", unknown, 1)
		refusedNext("a malformed token", "obs_mcp_short", 0)
	})
}
