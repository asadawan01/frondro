package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
)

const fixtureKey = "b03-api-session-signing-key-0123456789abcdef" //nolint:gosec // G101: fixture

// fixturePassword is 72 bytes, so appending a byte still matches in bcrypt and only the length
// cap can refuse it (spec F2).
var fixturePassword = "b03-api-password-" + strings.Repeat("p", 55)

var fixtureNow = time.Date(2026, 9, 14, 12, 0, 0, 0, time.UTC)

// fixtureHash is generated once per package: a cost-10 bcrypt costs tens of ms (spec G1).
var fixtureHash = sync.OnceValue(func() string {
	h, err := bcrypt.GenerateFromPassword([]byte(fixturePassword), persistence.MinBcryptCost)
	if err != nil {
		panic(err)
	}
	return string(h)
})

type authFixture struct {
	deps     Deps
	sessions *auth.Sessions
	logs     *bytes.Buffer
}

// newAuthFixture wires a real file store holding admin (role admin) and viewer (no role), the
// static provider and Sessions frozen at fixtureNow.
func newAuthFixture(t *testing.T, authorizer authz.Authorizer) *authFixture {
	t.Helper()
	path := filepath.Join(t.TempDir(), "persistence.json")
	doc := fmt.Sprintf(`{"users":[{"username":"admin","password_hash":%q,"role":"admin"},{"username":"viewer","password_hash":%[1]q}],`+
		`"hosts":[{"host_id":"host_01","name":"One","description":""}]}`, fixtureHash())
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatalf("writing the persistence fixture: %v", err)
	}
	store, err := persistence.LoadFile(path)
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	provider, err := auth.NewStaticProvider(store, auth.StaticConfig{})
	if err != nil {
		t.Fatalf("NewStaticProvider: %v", err)
	}
	sessions := newSessions(t, fixtureKey, fixtureNow)
	logs := &bytes.Buffer{}
	return &authFixture{sessions: sessions, logs: logs, deps: Deps{
		Logger: logging.New(logs, slog.LevelDebug), Metrics: metrics.NewBackend().Registry.Handler(),
		Auth: provider, Sessions: sessions, Authorizer: authorizer,
	}}
}

func newSessions(t *testing.T, key string, now time.Time) *auth.Sessions {
	t.Helper()
	s, err := auth.NewSessions(auth.SessionsConfig{SigningKey: []byte(key), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewSessions: %v", err)
	}
	return s
}

func sessionFor(t *testing.T, s *auth.Sessions, username string) *http.Cookie {
	t.Helper()
	token, _, err := s.Issue(auth.User{Username: username})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	return &http.Cookie{Name: SessionCookieName, Value: token} //nolint:gosec // G124: a request cookie; attributes are not sent
}

// serve runs one request through h, with an optional content type, body and cookie.
func serve(h http.Handler, method, target, contentType, body string, cookie *http.Cookie) (*http.Response, string) {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	res := rec.Result()
	b, _ := io.ReadAll(res.Body)
	return res, string(b)
}

type busyProvider struct{}

func (busyProvider) Authenticate(context.Context, string, string) (auth.User, error) {
	return auth.User{}, auth.ErrBusy
}

func (busyProvider) Lookup(context.Context, string) (auth.User, error) {
	return auth.User{}, auth.ErrUnknownUser
}

// T1 — login sets the session only as an HttpOnly, SameSite=Lax, 12h cookie; a wrong password
// and an unknown user get byte-identical 401s; the 415/400/72-byte bounds and 503 busy hold;
// logout clears the cookie; no body or log carries the password, hash, token or key (spec
// MVP-M1-B03 AC1–AC3, D3, D7, D8, D14, D15).
func TestLogin(t *testing.T) {
	if len(fixturePassword) != auth.MaxPasswordBytes {
		t.Fatalf("fixture password is %d bytes, want %d", len(fixturePassword), auth.MaxPasswordBytes)
	}
	f := newAuthFixture(t, nil)
	h := newHandler(f.deps, nil)
	const login, jsonType = "/api/v1/auth/login", "application/json"
	creds := func(username, password string) string {
		b, _ := json.Marshal(map[string]string{"username": username, "password": password})
		return string(b)
	}

	res, body := serve(h, http.MethodPost, login, "application/json; charset=utf-8", creds("admin", fixturePassword), nil)
	bodies := []string{body}
	if want := `{"version":1,"user":{"username":"admin"},"expiresAt":"2026-09-15T00:00:00Z"}`; res.StatusCode != http.StatusOK || strings.TrimSpace(body) != want {
		t.Fatalf("valid login: %d %s, want 200 %s", res.StatusCode, body, want)
	}
	var session *http.Cookie
	for _, c := range res.Cookies() {
		if c.Name == SessionCookieName {
			if session != nil {
				t.Errorf("more than one %s cookie", SessionCookieName)
			}
			session = c
		}
	}
	if session == nil || !session.HttpOnly || session.SameSite != http.SameSiteLaxMode || session.Path != "/" ||
		session.MaxAge != 43200 || session.Secure {
		t.Fatalf("session cookie %+v, want HttpOnly, SameSite=Lax, Path=/, Max-Age=43200, not Secure", session)
	}
	if user, err := f.sessions.Verify(session.Value); err != nil || user != "admin" {
		t.Errorf("the cookie verifies as %q, %v; want admin", user, err)
	}

	const invalid, badRequest = `{"version":1,"error":"invalid_credentials"}`, `{"version":1,"error":"bad_request"}`
	rows := []struct {
		name, contentType, body string
		status                  int
		want                    string
	}{
		{"wrong_password", jsonType, creds("admin", "wrong-password"), http.StatusUnauthorized, invalid},
		{"unknown_user", jsonType, creds("ghost", fixturePassword), http.StatusUnauthorized, invalid},
		{"text_plain", "text/plain", creds("admin", fixturePassword), http.StatusUnsupportedMediaType, `{"version":1,"error":"unsupported_media_type"}`},
		{"malformed_json", jsonType, `{"username":`, http.StatusBadRequest, badRequest},
		{"unknown_field", jsonType, `{"username":"admin","password":"x","remember":true}`, http.StatusBadRequest, badRequest},
		{"trailing_object", jsonType, creds("admin", fixturePassword) + `{}`, http.StatusBadRequest, badRequest},
		{"body_over_4KiB", jsonType, creds("admin", strings.Repeat("p", 5<<10)), http.StatusBadRequest, badRequest},
		{"password_73_bytes", jsonType, creds("admin", fixturePassword+"x"), http.StatusUnauthorized, invalid},
	}
	raw := map[string]string{}
	for _, r := range rows {
		res, body := serve(h, http.MethodPost, login, r.contentType, r.body, nil)
		raw[r.name] = body
		bodies = append(bodies, body)
		if res.StatusCode != r.status || strings.TrimSpace(body) != r.want || len(res.Cookies()) != 0 {
			t.Errorf("%s: %d %s with %d cookies, want %d %s and none", r.name, res.StatusCode, body, len(res.Cookies()), r.status, r.want)
		}
	}
	if raw["wrong_password"] != raw["unknown_user"] {
		t.Errorf("wrong password %q and unknown user %q differ", raw["wrong_password"], raw["unknown_user"])
	}

	busy := newHandler(Deps{Metrics: f.deps.Metrics, Auth: busyProvider{}, Sessions: f.sessions}, nil)
	if res, body := serve(busy, http.MethodPost, login, jsonType, creds("admin", fixturePassword), nil); res.StatusCode != http.StatusServiceUnavailable ||
		strings.TrimSpace(body) != `{"version":1,"error":"busy"}` {
		t.Errorf("saturated provider: %d %s, want 503 busy", res.StatusCode, body)
	}
	if res, body := serve(h, http.MethodGet, login, "", "", nil); res.StatusCode != http.StatusUnauthorized ||
		strings.TrimSpace(body) != `{"version":1,"error":"unauthenticated"}` {
		t.Errorf("GET login: %d %s, want 401 unauthenticated", res.StatusCode, body)
	}

	res, body = serve(h, http.MethodPost, "/api/v1/auth/logout", "", "", session)
	bodies = append(bodies, body)
	cleared := res.Cookies()
	if res.StatusCode != http.StatusNoContent || len(cleared) != 1 || cleared[0].Name != SessionCookieName ||
		cleared[0].MaxAge >= 0 || cleared[0].Value != "" || !cleared[0].HttpOnly || cleared[0].Path != "/" {
		t.Errorf("logout: %d with cookies %+v, want 204 clearing %s", res.StatusCode, cleared, SessionCookieName)
	}

	seen := strings.Join(bodies, "\n") + f.logs.String()
	for _, secret := range []string{fixturePassword, fixtureHash(), fixtureKey, session.Value} {
		if strings.Contains(seen, secret) {
			t.Errorf("a response body or log line carries %.12q…", secret)
		}
	}
}
