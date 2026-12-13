package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/api/realtime"
)

const realtimeSecret = "b08-api-centrifugo-token-secret-0123456789" //nolint:gosec // G101: a fixture

// newRealtimeFixture is newAuthFixture plus a minter frozen at fixtureNow and an admin session, so
// every claim and the rendered expiresAt are exact rather than clock-dependent.
func newRealtimeFixture(t *testing.T) (*authFixture, http.Handler, *http.Cookie) {
	t.Helper()
	f := newAuthFixture(t, &fakeAuthorizer{allow: true})
	m, err := realtime.New(realtime.Config{
		Secret: []byte(realtimeSecret), Now: func() time.Time { return fixtureNow },
	})
	if err != nil {
		t.Fatalf("realtime.New: %v", err)
	}
	f.deps.RealtimeTokens = m
	return f, newHandler(f.deps, protectedRoutes(f.deps)), sessionFor(t, f.sessions, "admin")
}

// T1 — an authenticated POST returns exactly {version, token, expiresAt} as an uncacheable JSON
// body, and neither the body, the response headers nor anything the endpoint logged carries the
// HMAC secret, the session signing key, the session cookie or the username. A nil minter is a
// wiring fault answered at request time, never a panic in protectedRoutes (spec MVP-M2-B08 AC1,
// AC3, D5, D10; MVP_DESIGN.md §2 invariant 2).
func TestRealtimeToken(t *testing.T) {
	f, h, cookie := newRealtimeFixture(t)

	res, body := serve(h, http.MethodPost, "/api/v1/realtime/token", "", "", cookie)
	if res.StatusCode != http.StatusOK || res.Header.Get("Cache-Control") != "no-store" ||
		res.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("POST: %d, Cache-Control %q, Content-Type %q, body %s", res.StatusCode,
			res.Header.Get("Cache-Control"), res.Header.Get("Content-Type"), body)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(body), &decoded); err != nil {
		t.Fatalf("decoding %q: %v", body, err)
	}
	if keys := slices.Sorted(maps.Keys(decoded)); !slices.Equal(keys, []string{"expiresAt", "token", "version"}) {
		t.Errorf("body keys %v, want exactly [expiresAt token version]", keys)
	}

	// The response struct is closed, so no NATS URL, user or password and no CENTRIFUGO_API_KEY
	// can reach the browser by construction; what a leak could still carry is checked here.
	var headers strings.Builder
	if err := res.Header.Write(&headers); err != nil {
		t.Fatalf("rendering the headers: %v", err)
	}
	for _, leak := range []string{realtimeSecret, fixtureKey, cookie.Value, "admin"} {
		for _, where := range []struct{ name, text string }{
			{"body", body}, {"headers", headers.String()}, {"logs", f.logs.String()},
		} {
			if strings.Contains(where.text, leak) {
				t.Errorf("the %s contain %q", where.name, leak)
			}
		}
	}

	nilMinter := f.deps
	nilMinter.RealtimeTokens = nil
	res, body = serve(newHandler(nilMinter, protectedRoutes(nilMinter)), http.MethodPost,
		"/api/v1/realtime/token", "", "", cookie)
	if res.StatusCode != http.StatusInternalServerError || strings.TrimSpace(body) != internalJSON {
		t.Errorf("nil minter: %d %s, want 500 %s", res.StatusCode, body, internalJSON)
	}
}

// T2 — the token is an HS256 JWT that verifies under the configured secret and under no other,
// whose claims are exactly sub, iat and exp: no aud (so it can never be replayed as a session),
// no channels, subs, info or meta, so it grants no channel authority. exp − iat is the configured
// TTL and the body's expiresAt names the same second (spec MVP-M2-B08 AC1, AC2, D1, D9).
func TestRealtimeTokenClaims(t *testing.T) {
	_, h, cookie := newRealtimeFixture(t)
	res, body := serve(h, http.MethodPost, "/api/v1/realtime/token", "", "", cookie)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("POST: %d %s", res.StatusCode, body)
	}
	var decoded struct {
		Token     string `json:"token"`
		ExpiresAt string `json:"expiresAt"`
	}
	if err := json.Unmarshal([]byte(body), &decoded); err != nil {
		t.Fatalf("decoding %q: %v", body, err)
	}
	parts := strings.Split(decoded.Token, ".")
	if len(parts) != 3 {
		t.Fatalf("token has %d segments, want 3", len(parts))
	}

	for _, row := range []struct {
		name, key string
		want      bool
	}{
		{"configured_secret", realtimeSecret, true},
		{"session_signing_key", fixtureKey, false},
		{"secret_with_one_byte_changed", "c" + realtimeSecret[1:], false},
	} {
		if got := hmacSegment(row.key, parts[0]+"."+parts[1]) == parts[2]; got != row.want {
			t.Errorf("%s: verifies = %v, want %v", row.name, got, row.want)
		}
	}

	var header map[string]any
	var claims map[string]any
	decodeJWTSegment(t, parts[0], &header)
	decodeJWTSegment(t, parts[1], &claims)
	if header["alg"] != "HS256" || header["typ"] != "JWT" {
		t.Errorf("header %v, want alg HS256 and typ JWT", header)
	}
	if keys := slices.Sorted(maps.Keys(claims)); !slices.Equal(keys, []string{"exp", "iat", "sub"}) {
		t.Errorf("claims %v, want exactly [exp iat sub]", keys)
	}
	iat, exp := int64(claims["iat"].(float64)), int64(claims["exp"].(float64))
	wantExp := fixtureNow.Add(realtime.DefaultTokenTTL).Unix()
	if claims["sub"] != "admin" || iat != fixtureNow.Unix() || exp != wantExp {
		t.Errorf("sub %v, iat %d, exp %d; want admin, %d, %d", claims["sub"], iat, exp, fixtureNow.Unix(), wantExp)
	}
	if want := time.Unix(exp, 0).UTC().Format(time.RFC3339); decoded.ExpiresAt != want {
		t.Errorf("expiresAt %q, want %q (exp)", decoded.ExpiresAt, want)
	}
}

func hmacSegment(key, signingInput string) string {
	m := hmac.New(sha256.New, []byte(key))
	_, _ = m.Write([]byte(signingInput))
	return base64.RawURLEncoding.EncodeToString(m.Sum(nil))
}

func decodeJWTSegment(t *testing.T, segment string, v any) {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(segment)
	if err != nil {
		t.Fatalf("decoding the segment: %v", err)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatalf("unmarshalling the segment: %v", err)
	}
}
