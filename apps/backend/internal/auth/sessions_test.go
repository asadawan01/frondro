package auth

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"
)

//nolint:gosec // G101: test fixtures, not credentials
const (
	testKey  = "b03-session-signing-key-0123456789abcdef"
	otherKey = "b03-another-signing-key-0123456789abcdef"
)

var t0 = time.Date(2026, 9, 14, 12, 0, 0, 0, time.UTC)

// forge signs arbitrary header and claims JSON with a correct HS256 MAC, computed here rather
// than through jwt.go, so each rejection row fails for its stated reason only.
func forge(key, header, claims string) string {
	enc := base64.RawURLEncoding
	input := enc.EncodeToString([]byte(header)) + "." + enc.EncodeToString([]byte(claims))
	m := hmac.New(sha256.New, []byte(key))
	_, _ = m.Write([]byte(input))
	return input + "." + enc.EncodeToString(m.Sum(nil))
}

// T5 — Issue mints an HS256 token with sub/aud/iat/exp and a 12h TTL; Verify refuses every
// §6.2 failure, including algorithm confusion, a foreign audience, a non-canonical signature and
// the 4096-byte bound; a key under 32 bytes fails construction (spec MVP-M1-B03 AC2, D7, D10, D17).
func TestSessions(t *testing.T) {
	now := t0
	s, err := NewSessions(SessionsConfig{SigningKey: []byte(testKey), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatalf("NewSessions: %v", err)
	}
	token, expiresAt, err := s.Issue(User{Username: "admin"})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	parts := strings.Split(token, ".")
	header, _ := base64.RawURLEncoding.DecodeString(parts[0])
	payload, _ := base64.RawURLEncoding.DecodeString(parts[1])
	var claims map[string]any
	_ = json.Unmarshal(payload, &claims)
	iat := t0.Unix()
	wantClaims := map[string]any{"sub": "admin", "aud": "obs-session", "iat": float64(iat), "exp": float64(iat + 43200)}
	if string(header) != `{"alg":"HS256","typ":"JWT"}` || !maps.Equal(claims, wantClaims) || !expiresAt.Equal(t0.Add(12*time.Hour)) {
		t.Errorf("header %s, claims %v, expiresAt %v; want HS256/JWT, %v and %v", header, claims, expiresAt, wantClaims, t0.Add(12*time.Hour))
	}
	if user, err := s.Verify(token); err != nil || user != "admin" {
		t.Errorf("Verify = %q, %v; want admin", user, err)
	}
	now = t0.Add(DefaultSessionTTL - time.Second)
	if _, err := s.Verify(token); err != nil {
		t.Errorf("Verify one second before exp: %v", err)
	}
	now = t0.Add(DefaultSessionTTL)
	if _, err := s.Verify(token); !errors.Is(err, ErrInvalidSession) {
		t.Errorf("Verify at exp: error %v, want %v", err, ErrInvalidSession)
	}
	now = t0

	hs256 := `{"alg":"HS256","typ":"JWT"}`
	exp := strconv.FormatInt(iat+43200, 10)
	claimsJSON := func(sub, aud string, iat int64, exp string) string {
		return fmt.Sprintf(`{"sub":%q,"aud":%q,"iat":%d,"exp":%s}`, sub, aud, iat, exp)
	}
	if _, err := s.Verify(forge(testKey, hs256, claimsJSON("admin", sessionAudience, iat, exp))); err != nil {
		t.Fatalf("a correctly forged token is refused, so the rows below prove nothing: %v", err)
	}

	other, _ := NewSessions(SessionsConfig{SigningKey: []byte(otherKey), Now: func() time.Time { return now }})
	otherToken, _, _ := other.Issue(User{Username: "admin"})
	flipped := []byte(token)
	flipped[len(parts[0])+5] ^= 0x01
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	sig := parts[2]
	last := strings.IndexByte(alphabet, sig[len(sig)-1])
	swapped := sig[:len(sig)-1] + string(alphabet[last|1])
	a, _ := base64.RawURLEncoding.DecodeString(sig)
	b, errB := base64.RawURLEncoding.DecodeString(swapped)
	if last&3 != 0 || errB != nil || !bytes.Equal(a, b) {
		t.Fatalf("the swapped signature %q does not differ from %q only in its trailing bits", swapped, sig)
	}
	sized := map[int]string{}
	for n := 2800; n < 3200; n++ {
		if tok, _, _ := s.Issue(User{Username: strings.Repeat("a", n)}); len(tok) == maxTokenBytes || len(tok) == maxTokenBytes+1 {
			sized[len(tok)] = tok
		}
	}
	if _, err := s.Verify(sized[maxTokenBytes]); err != nil {
		t.Errorf("a %d-byte token is refused: %v", maxTokenBytes, err)
	}

	for _, r := range []struct{ name, token string }{
		{"another_key", otherToken},
		{"payload_byte_flipped", string(flipped)},
		{"alg_none_empty_signature", base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." + parts[1] + "."},
		{"hs384_header_with_hs256_mac", forge(testKey, `{"alg":"HS384","typ":"JWT"}`, claimsJSON("admin", sessionAudience, iat, exp))},
		{"typ_missing", forge(testKey, `{"alg":"HS256"}`, claimsJSON("admin", sessionAudience, iat, exp))},
		{"audience_centrifugo", forge(testKey, hs256, claimsJSON("admin", "centrifugo", iat, exp))},
		{"audience_obs_mcp", forge(testKey, hs256, claimsJSON("admin", "obs-mcp", iat, exp))},
		{"empty_sub", forge(testKey, hs256, claimsJSON("", sessionAudience, iat, exp))},
		{"iat_120s_ahead", forge(testKey, hs256, claimsJSON("admin", sessionAudience, iat+120, exp))},
		{"exp_not_an_integer", forge(testKey, hs256, claimsJSON("admin", sessionAudience, iat, "1.9e9"))},
		{"signature_trailing_bits", parts[0] + "." + parts[1] + "." + swapped},
		{"4097_bytes", sized[maxTokenBytes+1]},
		{"two_segments", parts[0] + "." + parts[1]},
		{"four_segments", token + "." + parts[2]},
	} {
		_, err := s.Verify(r.token)
		if !errors.Is(err, ErrInvalidSession) || r.token == "" || (err != nil && strings.Contains(err.Error(), r.token)) {
			t.Errorf("%s: error %v, want %v without the token", r.name, err, ErrInvalidSession)
		}
	}

	if _, err := NewSessions(SessionsConfig{SigningKey: bytes.Repeat([]byte("k"), 31)}); !errors.Is(err, ErrWeakSigningKey) {
		t.Errorf("31-byte key: error %v, want %v", err, ErrWeakSigningKey)
	}
	if s.TTL() != DefaultSessionTTL {
		t.Errorf("TTL() = %v with TTL unset, want %v", s.TTL(), DefaultSessionTTL)
	}
}
