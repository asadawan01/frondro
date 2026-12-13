package auth

import (
	"crypto/sha256"
	"regexp"
	"strings"
	"testing"
	"time"
)

// T8 — a new token is obs_mcp_ + 43 base64url characters, its digest is the SHA-256 of the whole
// string, HashMCPToken accepts it with that digest, and tokens do not repeat (spec L1-M7-B21 AC2,
// D8).
func TestNewMCPToken(t *testing.T) {
	shape := regexp.MustCompile(`^obs_mcp_[A-Za-z0-9_-]{43}$`)
	seen := map[string]bool{}
	for range 100 {
		token, sum := NewMCPToken()
		if !shape.MatchString(token) || sum != sha256.Sum256([]byte(token)) {
			t.Fatalf("NewMCPToken gave a token of %d bytes or a digest not of the whole string", len(token))
		}
		if got, ok := HashMCPToken(token); !ok || got != sum {
			t.Fatalf("HashMCPToken refused or re-hashed a fresh token: ok %v", ok)
		}
		if seen[token] {
			t.Fatalf("NewMCPToken repeated a token")
		}
		seen[token] = true
	}
}

// T9 — HashMCPToken accepts exactly the well-formed tokens: wrong prefix, length, alphabet,
// padding, non-canonical trailing bits and a session JWT are all refused (spec L1-M7-B21 AC2, D8).
func TestHashMCPToken(t *testing.T) {
	token, sum := NewMCPToken()
	body := strings.TrimPrefix(token, MCPTokenPrefix)
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	// The last of 43 characters carries 2 unused bits; a canonical encoding leaves them zero.
	last := strings.IndexByte(alphabet, body[42])
	nonCanonical := body[:42] + string(alphabet[last|1])
	sessions, err := NewSessions(SessionsConfig{SigningKey: []byte(testKey), Now: func() time.Time { return t0 }})
	if err != nil {
		t.Fatalf("NewSessions: %v", err)
	}
	session, _, _ := sessions.Issue(User{Username: "admin"})
	for name, s := range map[string]string{
		"empty":             "",
		"prefix_only":       MCPTokenPrefix,
		"upper_prefix":      "OBS_MCP_" + body,
		"other_prefix":      "obs_mcq_" + body,
		"short_body":        MCPTokenPrefix + body[:42],
		"long_body":         MCPTokenPrefix + body + "A",
		"padded":            MCPTokenPrefix + body + "=",
		"std_alphabet":      MCPTokenPrefix + "+" + body[1:42] + "/",
		"non_zero_trailing": MCPTokenPrefix + nonCanonical,
		"space_in_body":     MCPTokenPrefix + body[:10] + " " + body[11:],
		"newline_in_body":   MCPTokenPrefix + body[:10] + "\n" + body[11:],
		"session_jwt":       session,
	} {
		if _, ok := HashMCPToken(s); ok {
			t.Errorf("%s: HashMCPToken accepted a malformed token", name)
		}
	}
	if got, ok := HashMCPToken(token); !ok || got != sum {
		t.Errorf("HashMCPToken(valid) ok %v, digest match %v; want true and the digest", ok, got == sum)
	}
}
