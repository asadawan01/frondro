package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// The session token is a hand-rolled HS256 JWT: one algorithm, one issuer and verifier, one
// audience, so there is no algorithm negotiation to get wrong (spec MVP-M1-B03 D7, D10; RFC 8725).
// MCP tokens are opaque since L1 🔶21 and never pass through here (spec L1-M7-B21 D21).
const (
	sessionAudience = "obs-session"
	maxTokenBytes   = 4096
	iatFutureSkew   = time.Minute
)

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

// jwtClaims is the one claims shape the session audience carries; the field order is fixed.
type jwtClaims struct {
	Sub string `json:"sub"`
	Aud string `json:"aud"`
	Iat int64  `json:"iat"`
	Exp int64  `json:"exp"`
}

// verifyPolicy is the aud a token must carry and the sentinel every failure wraps (spec
// L1-M6-B16 D10); the session audience is its one policy since L1 🔶21.
type verifyPolicy struct {
	audience string
	invalid  error
}

var sessionPolicy = verifyPolicy{audience: sessionAudience, invalid: ErrInvalidSession}

var b64 = base64.RawURLEncoding

// SignHS256 encodes claims as the payload of a compact HS256 JWT signed with key. It is exported
// so MVP-M2-B08's Centrifugo minter reuses this one MAC implementation instead of adding a JWT
// module (spec MVP-M2-B08 D3); claims is any JSON-encodable value, and a caller outside this
// package never passes jwtClaims, so the "obs-session" audience stays this package's alone
// (MVP-M1-B03 H2); verifyHS256 stays the only MAC check.
func SignHS256(key []byte, claims any) (string, error) {
	header, err := json.Marshal(jwtHeader{Alg: "HS256", Typ: "JWT"})
	if err != nil {
		return "", fmt.Errorf("auth: encoding the token header: %w", err)
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("auth: encoding the token claims: %w", err)
	}
	signingInput := b64.EncodeToString(header) + "." + b64.EncodeToString(payload)
	return signingInput + "." + encodedMAC(key, signingInput), nil
}

func encodedMAC(key []byte, signingInput string) string {
	m := hmac.New(sha256.New, key)
	_, _ = m.Write([]byte(signingInput)) // hash.Hash.Write never returns an error
	return b64.EncodeToString(m.Sum(nil))
}

// verifyHS256 checks, in order: the size and shape, the MAC, the header, then the claims against
// p's audience. Every failure wraps p.invalid; no reason quotes token bytes.
func verifyHS256(key []byte, token string, now time.Time, p verifyPolicy) (jwtClaims, error) {
	if len(token) == 0 || len(token) > maxTokenBytes {
		return jwtClaims{}, invalidToken(p.invalid, "token length out of bounds")
	}
	if strings.Count(token, ".") != 2 {
		return jwtClaims{}, invalidToken(p.invalid, "want three dot-separated segments")
	}
	parts := strings.Split(token, ".")
	// Comparing the re-encoded MAC string is constant-time and refuses a non-canonical encoding
	// whose trailing bits differ (spec F9).
	if !hmac.Equal([]byte(encodedMAC(key, parts[0]+"."+parts[1])), []byte(parts[2])) {
		return jwtClaims{}, invalidToken(p.invalid, "signature mismatch")
	}
	var h jwtHeader
	if decodeSegment(parts[0], &h) != nil {
		return jwtClaims{}, invalidToken(p.invalid, "malformed header")
	}
	if h.Alg != "HS256" || h.Typ != "JWT" {
		return jwtClaims{}, invalidToken(p.invalid, "unexpected alg or typ")
	}
	var c jwtClaims
	if decodeSegment(parts[1], &c) != nil {
		return jwtClaims{}, invalidToken(p.invalid, "malformed claims")
	}
	switch unix := now.Unix(); {
	case c.Aud != p.audience:
		return jwtClaims{}, invalidToken(p.invalid, "wrong audience")
	case c.Sub == "":
		return jwtClaims{}, invalidToken(p.invalid, "empty subject")
	case c.Exp <= 0:
		return jwtClaims{}, invalidToken(p.invalid, "missing exp")
	case unix >= c.Exp:
		return jwtClaims{}, invalidToken(p.invalid, "expired")
	case c.Iat > unix+int64(iatFutureSkew/time.Second):
		return jwtClaims{}, invalidToken(p.invalid, "issued in the future")
	}
	return c, nil
}

func decodeSegment(segment string, v any) error {
	raw, err := b64.Strict().DecodeString(segment)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, v)
}

func invalidToken(sentinel error, reason string) error {
	return fmt.Errorf("%w: %s", sentinel, reason)
}
