package auth

import (
	"bytes"
	"errors"
	"time"
)

// DefaultSessionTTL is the session lifetime (spec MVP-M1-B03 D7, D9).
const DefaultSessionTTL = 12 * time.Hour

// minSigningKeyBytes mirrors config.MinSigningKeyBytes: an HS256 key is at least the hash
// output size (RFC 7518 §3.2; spec D17).
const minSigningKeyBytes = 32

// Session errors.
var (
	ErrInvalidSession = errors.New("auth: invalid session")
	ErrWeakSigningKey = errors.New("auth: session signing key shorter than 32 bytes")
)

var errEmptyUsername = errors.New("auth: cannot issue a session for an empty username")

// SessionsConfig configures NewSessions.
type SessionsConfig struct {
	SigningKey []byte
	TTL        time.Duration    // zero → DefaultSessionTTL
	Now        func() time.Time // nil → time.Now (tests inject)
}

// Sessions issues and verifies session tokens.
type Sessions struct {
	key []byte
	ttl time.Duration
	now func() time.Time
}

// NewSessions refuses a key shorter than 32 bytes with ErrWeakSigningKey.
func NewSessions(cfg SessionsConfig) (*Sessions, error) {
	if len(cfg.SigningKey) < minSigningKeyBytes {
		return nil, ErrWeakSigningKey
	}
	s := &Sessions{key: bytes.Clone(cfg.SigningKey), ttl: cfg.TTL, now: cfg.Now}
	if s.ttl <= 0 {
		s.ttl = DefaultSessionTTL
	}
	if s.now == nil {
		s.now = time.Now
	}
	return s, nil
}

// Issue signs a token for u with iat = now and exp = now + TTL, in whole seconds.
func (s *Sessions) Issue(u User) (token string, expiresAt time.Time, err error) {
	if u.Username == "" {
		return "", time.Time{}, errEmptyUsername
	}
	iat := s.now().Unix()
	exp := iat + int64(s.ttl/time.Second)
	token, err = SignHS256(s.key, jwtClaims{Sub: u.Username, Aud: sessionAudience, Iat: iat, Exp: exp})
	if err != nil {
		return "", time.Time{}, err
	}
	return token, time.Unix(exp, 0).UTC(), nil
}

// Verify returns the token's username, or an error wrapping ErrInvalidSession.
func (s *Sessions) Verify(token string) (username string, err error) {
	c, err := verifyHS256(s.key, token, s.now(), sessionPolicy)
	if err != nil {
		return "", err
	}
	return c.Sub, nil
}

// TTL is the session lifetime, which is also the cookie Max-Age.
func (s *Sessions) TTL() time.Duration { return s.ttl }
