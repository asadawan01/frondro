// Package realtime mints the short-lived Centrifugo connection token the browser presents when it
// connects (MVP_SCOPE.md §3.4; ARCHITECTURE.md §15; MVP_DESIGN.md §2 invariant 2, which names this
// package as that invariant's enforcement point). It imports no net/http on purpose: a minter that
// cannot reach a ResponseWriter cannot write the HMAC key into a response (spec MVP-M2-B08 D2).
//
// The token grants no channel authority. Its claims are exactly sub, iat and exp, so every
// subscribe stays a separate server-side decision taken by the Centrifugo subscribe proxy
// (MVP-M3-B10; spec MVP-M2-B08 D1, D9).
package realtime

import (
	"bytes"
	"errors"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
)

// DefaultTokenTTL is the connection token's lifetime (spec MVP-M2-B08 D4). It is a constant rather
// than an env key: it is twelve times Centrifugo's ~25 s post-exp refresh grace, and no operator
// tunes it in the MVP.
const DefaultTokenTTL = 5 * time.Minute

// minSecretBytes mirrors config.MinSigningKeyBytes: an HS256 key is at least the hash output size
// (RFC 7518 §3.2; spec MVP-M2-B08 D6).
const minSecretBytes = 32

// Minter errors.
var (
	ErrWeakTokenSecret = errors.New("realtime: Centrifugo token secret shorter than 32 bytes")
	ErrEmptySubject    = errors.New("realtime: cannot mint a token for an empty subject")
)

// Config configures New.
type Config struct {
	Secret []byte           // ≥ 32 bytes, else ErrWeakTokenSecret
	TTL    time.Duration    // zero → DefaultTokenTTL
	Now    func() time.Time // nil → time.Now (tests inject)
}

// connectionClaims is Centrifugo's connection-token claim set and nothing more. It has no Aud
// field by construction, so this token can never be confused with the session audience, and no
// iss, channels, subs, info or meta: identity and expiry only (spec MVP-M2-B08 D9, MVP-M1-B03 H2).
type connectionClaims struct {
	Sub string `json:"sub"`
	Iat int64  `json:"iat"`
	Exp int64  `json:"exp"`
}

// Minter mints Centrifugo connection tokens. It holds its own copy of the secret and never
// exposes it.
type Minter struct {
	secret []byte
	ttl    time.Duration
	now    func() time.Time
}

// New refuses a secret shorter than 32 bytes with ErrWeakTokenSecret.
func New(cfg Config) (*Minter, error) {
	if len(cfg.Secret) < minSecretBytes {
		return nil, ErrWeakTokenSecret
	}
	m := &Minter{secret: bytes.Clone(cfg.Secret), ttl: cfg.TTL, now: cfg.Now}
	if m.ttl <= 0 {
		m.ttl = DefaultTokenTTL
	}
	if m.now == nil {
		m.now = time.Now
	}
	return m, nil
}

// Mint signs a token for subject with iat = now and exp = now + TTL, in whole seconds. expiresAt is
// exp as a UTC instant, so the body's RFC 3339 rendering and the claim name the same second.
func (m *Minter) Mint(subject string) (token string, expiresAt time.Time, err error) {
	if subject == "" {
		return "", time.Time{}, ErrEmptySubject
	}
	iat := m.now().Unix()
	exp := iat + int64(m.ttl/time.Second)
	token, err = auth.SignHS256(m.secret, connectionClaims{Sub: subject, Iat: iat, Exp: exp})
	if err != nil {
		return "", time.Time{}, err
	}
	return token, time.Unix(exp, 0).UTC(), nil
}
