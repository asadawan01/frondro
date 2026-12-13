package realtime

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

//nolint:gosec // G101: test fixtures, not credentials
const (
	testSecret = "b08-centrifugo-token-secret-0123456789abcdef"
	weakSecret = "b08-centrifugo-token-secret-31b" // 31 bytes: the .env.example placeholder's old length
)

var testNow = time.Date(2026, 9, 17, 12, 0, 0, 0, time.UTC)

// T3 — the minter refuses a secret below the HS256 floor and an empty subject, and the injected
// clock alone decides iat and exp, so the TTL is a measured property and not a wall-clock race
// (spec MVP-M2-B08 AC2, D4, D6).
func TestMinter(t *testing.T) {
	for _, row := range []struct {
		name    string
		secret  string
		subject string
		want    error
	}{
		{"secret_one_byte_short", weakSecret, "admin", ErrWeakTokenSecret},
		{"secret_empty", "", "admin", ErrWeakTokenSecret},
		{"subject_empty", testSecret, "", ErrEmptySubject},
	} {
		m, err := New(Config{Secret: []byte(row.secret), Now: func() time.Time { return testNow }})
		if err == nil {
			_, _, err = m.Mint(row.subject)
		}
		if !errors.Is(err, row.want) {
			t.Errorf("%s: error %v, want %v", row.name, err, row.want)
		}
	}

	m, err := New(Config{Secret: []byte(testSecret), Now: func() time.Time { return testNow }})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	token, expiresAt, err := m.Mint("admin")
	if err != nil {
		t.Fatalf("Mint: %v", err)
	}
	var c struct {
		Sub string `json:"sub"`
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[1])
	if err != nil || json.Unmarshal(payload, &c) != nil {
		t.Fatalf("decoding the claims of %d segments: %v", strings.Count(token, ".")+1, err)
	}
	wantExp := testNow.Add(DefaultTokenTTL).Unix()
	if c.Sub != "admin" || c.Iat != testNow.Unix() || c.Exp != wantExp || !expiresAt.Equal(time.Unix(wantExp, 0).UTC()) {
		t.Errorf("claims %+v, expiresAt %v; want sub admin, iat %d, exp %d", c, expiresAt, testNow.Unix(), wantExp)
	}

	// An explicit TTL overrides the default, and the returned instant still equals exp.
	short, err := New(Config{Secret: []byte(testSecret), TTL: 90 * time.Second, Now: func() time.Time { return testNow }})
	if err != nil {
		t.Fatalf("New (explicit TTL): %v", err)
	}
	if _, expiresAt, err = short.Mint("admin"); err != nil || !expiresAt.Equal(testNow.Add(90*time.Second)) {
		t.Errorf("90s TTL: expiresAt %v, error %v; want %v", expiresAt, err, testNow.Add(90*time.Second))
	}
}
