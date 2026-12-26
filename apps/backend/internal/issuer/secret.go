package issuer

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"
)

const redacted = "[redacted]"

// hidden is a text that no format verb, log line or JSON encoder prints. Only Reveal returns it.
type hidden struct{ text string }

func (hidden) String() string               { return redacted }
func (hidden) GoString() string             { return redacted }
func (hidden) Format(f fmt.State, _ rune)   { _, _ = io.WriteString(f, redacted) }
func (hidden) LogValue() slog.Value         { return slog.StringValue(redacted) }
func (hidden) MarshalJSON() ([]byte, error) { return json.Marshal(redacted) }

// Reveal returns the text itself.
func (h hidden) Reveal() string { return h.text }

// Token is an enrollment token. It prints as [redacted] everywhere; Reveal is for the one response that
// shows it.
type Token struct{ hidden }

// NewToken makes a fresh token: the prefix and 32 random bytes in base64url.
func NewToken() Token {
	b := make([]byte, SecretBytes)
	_, _ = rand.Read(b) // never fails: it stops the process instead
	return Token{hidden{TokenPrefix + base64.RawURLEncoding.EncodeToString(b)}}
}

// ParseToken accepts only the exact form NewToken makes. Its error never quotes the text.
func ParseToken(text string) (Token, error) {
	rest, ok := strings.CutPrefix(text, TokenPrefix)
	b, err := base64.RawURLEncoding.Strict().DecodeString(rest)
	if !ok || err != nil || len(b) != SecretBytes || strings.ContainsAny(rest, "\r\n") {
		return Token{}, errors.New("not an enrollment token")
	}
	return Token{hidden{text}}, nil
}

// UnmarshalJSON reads the token of an Issued.
func (t *Token) UnmarshalJSON(data []byte) error {
	var text string
	if json.Unmarshal(data, &text) != nil {
		return errors.New("not an enrollment token")
	}
	parsed, err := ParseToken(text)
	if err == nil {
		*t = parsed
	}
	return err
}

// Secret is the secret that the backend and the issuer share. It prints as [redacted] everywhere.
type Secret struct{ hidden }

var secretForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

// NewSecret accepts exactly 64 lower-case hex characters. Its error never quotes the text.
func NewSecret(text string) (Secret, error) {
	if !secretForm.MatchString(text) {
		return Secret{}, fmt.Errorf("want exactly %d lower-case hex characters", hex.EncodedLen(SecretBytes))
	}
	return Secret{hidden{text}}, nil
}

// ReadSecret reads the shared secret from a regular file, space at its end ignored. Its error says what is
// wrong and never what the file holds.
func ReadSecret(path string) (Secret, error) {
	info, err := os.Stat(path)
	switch {
	case err != nil:
		return Secret{}, errors.New("the file is missing or cannot be read")
	case !info.Mode().IsRegular():
		return Secret{}, errors.New("not a regular file")
	case info.Size() > 1<<10:
		return Secret{}, errors.New("the file is too large")
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: the operator names the secret file
	if err != nil {
		return Secret{}, errors.New("the file is missing or cannot be read")
	}
	return NewSecret(strings.TrimRight(string(data), " \t\r\n"))
}
