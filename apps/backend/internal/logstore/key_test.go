package logstore

import (
	"encoding/base64"
	"errors"
	"math"
	"strings"
	"testing"
)

// U2 (AC5) — the cursor codec round-trips the edge keys, and every malformed or non-canonical
// cursor is ErrInvalidCursor (B26 maps it to 400 invalid_cursor, D5).
func TestCursorCodec(t *testing.T) {
	full := strings.Repeat("0123456789abcdef", 4)
	for _, c := range []struct {
		Cursor
		ordinal uint32
		sub     uint16
	}{
		{Cursor{Key{0, streamStderr, 0}, ""}, 0, 0},
		{Cursor{Key{math.MaxInt64, streamStdout, OrdMax}, full}, math.MaxUint32, 999},
		{Cursor{Key{1_763_000_000_123_456_789, streamStdout, OrdOf(7, 3)}, full}, 7, 3},
	} {
		s := c.Encode()
		got, err := DecodeCursor(s)
		if err != nil || got != c.Cursor || len(s) > maxCursorLen {
			t.Errorf("%+v: Encode %q (%d chars) decodes to %+v, %v", c.Cursor, s, len(s), got, err)
		}
		if got.Ordinal() != c.ordinal || got.Sub() != c.sub {
			t.Errorf("%+v: Ordinal %d, Sub %d; want %d, %d", got.Key, got.Ordinal(), got.Sub(), c.ordinal, c.sub)
		}
	}
	enc := func(js string) string { return base64.RawURLEncoding.EncodeToString([]byte(js)) }
	good := `{"t":5,"s":"stdout","o":70,"c":""}`
	if _, err := DecodeCursor(enc(good)); err != nil {
		t.Fatalf("the canonical form is refused: %v", err)
	}
	canon := enc(good)
	for name, s := range map[string]string{
		"empty":            "",
		"padding":          base64.URLEncoding.EncodeToString([]byte(good)),
		"non-base64url":    canon[:8] + "+" + canon[9:],
		"embedded newline": canon[:8] + "\n" + canon[8:],
		"too long":         strings.Repeat("A", maxCursorLen+1),
		"not JSON":         enc(`t=5`),
		"unknown field":    enc(`{"t":5,"s":"stdout","o":70,"c":"","x":1}`),
		"missing field":    enc(`{"t":5,"s":"stdout","o":70}`),
		"t < 0":            enc(`{"t":-1,"s":"stdout","o":70,"c":""}`),
		"t not integer":    enc(`{"t":5.5,"s":"stdout","o":70,"c":""}`),
		"bad s":            enc(`{"t":5,"s":"stdin","o":70,"c":""}`),
		"o > OrdMax":       enc(`{"t":5,"s":"stdout","o":4294967296000,"c":""}`),
		"short c":          enc(`{"t":5,"s":"stdout","o":70,"c":"abc"}`),
		"upper-case c":     enc(`{"t":5,"s":"stdout","o":70,"c":"` + strings.ToUpper(full) + `"}`),
		"reordered keys":   enc(`{"s":"stdout","t":5,"o":70,"c":""}`),
		"whitespace":       enc(`{"t":5, "s":"stdout","o":70,"c":""}`),
		"duplicate key":    enc(`{"t":5,"s":"stdout","o":70,"c":"","t":5}`),
		"two documents":    enc(good + good),
	} {
		if got, err := DecodeCursor(s); !errors.Is(err, ErrInvalidCursor) {
			t.Errorf("%s: %q decodes to %+v, %v; want ErrInvalidCursor", name, s, got, err)
		}
	}
}
