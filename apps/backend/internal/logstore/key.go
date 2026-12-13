package logstore

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math"
	"strings"
)

// The row key is (_time, log_stream, ord), with ord = ordinal × 1000 + sub as 13 zero-padded
// digits, so string, natural and numeric order agree (D4). sub is the Writer's re-split index.
const OrdMax uint64 = 4_294_967_295_999 // MaxUint32 × 1000 + 999

const (
	ordDigits    = 13
	maxCursorLen = 256

	streamStdout = "stdout"
	streamStderr = "stderr"
)

// Key orders rows by time, then "stderr" before "stdout", then Ord.
type Key struct {
	TimeUnixNano int64
	Stream       string
	Ord          uint64
}

// OrdOf is the key's ord for a wire ordinal and a re-split index sub < 1000.
func OrdOf(ordinal uint32, sub uint16) uint64 { return uint64(ordinal)*1000 + uint64(sub) }

// Ordinal is the A06 wire ordinal of the row.
func (k Key) Ordinal() uint32 { return uint32(k.Ord / 1000) } //nolint:gosec // G115: Ord ≤ OrdMax, so Ord/1000 ≤ MaxUint32

// Sub is the row's re-split index, 0 for a row that was not re-split.
func (k Key) Sub() uint16 { return uint16(k.Ord % 1000) } //nolint:gosec // G115: < 1000

func (k Key) compare(o Key) int {
	switch {
	case k.TimeUnixNano != o.TimeUnixNano:
		return cmpInt(k.TimeUnixNano, o.TimeUnixNano)
	case k.Stream != o.Stream:
		return strings.Compare(k.Stream, o.Stream)
	}
	return cmpInt(k.Ord, o.Ord)
}

func cmpInt[T int64 | uint64](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (k Key) valid() bool {
	return k.TimeUnixNano >= 0 && validStream(k.Stream) && k.Ord <= OrdMax
}

func validStream(s string) bool { return s == streamStdout || s == streamStderr }

// pred is the greatest key below k, so "after pred(k)" is "from k on". The minimal key has none
// and is returned unchanged.
func (k Key) pred() Key {
	switch {
	case k.Ord > 0:
		return Key{k.TimeUnixNano, k.Stream, k.Ord - 1}
	case k.Stream == streamStdout:
		return Key{k.TimeUnixNano, streamStderr, OrdMax}
	case k.TimeUnixNano > 0:
		return Key{k.TimeUnixNano - 1, streamStdout, OrdMax}
	}
	return k
}

// succ is the least key above k, so "before succ(k)" is "up to k".
func (k Key) succ() Key {
	switch {
	case k.Ord < OrdMax:
		return Key{k.TimeUnixNano, k.Stream, k.Ord + 1}
	case k.Stream == streamStderr:
		return Key{k.TimeUnixNano, streamStdout, 0}
	case k.TimeUnixNano < math.MaxInt64:
		return Key{k.TimeUnixNano + 1, streamStderr, 0}
	}
	return k
}

// olderBoundary is the before-cursor for "every row with time < lo"; newerBoundary is the
// after-cursor for "every row with time ≥ hi" (spec §6.5).
func olderBoundary(lo int64) Key { return Key{lo, streamStderr, 0} }
func newerBoundary(hi int64) Key { return Key{hi - 1, streamStdout, OrdMax} }

// Cursor is a position in one container's history. It carries no authority, so it is unsigned;
// strict, canonical decoding catches tampering (D5). ContainerID is "" or 64 lowercase hex.
type Cursor struct {
	Key
	ContainerID string
}

type cursorJSON struct {
	T int64  `json:"t"`
	S string `json:"s"`
	O uint64 `json:"o"`
	C string `json:"c"`
}

// Encode is base64url (no padding) of the compact JSON {"t","s","o","c"}, in that order.
func (c Cursor) Encode() string {
	b, _ := json.Marshal(cursorJSON{c.TimeUnixNano, c.Stream, c.Ord, c.ContainerID}) // cannot fail
	return base64.RawURLEncoding.EncodeToString(b)
}

// DecodeCursor is Encode's strict inverse: anything malformed or non-canonical is ErrInvalidCursor.
func DecodeCursor(s string) (Cursor, error) {
	if s == "" || len(s) > maxCursorLen {
		return Cursor{}, ErrInvalidCursor
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(s)
	if err != nil {
		return Cursor{}, ErrInvalidCursor
	}
	var in struct {
		T *int64  `json:"t"`
		S *string `json:"s"`
		O *uint64 `json:"o"`
		C *string `json:"c"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil || dec.More() || in.T == nil || in.S == nil || in.O == nil || in.C == nil {
		return Cursor{}, ErrInvalidCursor
	}
	c := Cursor{Key{*in.T, *in.S, *in.O}, *in.C}
	if !c.valid() || !validCursorContainer(c.ContainerID) || c.Encode() != s {
		return Cursor{}, ErrInvalidCursor
	}
	return c, nil
}

func validCursorContainer(id string) bool { return id == "" || isFullContainerID(id) }

func isFullContainerID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if (id[i] < '0' || id[i] > '9') && (id[i] < 'a' || id[i] > 'f') {
			return false
		}
	}
	return true
}
