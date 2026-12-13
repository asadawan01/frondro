package logstore

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/asadawan01/frondro/apps/backend/internal/loglevel"
	"github.com/asadawan01/frondro/packages/subjects"
)

const (
	maxRowBytes   = 262_144 // the store's limit per encoded line, newline included (measurements.md §11.12)
	maxBodyBytes  = 4 << 20
	maxPieces     = 1000 // sub is 0–999 (D4)
	insertTimeout = 30 * time.Second
	splitField    = `,"split":"true"`

	replacementChar = string(utf8.RuneError) // U+FFFD, one per run of invalid bytes
)

// writer has no state, lock or cap of its own: each Write runs on its caller's goroutine, bounded
// by the archiver's per-host lanes (D8, invariant 9).
type writer struct{ c *client }

// NewWriter returns the VictoriaLogs Writer. It reads the password file once, if FromEnv did not.
func NewWriter(cfg Config) (Writer, error) {
	c, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	return &writer{c: c}, nil
}

// Write encodes every row first, so a refused row sends nothing and returns a *RowError, then
// posts the lines in input order in bodies of at most 4 MiB, one after another. A row's lines
// never straddle two bodies unless the row alone exceeds one (spec L1-M8-B25 D10): a body is
// the store's unit of loss, so a lost body loses whole rows.
func (w *writer) Write(ctx context.Context, rows []Row) error {
	var bodies [][]byte
	var body []byte
	for i := range rows {
		lines, err := encodeRow(&rows[i])
		if err != nil {
			return &RowError{Index: i, Err: err}
		}
		size := 0
		for _, l := range lines {
			size += len(l)
		}
		if len(body) > 0 && len(body)+size > maxBodyBytes {
			bodies, body = append(bodies, body), nil
		}
		for _, l := range lines {
			if len(body)+len(l) > maxBodyBytes {
				bodies, body = append(bodies, body), nil
			}
			body = append(body, l...)
		}
	}
	if len(body) > 0 {
		bodies = append(bodies, body)
	}
	for _, b := range bodies {
		if err := w.send(ctx, b); err != nil {
			return err
		}
	}
	return nil
}

func (w *writer) send(ctx context.Context, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, insertTimeout)
	defer cancel()
	return w.c.insert(ctx, body)
}

func (r *Row) validate() error {
	switch {
	case subjects.ValidateHostID(r.HostID) != nil:
		return fmt.Errorf("%w: host_id", ErrInvalidRequest)
	case subjects.ValidateContainerID(r.ContainerID) != nil:
		return fmt.Errorf("%w: container_id", ErrInvalidRequest)
	case r.TimeUnixNano < 0:
		return fmt.Errorf("%w: time before 1970", ErrInvalidRequest)
	case !validStream(r.Stream):
		return fmt.Errorf("%w: stream", ErrInvalidRequest)
	case r.Level > loglevel.Error:
		return fmt.Errorf("%w: level", ErrInvalidRequest)
	case r.Kind != "" && r.Kind != "gap":
		return fmt.Errorf("%w: kind", ErrInvalidRequest)
	}
	return nil
}

// RowError is Write's refusal of rows[Index] before anything was sent. Err wraps
// ErrRowTooLarge or ErrInvalidRequest; the refusal is deterministic, so a retry cannot help.
type RowError struct {
	Index int
	Err   error
}

func (e *RowError) Error() string { return fmt.Sprintf("logstore: row %d: %v", e.Index, e.Err) }
func (e *RowError) Unwrap() error { return e.Err }

// encodeRow is spec §6.4: one NDJSON line, or n ≤ 1000 split lines whose pieces rejoin to
// ToValidUTF8(Message), less the first FromSub pieces (L1-M8-B25 D10). Fields are in a fixed
// order; empty ones are left out.
func encodeRow(r *Row) ([][]byte, error) {
	lines, err := encodeAll(r)
	if err != nil || r.FromSub == 0 {
		return lines, err
	}
	if int(r.FromSub) >= len(lines) {
		return nil, nil
	}
	return lines[r.FromSub:], nil
}

func encodeAll(r *Row) ([][]byte, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	msg := strings.ToValidUTF8(r.Message, replacementChar) // envelope.go's policy (D7)
	prefix := append(append([]byte(`{"_time":"`), ftime(r.TimeUnixNano)...), `","_msg":"`...)
	if len(prefix)+suffixLen(r, r.Split)+escapedLenString(msg) <= maxRowBytes {
		line := appendEscaped(append([]byte(nil), prefix...), msg)
		return guarded([][]byte{appendSuffix(line, r, OrdOf(r.Ordinal, 0), r.Split)})
	}
	overhead := len(prefix) + suffixLen(r, true)
	if overhead >= maxRowBytes {
		return nil, fmt.Errorf("%w: %d bytes without the message", ErrRowTooLarge, overhead)
	}
	room := maxRowBytes - overhead
	var lines [][]byte
	for len(msg) > 0 {
		cut, used := 0, 0
		for cut < len(msg) {
			r, size := utf8.DecodeRuneInString(msg[cut:])
			if used+escapedLen(r) > room {
				break
			}
			used += escapedLen(r)
			cut += size
		}
		if cut == 0 || len(lines) == maxPieces {
			return nil, fmt.Errorf("%w: the message needs more than %d rows", ErrRowTooLarge, maxPieces)
		}
		line := appendEscaped(append([]byte(nil), prefix...), msg[:cut])
		lines = append(lines, appendSuffix(line, r, OrdOf(r.Ordinal, uint16(len(lines))), true)) //nolint:gosec // G115: < maxPieces
		msg = msg[cut:]
	}
	return guarded(lines)
}

// guarded is the post-encode check (§7 gotcha 5: an oversized line is a silent 200 loss): every
// line's real length, newline included, is within the limit before anything is sent.
func guarded(lines [][]byte) ([][]byte, error) {
	for _, l := range lines {
		if len(l) > maxRowBytes {
			return nil, fmt.Errorf("%w: an encoded line exceeds %d bytes", ErrRowTooLarge, maxRowBytes)
		}
	}
	return lines, nil
}

// appendSuffix writes everything after _msg's value, newline included.
func appendSuffix(dst []byte, r *Row, ord uint64, split bool) []byte {
	dst = append(dst, '"')
	dst = appendField(dst, "host_id", r.HostID)
	dst = appendField(dst, "container_id", r.ContainerID)
	dst = appendField(dst, "log_stream", r.Stream)
	dst = append(dst, `,"ord":"`...)
	dst = append(dst, fmt.Sprintf("%0*d", ordDigits, ord)...)
	dst = append(dst, '"')
	dst = appendField(dst, "level", r.Level.String())
	if split {
		dst = append(dst, splitField...)
	}
	dst = appendField(dst, "kind", r.Kind)
	dst = appendField(dst, "container_name", r.Container.Name)
	dst = appendField(dst, "image", r.Container.Image)
	dst = appendField(dst, "compose_project", r.Container.ComposeProject)
	dst = appendField(dst, "compose_service", r.Container.ComposeService)
	if r.Container.ComposeNumber != 0 {
		dst = appendField(dst, "compose_number", strconv.FormatUint(uint64(r.Container.ComposeNumber), 10))
	}
	return append(dst, "}\n"...)
}

func suffixLen(r *Row, split bool) int { return len(appendSuffix(nil, r, 0, split)) }

// appendField writes ,"name":"value" with value made valid UTF-8 and escaped; "" is left out.
func appendField(dst []byte, name, value string) []byte {
	if value == "" {
		return dst
	}
	dst = append(append(append(dst, `,"`...), name...), `":"`...)
	return append(appendEscaped(dst, strings.ToValidUTF8(value, replacementChar)), '"')
}

// escapeSeq is a rune's JSON escape inside a string, or "" when it is written raw (no HTML
// escaping). escapedLen and appendEscaped both derive from it, so the measured length cannot
// drift from the bytes sent (spec §6.4).
func escapeSeq(r rune) string {
	switch r {
	case '"':
		return `\"`
	case '\\':
		return `\\`
	case '\n':
		return `\n`
	case '\r':
		return `\r`
	case '\t':
		return `\t`
	}
	if r >= 0 && r < 0x20 {
		return controlEscapes[r]
	}
	return ""
}

// controlEscapes holds \u00XX for every other rune below 0x20.
var controlEscapes = func() (t [0x20]string) {
	const hex = "0123456789abcdef"
	for i := range t {
		t[i] = `\u00` + string(hex[i>>4]) + string(hex[i&0xf])
	}
	return t
}()

// escapedLen is a rune's encoded length inside a JSON string.
func escapedLen(r rune) int {
	if e := escapeSeq(r); e != "" {
		return len(e)
	}
	return utf8.RuneLen(r)
}

func escapedLenString(s string) int {
	n := 0
	for _, r := range s {
		n += escapedLen(r)
	}
	return n
}

// appendEscaped writes s (valid UTF-8) as JSON string content.
func appendEscaped(dst []byte, s string) []byte {
	for _, r := range s {
		if e := escapeSeq(r); e != "" {
			dst = append(dst, e...)
		} else {
			dst = utf8.AppendRune(dst, r)
		}
	}
	return dst
}
