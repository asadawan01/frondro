package mcp

import (
	"encoding/json"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	maxReplyBytes = 64 << 10 // a tool result's json.Marshal size, the model's budget (scope §3.4.16; D6)
	maxLineBytes  = 2 << 10  // per message, after the ANSI strip (D20)
	maxTailLines  = 5000     // mirrors apps/agent/internal/docker/logs.go MaxTailLines (not importable)
	defaultLines  = 100
	defaultLimit  = 50
	maxLimit      = 500
	maxQueryRunes = 256
	maxSamplesOut = 60 // include_samples (card :246)
)

const esc = 0x1b

// stripANSI removes 7-bit ESC sequences (D21): CSI (ESC [, parameters 0x30–0x3F, intermediates
// 0x20–0x2F, one final 0x40–0x7E), OSC (ESC ] … BEL or ESC \) and the two-byte ESC + 0x20–0x7E.
// A malformed sequence ends at the first byte outside its grammar, which is kept; an unterminated
// one, or a trailing lone ESC, is dropped to the end. CSI and the two-byte form never consume a
// byte ≥ 0x80, and OSC ends only on ASCII, so the output is valid UTF-8 whenever s is. It returns
// s itself when s holds no ESC.
func stripANSI(s string) string {
	i := strings.IndexByte(s, esc)
	if i < 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i >= 0 {
		b.WriteString(s[:i])
		s = s[skipEscape(s, i):]
		i = strings.IndexByte(s, esc)
	}
	b.WriteString(s)
	return b.String()
}

// skipEscape returns the index just past the escape sequence that starts at s[i] == ESC.
func skipEscape(s string, i int) int {
	j := i + 1
	if j == len(s) {
		return j // a trailing lone ESC
	}
	switch c := s[j]; {
	case c == '[': // CSI
		j++
		for j < len(s) && s[j] >= 0x30 && s[j] <= 0x3f {
			j++
		}
		for j < len(s) && s[j] >= 0x20 && s[j] <= 0x2f {
			j++
		}
		if j < len(s) && s[j] >= 0x40 && s[j] <= 0x7e {
			j++
		}
		return j
	case c == ']': // OSC, ended by BEL or ESC \; another ESC ends it unterminated and is kept
		for j++; j < len(s); j++ {
			switch s[j] {
			case 0x07:
				return j + 1
			case esc:
				if j+1 < len(s) && s[j+1] == '\\' {
					return j + 2
				}
				return j
			}
		}
		return j
	case c >= 0x20 && c <= 0x7e: // the two-byte form
		return j + 1
	default: // ESC before a control or non-ASCII byte: drop the ESC, keep the byte
		return j
	}
}

// cutLine returns at most maxLineBytes of s, cut at the last rune start at or before byte
// maxLineBytes, and whether it cut (D20). A line of exactly maxLineBytes is not cut.
func cutLine(s string) (string, bool) {
	if len(s) <= maxLineBytes {
		return s, false
	}
	i := maxLineBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i], true
}

// lineView is one returned log line (§6.6), from the agent's tail or the archive, or a marker
// line of the archive (spec L1-M9-B27 D21): a tail line marshals as it did before B27.
type lineView struct {
	Timestamp   string `json:"timestamp,omitempty"`   // UTC RFC3339Nano; absent when Docker gave none (D17)
	Stream      string `json:"stream,omitempty"`      // "stdout" | "stderr"; a divider has none
	Message     string `json:"message"`               // ANSI-stripped, valid UTF-8, ≤ 2 KiB
	Truncated   bool   `json:"truncated,omitempty"`   // only the start of the line: cut here or by the agent (D20)
	Kind        string `json:"kind,omitempty"`        // "" a log line | "gap" a stored gap row | "divider"
	Cursor      string `json:"cursor,omitempty"`      // search matches only (B27 D22)
	ContainerID string `json:"containerId,omitempty"` // dividers only: the earlier container's full id
}

// envelopeSize is out's json.Marshal size: the bytes the SDK puts in structuredContent (§7 F15).
// The caller passes out with no lines and omitted at its widest, scanned (§6.7 step 1).
func envelopeSize(out any) (int, error) {
	b, err := json.Marshal(out)
	return len(b), err
}

// fit keeps one contiguous run of a reply's items, offered from the end the read is anchored at:
// newest first for the tail and every newest-first archive read, oldest first otherwise (§6.6;
// B19 D6, D7; B27 D5).
type fit struct {
	want, room  int
	newestFirst bool
	full        bool
	kept        []lineView // in offer order
	lines       int        // lines kept; markers never count toward want or omitted
	omitted     int
}

// runFit starts a fit of at most want lines in what maxReplyBytes leaves after envelope.
func runFit(envelope, want int, newestFirst bool) *fit {
	return &fit{want: want, room: maxReplyBytes - envelope, newestFirst: newestFirst}
}

// offer is the next item in the preferred order, line false for a marker. It is rendered, and kept
// if its bytes and one comma fit, only while fewer than want lines are kept and the cap is not
// full. The first item that does not fit fills the cap, so it and every later item are omitted:
// the kept items stay one contiguous run. It reports whether the item was kept.
func (f *fit) offer(line bool, render func() lineView) bool {
	if line && f.lines >= f.want {
		f.full = true
	}
	if !f.full {
		l := render()
		if b, err := json.Marshal(l); err == nil && len(b)+1 <= f.room {
			f.room -= len(b) + 1
			f.kept = append(f.kept, l)
			if line {
				f.lines++
			}
			return true
		}
		f.full = true
	}
	if line {
		f.omitted++
	}
	return false
}

// result is the kept items oldest first, never nil, and the count of lines left out.
func (f *fit) result() ([]lineView, int) {
	out := slices.Clone(f.kept)
	if out == nil {
		out = []lineView{}
	}
	if f.newestFirst {
		slices.Reverse(out)
	}
	return out, f.omitted
}

// aroundFit keeps the run of views around pivot that fits in what maxReplyBytes leaves after
// envelope: the pivot first, then one older and one newer item in turn, each side stopping at its
// own first item that does not fit while the other continues (§6.6). It returns the kept range
// [lo, hi) of views.
func aroundFit(envelope int, views []lineView, pivot int) (lo, hi int) {
	room := maxReplyBytes - envelope
	take := func(i int) bool {
		b, err := json.Marshal(views[i])
		if err != nil || len(b)+1 > room {
			return false
		}
		room -= len(b) + 1
		return true
	}
	lo, hi = pivot, pivot
	olderOpen, newerOpen := true, true
	for olderOpen || newerOpen {
		if newerOpen {
			if newerOpen = hi < len(views) && take(hi); newerOpen {
				hi++
			}
		}
		if olderOpen {
			if olderOpen = lo > 0 && take(lo-1); olderOpen {
				lo--
			}
		}
	}
	return lo, hi
}
