// Package loglevel is the log level grammar shared by the MCP tools' level filter (L1 🔶20 7(a);
// L1-M6-B17), the archiver and the history API (L1-M8-B24, 🔶22 choice 7a; spec L1-M8-B24 D6, D13):
// a Go port of apps/web/src/lib/logLevel.ts, whose cases it shares with logLevel.test.ts in
// testdata/loglevel_cases.json. Lengths are UTF-16 code units (spec L1-M6-B17 D1), the tokenizer's
// whitespace is JS \s (D2), and JSON acceptance is JSON.parse's (D3); see that spec's §6.3 for the
// construct-by-construct equivalence. A grammar change edits logLevel.ts, this file and the case
// file together (D-133).

package loglevel

import (
	"math"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// Level is a line's level, ordered so a minimum is one comparison (L1-M6-B19).
type Level uint8

const (
	None Level = iota // the line has no level
	Trace
	Debug
	Info
	Warn
	Error
)

// String is the browser's name for the level, and "" for None.
func (l Level) String() string {
	switch l {
	case Trace:
		return "trace"
	case Debug:
		return "debug"
	case Info:
		return "info"
	case Warn:
		return "warn"
	case Error:
		return "error"
	default:
		return ""
	}
}

// Parse is the strict inverse of String: "" is None, and only String's names are accepted, never an
// alias (spec L1-M8-B24 D13).
func Parse(name string) (Level, bool) {
	if name == "" {
		return None, true
	}
	for l := Trace; l <= Error; l++ {
		if l.String() == name {
			return l, true
		}
	}
	return None, false
}

const ( // UTF-16 code units, as logLevel.ts:19-22 (D1)
	headerWindow    = 160
	headerMaxTokens = 8
	logfmtWindow    = 1024
	jsonMax         = 65_536
)

// aliasCap is longer than any alias ("emergency") and any JSON level key ("levelname"), so a word
// that does not fit is never one.
const aliasCap = 10

// aliases is spec_L1-M5-W08.md §6.3, read-only after init.
var aliases = map[string]Level{
	"error": Error, "err": Error, "eror": Error, "fatal": Error, "ftl": Error, "panic": Error,
	"dpanic": Error, "crit": Error, "critical": Error, "alert": Error, "emerg": Error, "emergency": Error,
	"warn": Warn, "warning": Warn, "wrn": Warn,
	"info": Info, "inf": Info,
	"debug": Debug, "dbg": Debug, "dbug": Debug,
	"trace": Trace, "trc": Trace,
}

// Of is logLevel.ts's parseLevel level of a message: J, then L, then H (spec_L1-M5-W08.md §6.2–§6.3).
// Pure and total: it never panics, logs nothing, and reads only immutable package tables.
func Of(message string) Level {
	// J1: the first and last non-space bytes, by index scans.
	first := 0
	for first < len(message) && isSpace(message[first]) {
		first++
	}
	if first < len(message) && message[first] == '{' {
		last := len(message) - 1
		for last > first && isSpace(message[last]) {
			last--
		}
		return fromJSON(message, last)
	}
	if level := fromLogfmt(message); level != None {
		return level
	}
	return fromHeader(message)
}

// ---- units, letters and spaces

// isSpace is logLevel.ts's ASCII isSpace, as a byte test: no UTF-8 multibyte sequence holds a
// byte below 0x80, so it agrees with the TS test on code units.
func isSpace(b byte) bool { return b == ' ' || (b >= '\t' && b <= '\r') }

// jsSpace is exactly the 25 code points of JS \s (D2).
func jsSpace(r rune) bool {
	switch {
	case r >= 0x09 && r <= 0x0d, r == 0x20, r == 0xa0, r == 0x1680, r >= 0x2000 && r <= 0x200a,
		r == 0x2028, r == 0x2029, r == 0x202f, r == 0x205f, r == 0x3000, r == 0xfeff:
		return true
	}
	return false
}

func isLetter(b byte) bool { return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') }
func isUpper(b byte) bool  { return b >= 'A' && b <= 'Z' }
func isDigit(b byte) bool  { return b >= '0' && b <= '9' }

// units is the UTF-16 length of r; an invalid byte, decoded as U+FFFD, is one unit.
func units(r rune) int {
	if n := utf16.RuneLen(r); n > 0 {
		return n
	}
	return 1
}

// window is the prefix of s whose runes start before unit n (D1): a rune straddling the edge is
// kept whole, as TS keeps its high surrogate. It walks no further than the edge.
func window(s string, n int) string {
	if len(s) <= n { // a string has no more units than bytes
		return s
	}
	u := 0
	for i := 0; i < len(s); {
		if u >= n {
			return s[:i]
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		u += units(r)
		i += size
	}
	return s
}

// longerThan reports whether s has more than n UTF-16 units, stopping at the n+1st.
func longerThan(s string, n int) bool {
	if len(s) <= n {
		return false
	}
	u := 0
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if u += units(r); u > n {
			return true
		}
		i += size
	}
	return false
}

// leadingLetters is ALPHA_RUN: the leading ASCII letters of s.
func leadingLetters(s string) string {
	i := 0
	for i < len(s) && isLetter(s[i]) {
		i++
	}
	return s[:i]
}

// normalise looks up an ASCII letter run in any case, without allocating.
func normalise(word string) Level {
	if len(word) > aliasCap {
		return None
	}
	var buf [aliasCap]byte
	for i := 0; i < len(word); i++ {
		b := word[i]
		if isUpper(b) {
			b += 'a' - 'A'
		}
		buf[i] = b
	}
	return aliases[string(buf[:len(word)])]
}

// numericLevel is pino's and bunyan's numbers: 10 trace … 60 fatal; below 10, no level.
func numericLevel(n float64) Level {
	switch {
	case n >= 50:
		return Error
	case n >= 40:
		return Warn
	case n >= 30:
		return Info
	case n >= 20:
		return Debug
	case n >= 10:
		return Trace
	}
	return None
}

// ---- the header tokenizer (H1), shared by L1 and H

type token struct {
	text    string
	at, end int // byte offsets of the token and of the end of the match
}

// nextToken is TOKEN = /\s*(\[[^\]]*\]|<[^>]*>|\S+)/y at from, with JS \s; ok is false at the end.
func nextToken(s string, from int) (token, bool) {
	i := from
	for i < len(s) {
		r, size := utf8.DecodeRuneInString(s[i:])
		if !jsSpace(r) {
			break
		}
		i += size
	}
	if i >= len(s) {
		return token{}, false
	}
	if c := s[i]; c == '[' || c == '<' {
		closer := byte(']')
		if c == '<' {
			closer = '>'
		}
		if j := strings.IndexByte(s[i+1:], closer); j >= 0 {
			end := i + 1 + j + 1
			return token{text: s[i:end], at: i, end: end}, true
		}
	}
	j := i
	for j < len(s) {
		r, size := utf8.DecodeRuneInString(s[j:])
		if jsSpace(r) {
			break
		}
		j += size
	}
	return token{text: s[i:j], at: i, end: j}, true
}

// isGroup is isStructural's first test: [..] or <..>, by bytes. A UTF-8 string ends in ']' exactly
// when its last rune is ']', so byte length and bytes agree with TS's units here.
func isGroup(t string) bool {
	return len(t) >= 2 && ((t[0] == '[' && t[len(t)-1] == ']') || (t[0] == '<' && t[len(t)-1] == '>'))
}

// bracketWord is BRACKET_LEVEL: a whole [word] or <word> token, padded with JS \s.
func bracketWord(t string) (string, bool) {
	if !isGroup(t) {
		return "", false
	}
	inner := t[1 : len(t)-1]
	for inner != "" {
		r, size := utf8.DecodeRuneInString(inner)
		if !jsSpace(r) {
			break
		}
		inner = inner[size:]
	}
	for inner != "" {
		r, size := utf8.DecodeLastRuneInString(inner)
		if !jsSpace(r) {
			break
		}
		inner = inner[:len(inner)-size]
	}
	if inner == "" || leadingLetters(inner) != inner {
		return "", false
	}
	return inner, true
}

// colonWord is COLON_LEVEL: the leading letters of a token that continues with ':'.
func colonWord(t string) (string, bool) {
	w := leadingLetters(t)
	if w == "" || len(w) == len(t) || t[len(w)] != ':' {
		return "", false
	}
	return w, true
}

func allLetters(t string) bool { return t != "" && leadingLetters(t) == t }

func allUpper(t string) bool {
	for i := 0; i < len(t); i++ {
		if !isUpper(t[i]) {
			return false
		}
	}
	return t != ""
}

func allDigits(t string) bool {
	for i := 0; i < len(t); i++ {
		if !isDigit(t[i]) {
			return false
		}
	}
	return t != ""
}

// isKlog is KLOG = /^[IWEF]\d{4}$/.
func isKlog(t string) bool {
	return len(t) == 5 && (t[0] == 'I' || t[0] == 'W' || t[0] == 'E' || t[0] == 'F') && allDigits(t[1:])
}

// isKlogTime is KLOG_TIME = /^\d{2}:\d{2}:\d{2}(?:\.\d+)?$/.
func isKlogTime(t string) bool {
	if len(t) < 8 || !allDigits(t[0:2]) || t[2] != ':' || !allDigits(t[3:5]) || t[5] != ':' || !allDigits(t[6:8]) {
		return false
	}
	return len(t) == 8 || (t[8] == '.' && allDigits(t[9:]))
}

// isNumeric is NUMERIC = /^[+-]?\d[\d:.,/#+\-TZ]*$/.
func isNumeric(t string) bool {
	i := 0
	if i < len(t) && (t[i] == '+' || t[i] == '-') {
		i++
	}
	if i >= len(t) || !isDigit(t[i]) {
		return false
	}
	for i++; i < len(t); i++ {
		switch c := t[i]; {
		case isDigit(c), c == ':', c == '.', c == ',', c == '/', c == '#', c == '+', c == '-', c == 'T', c == 'Z':
		default:
			return false
		}
	}
	return true
}

// isSeparator is SEPARATOR = /^(?:\||-{1,3})$/.
func isSeparator(t string) bool { return t == "|" || t == "-" || t == "--" || t == "---" }

// isZone is ZONE = /^[A-Z]{2,5}$/.
func isZone(t string) bool { return len(t) >= 2 && len(t) <= 5 && allUpper(t) }

// levelToken is H2 step 1: the five delimited forms, each only with an alias. prev and next are ""
// when absent; a token is never empty.
func levelToken(t string, index int, prev, next string) Level {
	if w, ok := bracketWord(t); ok {
		if level := normalise(w); level != None {
			return level
		}
	}
	if w, ok := colonWord(t); ok {
		if level := normalise(w); level != None {
			return level
		}
	}
	if prev == "|" && next == "|" && allLetters(t) {
		if level := normalise(t); level != None {
			return level
		}
	}
	if allUpper(t) {
		if level := normalise(t); level != None {
			return level
		}
	}
	if index == 0 && isKlog(t) && isKlogTime(next) {
		switch t[0] {
		case 'I':
			return Info
		case 'W':
			return Warn
		default: // E, F
			return Error
		}
	}
	return None
}

// isStructural is H3: groups, numbers and times, separators, a zone. prev is "" when absent.
func isStructural(t, prev string) bool {
	if isGroup(t) {
		w, ok := bracketWord(t)
		return !ok || normalise(w) == None
	}
	if isNumeric(t) || isSeparator(t) {
		return true
	}
	return prev != "" && isZone(t) && isNumeric(prev) && strings.Contains(prev, ":") && normalise(t) == None
}

// ---- L — logfmt, only on a logfmt-shaped line

// keyAt is the length of KEY = /[A-Za-z_][\w.-]*=/ matched at s[i:], with its '=', or 0.
func keyAt(s string, i int) int {
	if i >= len(s) || (!isLetter(s[i]) && s[i] != '_') {
		return 0
	}
	j := i + 1
	for j < len(s) && (isLetter(s[j]) || isDigit(s[j]) || s[j] == '_' || s[j] == '.' || s[j] == '-') {
		j++
	}
	if j >= len(s) || s[j] != '=' {
		return 0
	}
	return j + 1 - i
}

func fromLogfmt(m string) Level {
	s := window(m, logfmtWindow)
	// L1: past any leading structural tokens, the first token must be a key=value pair.
	prev := ""
	tok, ok := nextToken(s, 0)
	for ok && isStructural(tok.text, prev) {
		prev = tok.text
		tok, ok = nextToken(s, tok.end)
	}
	if !ok || keyAt(tok.text, 0) == 0 {
		return None
	}
	// L2: a quote-aware scan of pairs, left to right, on ASCII whitespace.
	for i := tok.at; i < len(s); {
		for i < len(s) && isSpace(s[i]) {
			i++
		}
		if i >= len(s) {
			break
		}
		n := keyAt(s, i)
		if n == 0 {
			for i < len(s) && !isSpace(s[i]) {
				i++
			}
			continue
		}
		key := s[i : i+n-1]
		i += n
		var from, to int
		if i < len(s) && s[i] == '"' {
			from = i + 1
			j := from
			for j < len(s) && s[j] != '"' {
				if s[j] == '\\' {
					j += 2 // bytes: a skipped continuation byte is never '"' or '\'
				} else {
					j++
				}
			}
			if j >= len(s) {
				return None // an unterminated quote ends the scan
			}
			to, i = j, j+1
		} else {
			from = i
			for i < len(s) && !isSpace(s[i]) {
				i++
			}
			to = i
		}
		// L3: the first level key decides; an unrecognised value yields nothing.
		if key == "level" || key == "lvl" || key == "severity" {
			return normalise(leadingLetters(s[from:to]))
		}
	}
	return None
}

// ---- H — the line's header

func fromHeader(m string) Level {
	s := window(m, headerWindow)
	prev := ""
	tok, ok := nextToken(s, 0)
	for index := 0; ok && index < headerMaxTokens; index++ {
		// One token of lookahead beyond the walk, for the pipe and klog forms.
		next, nextOK := nextToken(s, tok.end)
		nextText := ""
		if nextOK {
			nextText = next.text
		}
		if level := levelToken(tok.text, index, prev, nextText); level != None {
			return level
		}
		if !isStructural(tok.text, prev) {
			return None
		}
		prev = tok.text
		tok, ok = next, nextOK
	}
	return None
}

// ---- J — JSON, final once the line opens with '{' (§6.4)

// jsonKeys is J3's order: the first present key decides.
var jsonKeys = [...]string{"level", "lvl", "severity", "levelname"}

type valueKind uint8

const (
	valueAbsent valueKind = iota
	valueString
	valueNumber
	valueOther // an object, array, true, false or null: no level
)

// prefix collects the start of a decoded JSON string without allocating. For a key it keeps every
// unit while they are ASCII; for a value, its leading ASCII letters. over marks a key that cannot
// match (non-ASCII, or too long) or a letter run too long to be an alias.
type prefix struct {
	b       [aliasCap]byte
	n       int
	letters bool
	done    bool
	over    bool
}

// add takes one decoded unit: b when ascii, and any non-ASCII unit otherwise.
func (p *prefix) add(b byte, ascii bool) {
	switch {
	case p.done:
	case p.letters && (!ascii || !isLetter(b)):
		p.done = true
	case !ascii || p.n == len(p.b):
		p.done, p.over = true, true
	default:
		p.b[p.n] = b
		p.n++
	}
}

func (p *prefix) text() string { return string(p.b[:p.n]) }

type jsonValue struct {
	kind valueKind
	run  prefix // valueString: the leading letters
	num  string // valueNumber: the text, converted only at the decision
}

func fromJSON(m string, last int) Level {
	if m[last] != '}' || longerThan(m, jsonMax) {
		return None
	}
	var found [len(jsonKeys)]jsonValue
	if !scanJSON(m, &found) {
		return None // JSON.parse would throw
	}
	for k := range found {
		switch v := &found[k]; v.kind {
		case valueAbsent:
			continue
		case valueString:
			if v.run.over {
				return None
			}
			return normalise(v.run.text())
		case valueNumber:
			f, _ := strconv.ParseFloat(v.num, 64) // the scanner admits only JSON numbers
			if math.IsInf(f, 0) {
				return None
			}
			return numericLevel(f)
		default:
			return None
		}
	}
	return None
}

// containers is the open-container stack, one bit per level (set for an object), so its memory is
// depth/8 bytes; JSON.parse has no depth cap below jsonMax (D3).
type containers struct {
	bits  []uint64
	depth int
}

func (c *containers) push(object bool) {
	w := c.depth / 64
	if w == len(c.bits) {
		c.bits = append(c.bits, 0)
	}
	if bit := uint64(1) << (c.depth % 64); object {
		c.bits[w] |= bit
	} else {
		c.bits[w] &^= bit
	}
	c.depth++
}

func (c *containers) topIsObject() bool {
	i := c.depth - 1
	return c.bits[i/64]&(uint64(1)<<(i%64)) != 0
}

func jsonSpace(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r') {
		i++
	}
	return i
}

// scanJSON reports whether s is exactly ws object ws under RFC 8259, iteratively, recording in found
// the last value of each top-level key in jsonKeys.
func scanJSON(s string, found *[len(jsonKeys)]jsonValue) bool {
	const (
		wantValue = iota
		wantKey
		afterValue
	)
	var stack containers
	i := jsonSpace(s, 0)
	if i >= len(s) || s[i] != '{' {
		return false
	}
	capture := -1 // the index in found of the value about to be scanned
	state := wantValue
	for {
		switch state {
		case wantValue:
			if i >= len(s) {
				return false
			}
			var v *jsonValue
			if capture >= 0 {
				v = &found[capture]
				*v = jsonValue{kind: valueOther}
			}
			capture = -1
			switch c := s[i]; {
			case c == '{' || c == '[':
				stack.push(c == '{')
				i = jsonSpace(s, i+1)
				switch {
				case i < len(s) && ((c == '{' && s[i] == '}') || (c == '[' && s[i] == ']')):
					stack.depth--
					i++
					state = afterValue
				case c == '{':
					state = wantKey
				}
			case c == '"':
				var run *prefix
				if v != nil {
					v.kind = valueString
					run = &v.run
					run.letters = true
				}
				end, ok := scanString(s, i, run)
				if !ok {
					return false
				}
				i, state = end, afterValue
			case c == '-' || isDigit(c):
				end, ok := scanNumber(s, i)
				if !ok {
					return false
				}
				if v != nil {
					v.kind, v.num = valueNumber, s[i:end]
				}
				i, state = end, afterValue
			case strings.HasPrefix(s[i:], "true"):
				i, state = i+4, afterValue
			case strings.HasPrefix(s[i:], "false"):
				i, state = i+5, afterValue
			case strings.HasPrefix(s[i:], "null"):
				i, state = i+4, afterValue
			default:
				return false
			}
		case wantKey:
			if i >= len(s) || s[i] != '"' {
				return false
			}
			var key prefix
			end, ok := scanString(s, i, &key)
			if !ok {
				return false
			}
			if stack.depth == 1 && !key.over { // top-level members only
				for k, name := range jsonKeys {
					if key.text() == name {
						capture = k
					}
				}
			}
			if i = jsonSpace(s, end); i >= len(s) || s[i] != ':' {
				return false
			}
			i, state = jsonSpace(s, i+1), wantValue
		case afterValue:
			if stack.depth == 0 {
				return jsonSpace(s, i) == len(s) // trailing content is an error
			}
			if i = jsonSpace(s, i); i >= len(s) {
				return false
			}
			object := stack.topIsObject()
			switch {
			case s[i] == ',':
				i = jsonSpace(s, i+1)
				if object {
					state = wantKey
				} else {
					state = wantValue
				}
			case (object && s[i] == '}') || (!object && s[i] == ']'):
				stack.depth--
				i++
			default:
				return false
			}
		}
	}
}

// scanString validates the JSON string at s[i] == '"' to its end and returns the index past its
// closing quote, feeding each decoded unit to p when p is not nil.
func scanString(s string, i int, p *prefix) (int, bool) {
	for i++; i < len(s); {
		c := s[i]
		switch {
		case c == '"':
			return i + 1, true
		case c < 0x20:
			return 0, false // a raw control character
		case c != '\\':
			if p != nil {
				p.add(c, c < 0x80)
			}
			i++
			continue
		}
		if i+1 >= len(s) {
			return 0, false
		}
		var unit byte
		ascii := true
		switch s[i+1] {
		case '"', '\\', '/':
			unit = s[i+1]
		case 'b':
			unit = '\b'
		case 'f':
			unit = '\f'
		case 'n':
			unit = '\n'
		case 'r':
			unit = '\r'
		case 't':
			unit = '\t'
		case 'u':
			if i+6 > len(s) {
				return 0, false
			}
			hi, ok1 := hexByte(s[i+2], s[i+3])
			lo, ok2 := hexByte(s[i+4], s[i+5])
			if !ok1 || !ok2 {
				return 0, false
			}
			unit, ascii = lo, hi == 0 && lo < 0x80
			i += 4
		default:
			return 0, false
		}
		if p != nil {
			p.add(unit, ascii)
		}
		i += 2
	}
	return 0, false
}

func hexByte(a, b byte) (byte, bool) {
	x, ok1 := hexDigit(a)
	y, ok2 := hexDigit(b)
	return x<<4 | y, ok1 && ok2
}

func hexDigit(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

// scanNumber matches -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)? at s[i:].
func scanNumber(s string, i int) (int, bool) {
	digits := func(j int) int {
		for j < len(s) && isDigit(s[j]) {
			j++
		}
		return j
	}
	if s[i] == '-' {
		i++
	}
	switch {
	case i < len(s) && s[i] == '0':
		i++
	case i < len(s) && s[i] >= '1' && s[i] <= '9':
		i = digits(i)
	default:
		return 0, false
	}
	if i < len(s) && s[i] == '.' {
		j := digits(i + 1)
		if j == i+1 {
			return 0, false
		}
		i = j
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		j := digits(i)
		if j == i {
			return 0, false
		}
		i = j
	}
	return i, true
}
