package loglevel

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// levelCase is one row of testdata/loglevel_cases.json, the file apps/web/src/lib/logLevel.test.ts
// also reads (spec L1-M6-B17 §6.2). Only the browser asserts the word, so Go keeps the level.
type levelCase struct {
	message string
	level   string // "" when the row has no level
}

type levelGroup struct {
	id    string
	cases []levelCase
}

// loadLevelCases enforces §6.2's schema and fails loudly, naming the group and row; it never skips.
func loadLevelCases(tb testing.TB) []levelGroup {
	tb.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "loglevel_cases.json"))
	if err != nil {
		tb.Fatalf("read the shared cases: %v", err)
	}
	var doc struct {
		About  string `json:"about"`
		Groups []struct {
			ID    string              `json:"id"`
			Title string              `json:"title"`
			Rows  [][]json.RawMessage `json:"rows"`
		} `json:"groups"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil || dec.More() {
		tb.Fatalf("loglevel_cases.json: not one document of {about, groups}: %v", err)
	}
	if doc.About == "" || len(doc.Groups) == 0 {
		tb.Fatalf("loglevel_cases.json: about or groups is empty")
	}
	id := regexp.MustCompile(`^(W08|B17)-P\d+$`)
	seen := map[string]bool{}
	levels := map[string]bool{"error": true, "warn": true, "info": true, "debug": true, "trace": true}
	groups := make([]levelGroup, 0, len(doc.Groups))
	for gi, g := range doc.Groups {
		if !id.MatchString(g.ID) || seen[g.ID] || g.Title == "" || len(g.Rows) == 0 {
			tb.Fatalf("loglevel_cases.json: group %d (%q): id malformed or repeated, or title or rows empty", gi, g.ID)
		}
		seen[g.ID] = true
		out := levelGroup{id: g.ID}
		for i, row := range g.Rows {
			if len(row) != 3 { // G4: a short row must not read as "no level"
				tb.Fatalf("loglevel_cases.json: %s row %d: %d elements, want [message, level, word]", g.ID, i, len(row))
			}
			var level, word *string
			if json.Unmarshal(row[1], &level) != nil || (level != nil && !levels[*level]) {
				tb.Fatalf("loglevel_cases.json: %s row %d: level %s is neither null nor a level name", g.ID, i, row[1])
			}
			if json.Unmarshal(row[2], &word) != nil || (level == nil && word != nil) {
				tb.Fatalf("loglevel_cases.json: %s row %d: word %s is not null or a string, or has no level", g.ID, i, row[2])
			}
			c := levelCase{message: caseMessage(tb, g.ID, i, row[0])}
			if level != nil {
				c.level = *level
			}
			out.cases = append(out.cases, c)
		}
		groups = append(groups, out)
	}
	return groups
}

// caseMessage is a JSON string, or a non-empty list of {text, times ≥ 1} parts, repeated and joined.
func caseMessage(tb testing.TB, group string, row int, raw json.RawMessage) string {
	tb.Helper()
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var parts []struct {
		Text  string `json:"text"`
		Times int    `json:"times"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&parts); err != nil || len(parts) == 0 {
		tb.Fatalf("loglevel_cases.json: %s row %d: message is neither a string nor a list of parts: %v", group, row, err)
	}
	var b strings.Builder
	for _, p := range parts {
		if p.Times < 1 {
			tb.Fatalf("loglevel_cases.json: %s row %d: a part repeats %d times", group, row, p.Times)
		}
		b.WriteString(strings.Repeat(p.Text, p.Times))
	}
	return b.String()
}

// T1 (spec L1-M6-B17 AC1, AC2) — Of gives logLevel.ts's level on every row of the file both
// tests read, so a change to either grammar alone fails one of them (card :120).
func TestLineLevelSharedCases(t *testing.T) {
	for _, g := range loadLevelCases(t) {
		t.Run(g.id, func(t *testing.T) {
			for i, c := range g.cases {
				if got := Of(c.message).String(); got != c.level {
					head := c.message[:min(len(c.message), 120)]
					t.Errorf("%s #%d (%d bytes) %q: Of = %q, logLevel.ts = %q", g.id, i, len(c.message), head, got, c.level)
				}
			}
		})
	}
}

// T2 (AC3) — Of is total: no panic on any byte prefix of a case or on invalid UTF-8, one of
// the six values, and the same answer twice. The seeds run under go test; -fuzz is optional (R3).
func FuzzLineLevel(f *testing.F) {
	for _, g := range loadLevelCases(f) {
		for _, c := range g.cases {
			f.Add(c.message[:min(len(c.message), 512)])
		}
	}
	for _, s := range []string{"\xff", "[\xff] x", "{\xff}", "{\"level\":\"\xff\"}", "{", "}", "", "\\"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		for n := 0; n <= min(len(s), 512); n++ {
			if l := Of(s[:n]); l > Error {
				t.Fatalf("Of(%q) = %d, not one of the six levels", s[:n], l)
			}
		}
		if a, b := Of(s), Of(s); a != b || a > Error {
			t.Fatalf("Of(%q) gave %d then %d", s, a, b)
		}
	})
}

// T3 (AC4) — the order L1-M6-B19's minimum is one comparison on, and the names it parses back.
func TestLogLevelOrdersForAMinimum(t *testing.T) {
	prev, prevName := None, "none"
	for i, c := range []struct {
		level Level
		name  string
	}{{None, ""}, {Trace, "trace"}, {Debug, "debug"}, {Info, "info"}, {Warn, "warn"}, {Error, "error"}} {
		if i > 0 && prev >= c.level {
			t.Errorf("%q (%d) is not above %q (%d)", c.name, c.level, prevName, prev)
		}
		if got := c.level.String(); got != c.name {
			t.Errorf("Level(%d).String() = %q, want %q", c.level, got, c.name)
		}
		if got, ok := Parse(c.name); !ok || got != c.level {
			t.Errorf("Parse(%q) = %d, %v; want %d, true", c.name, got, ok, c.level)
		}
		prev, prevName = c.level, c.name
	}
	for _, alias := range []string{"none", "warning", "WARN", "err", " info"} { // B24 D13: strict, no alias
		if got, ok := Parse(alias); ok || got != None {
			t.Errorf("Parse(%q) = %d, %v; want None, false", alias, got, ok)
		}
	}
}

// T4 (AC3; invariant 5) — the windows and jsonMax bound a call's work, so a 4 MiB line costs what
// its windows cost. TotalAlloc, not AllocsPerRun: a wholesale conversion is a single allocation (G5).
func TestLineLevelCostIsBoundedByTheWindows(t *testing.T) {
	const size, calls, limit = 4 << 20, 10, 64 << 10
	for _, c := range []struct {
		name, line string
		want       Level
	}{
		{"header", "[ERROR] " + strings.Repeat("é", size/2), Error},
		{"json", "{" + strings.Repeat("x", size) + "}", None},
		{"logfmt", "a=b " + strings.Repeat("é", size/2), None},
	} {
		var before, after runtime.MemStats
		got := None
		runtime.GC()
		runtime.ReadMemStats(&before)
		for range calls {
			got = Of(c.line)
		}
		runtime.ReadMemStats(&after)
		perCall := (after.TotalAlloc - before.TotalAlloc) / calls
		t.Logf("%s: %d bytes, %d B allocated per call", c.name, len(c.line), perCall)
		if got != c.want {
			t.Errorf("%s: Of = %q, want %q", c.name, got, c.want)
		}
		if perCall >= limit {
			t.Errorf("%s: %d B allocated per call, want < %d", c.name, perCall, limit)
		}
	}
}
