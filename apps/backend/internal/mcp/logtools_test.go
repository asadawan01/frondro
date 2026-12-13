package mcp

import (
	"fmt"
	"strings"
	"testing"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

var webID = hexID("ab", 'a')

// logsServer is h1 with one container, web, whose tail reply is resp.
func logsServer(t *testing.T, resp *messagingv1.TailLogsResponse) *toolFixture {
	t.Helper()
	return newToolServer(t, func(f *toolFixture) {
		f.agent.lists["h1"] = []*messagingv1.ContainerSummary{summary(webID, "web", running, "")}
		f.agent.tails["h1"] = resp
	})
}

// fetched is the lines value of every TailLogs the fake received.
func (f *fakeAgent) fetched() []uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []uint32
	for _, a := range f.tailArgs {
		out = append(out, a.lines)
	}
	return out
}

func messages(lines []lineView) []string {
	out := make([]string, 0, len(lines))
	for _, l := range lines {
		out = append(out, l.Message)
	}
	return out
}

// L1 — defaults and rendering: 100 lines asked with no until; ANSI stripped, invalid bytes made
// U+FFFD, a UTC RFC3339Nano stamp or none, the agent's line and reply flags, the counts, the ids
// (AC2, AC3; D15, D17, D20).
func TestGetContainerLogsDefaults(t *testing.T) {
	f := logsServer(t, &messagingv1.TailLogsResponse{Truncated: true, Entries: []*messagingv1.TailEntry{
		entry(123456789, streamOut, "\x1b[32mok"),
		entry(-1, streamErr, "\xff bad"),
		{TimestampUnixNano: t0.UnixNano(), Stream: streamOut, Data: []byte("the start of a long line"), DataTruncated: true},
	}})
	res := f.call(t, "get_container_logs", map[string]any{"container": "web"})
	var out logsOut
	res.ok(t, "get_container_logs", &out)
	f.agent.mu.Lock()
	args := f.agent.tailArgs
	f.agent.mu.Unlock()
	if len(args) != 1 || args[0].hostID != "h1" || args[0].containerID != webID || args[0].lines != 100 || !args[0].until.IsZero() {
		t.Errorf("TailLogs args %+v; want one read of h1's web, 100 lines, zero until", args)
	}
	want := []lineView{
		{Timestamp: "2026-10-31T12:00:00.123456789Z", Stream: "stdout", Message: "ok"},
		{Stream: "stderr", Message: "� bad"},
		{Timestamp: "2026-10-31T12:00:00Z", Stream: "stdout", Message: "the start of a long line", Truncated: true},
	}
	if fmt.Sprint(out.Lines) != fmt.Sprint(want) || strings.Count(string(res.structured), `"timestamp"`) != 2 {
		t.Errorf("lines %+v (%s); want %+v with no timestamp key on the unstamped line", out.Lines, res.structured, want)
	}
	if out.HostID != "h1" || out.ContainerID != webID || out.ContainerName != "web" || !out.Truncated || out.Scanned != 3 ||
		out.Omitted != 0 || !strings.Contains(string(res.structured), `"unsearched":[]`) {
		t.Errorf("reply %s; want h1, the full id, web, truncated, scanned 3, omitted 0, unsearched []", res.structured)
	}
}

// L2 — stream is filtered in the backend over a 5,000-line read; the newest matches come back
// oldest first and the older matches are counted (AC2, AC3; D14, D15).
func TestGetContainerLogsStream(t *testing.T) {
	resp := &messagingv1.TailLogsResponse{}
	for i := range 10 {
		s := streamOut
		if i%2 == 1 {
			s = streamErr
		}
		resp.Entries = append(resp.Entries, entry(int64(i), s, fmt.Sprintf("line %d", i)))
	}
	f := logsServer(t, resp)
	var out logsOut
	f.call(t, "get_container_logs", map[string]any{"container": "web", "lines": 3, "stream": "stderr"}).ok(t, "stderr", &out)
	if got := fmt.Sprint(f.agent.fetched()); got != "[5000]" {
		t.Errorf("fetched %s; want [5000]", got)
	}
	if got := messages(out.Lines); fmt.Sprint(got) != "[line 5 line 7 line 9]" || out.Omitted != 2 || out.Scanned != 10 || out.Lines[0].Stream != "stderr" {
		t.Errorf("lines %v, omitted %d, scanned %d; want the newest 3 stderr lines oldest first, 2, 10", got, out.Omitted, out.Scanned)
	}
}

// L3 — level is a minimum over the dashboard's grammar, and a line with no level never passes,
// not even trace (AC2; D11).
func TestGetContainerLogsLevel(t *testing.T) {
	f := logsServer(t, &messagingv1.TailLogsResponse{Entries: []*messagingv1.TailEntry{
		entry(1, streamOut, "ERROR x"), entry(2, streamOut, "WARN y"), entry(3, streamOut, "INFO z"),
		entry(4, streamOut, `{"level":"warn","msg":"j"}`), entry(5, streamOut, "no level here"),
	}})
	for _, r := range []struct{ level, want string }{
		{"warn", `[ERROR x WARN y {"level":"warn","msg":"j"}]`},
		{"trace", `[ERROR x WARN y INFO z {"level":"warn","msg":"j"}]`},
	} {
		var out logsOut
		f.call(t, "get_container_logs", map[string]any{"container": "web", "level": r.level}).ok(t, r.level, &out)
		if got := fmt.Sprint(messages(out.Lines)); got != r.want {
			t.Errorf("level %s: %s; want %s", r.level, got, r.want)
		}
	}
}

// A1 — lines out of range is invalid_arguments with the fixed text, before any agent call, the
// lookup's list included (AC2; §6.3).
func TestGetContainerLogsLinesRefused(t *testing.T) {
	f := logsServer(t, nil)
	for _, lines := range []int{5001, -1} {
		res := f.call(t, "get_container_logs", map[string]any{"container": "web", "lines": lines})
		if res.text != "invalid_arguments: lines must be 1 to 5000" || !res.isError {
			t.Errorf("lines %d: %s; want the invalid_arguments lines error", lines, res.raw)
		}
		if calls := f.agent.take(); len(calls) != 0 {
			t.Errorf("lines %d: agent calls %v; want none", lines, calls)
		}
	}
}

// A2 — the level argument is the strict inverse of String(): an alias the grammar reads on lines
// is refused as an argument (AC4; D11).
func TestSearchLevelRefused(t *testing.T) {
	f := logsServer(t, nil)
	f.call(t, "search_container_logs", map[string]any{"container": "web", "query": "x", "level": "warning"}).
		refused(t, "level warning", codeInvalidArguments)
	if calls := f.agent.take(); len(calls) != 0 {
		t.Errorf("agent calls %v; want none", calls)
	}
}

// S1 — case rules: Unicode folding by default, exact with case_sensitive; the match is made on
// the stripped line, before the 2 KiB cut, and a match past the cut comes back cut (AC4; D12, D13).
// T13 of L1-M9-B27 (AC2; D9): the fold is the store's (?i) simple folding, so ſyſtem finds SYSTEM.
func TestSearchCaseRules(t *testing.T) {
	long := strings.Repeat("x", 2500) + "disk full" + strings.Repeat("y", 491)
	f := logsServer(t, &messagingv1.TailLogsResponse{Entries: []*messagingv1.TailEntry{
		entry(1, streamOut, "Disk FULL on /var"), entry(2, streamOut, "disk full"),
		entry(3, streamOut, "\x1b[31mdisk \x1b[0mfull"), entry(4, streamOut, "ÉCHEC total"), entry(5, streamOut, long),
		entry(6, streamOut, "SYSTEM up"),
	}})
	search := func(args map[string]any) searchOut {
		t.Helper()
		args["container"] = "web"
		var out searchOut
		f.call(t, "search_container_logs", args).ok(t, fmt.Sprint(args), &out)
		return out
	}
	out := search(map[string]any{"query": "disk full"})
	if got := messages(out.Matches); len(got) != 4 || got[0] != "Disk FULL on /var" || got[2] != "disk full" ||
		len(got[3]) != maxLineBytes || !out.Matches[3].Truncated {
		t.Errorf("disk full: %.80q; want 4 matches, the stripped one joined, the long one cut to 2048 and truncated", got)
	}
	if got := messages(search(map[string]any{"query": "échec"}).Matches); fmt.Sprint(got) != "[ÉCHEC total]" {
		t.Errorf("échec: %q; want [ÉCHEC total]", got)
	}
	if got := messages(search(map[string]any{"query": "ſyſtem"}).Matches); fmt.Sprint(got) != "[SYSTEM up]" {
		t.Errorf("ſyſtem: %q; want [SYSTEM up], as the store's (?i) folds it", got)
	}
	if got := search(map[string]any{"query": "disk full", "case_sensitive": true}).Matches; len(got) != 3 || got[0].Message != "disk full" {
		t.Errorf("case_sensitive: %.80q; want 3 matches without Disk FULL", messages(got))
	}
}

// S2 — search reads 5,000 lines and keeps the newest limit matches, oldest first; at limit 500 the
// cap keeps the newest contiguous run within 64 KiB and counts the rest (AC3, AC4; D6, D7).
func TestSearchLimitAndCap(t *testing.T) {
	resp := &messagingv1.TailLogsResponse{}
	for i := range 700 {
		resp.Entries = append(resp.Entries, entry(int64(i)*int64(time.Millisecond), streamOut,
			fmt.Sprintf("match %04d ", i)+strings.Repeat("x", 1000)))
	}
	f := logsServer(t, resp)
	var out searchOut
	f.call(t, "search_container_logs", map[string]any{"container": "web", "query": "MATCH"}).ok(t, "default limit", &out)
	if len(out.Matches) != 50 || out.Omitted != 650 || !strings.HasPrefix(out.Matches[0].Message, "match 0650 ") ||
		!strings.HasPrefix(out.Matches[49].Message, "match 0699 ") {
		t.Errorf("default limit: %d matches, omitted %d; want the newest 50 oldest first, 650", len(out.Matches), out.Omitted)
	}
	res := f.call(t, "search_container_logs", map[string]any{"container": "web", "query": "match", "limit": 500})
	var capped searchOut
	res.ok(t, "limit 500", &capped)
	k := len(capped.Matches)
	if len(res.structured) > maxReplyBytes || k == 0 || k >= 500 || capped.Omitted != 700-k ||
		!strings.HasPrefix(capped.Matches[0].Message, fmt.Sprintf("match %04d ", 700-k)) || !strings.HasPrefix(capped.Matches[k-1].Message, "match 0699 ") {
		t.Errorf("limit 500: %d bytes, %d matches, omitted %d; want ≤ %d, the newest contiguous run, the rest counted",
			len(res.structured), k, capped.Omitted, maxReplyBytes)
	}
	if got := fmt.Sprint(f.agent.fetched()); got != "[5000 5000]" {
		t.Errorf("fetched %s; want [5000 5000]", got)
	}
}

// S3 — query is 1 to 256 runes, not bytes (AC4; D12).
func TestSearchQueryLength(t *testing.T) {
	f := logsServer(t, nil)
	var out searchOut
	f.call(t, "search_container_logs", map[string]any{"container": "web", "query": strings.Repeat("é", 256)}).ok(t, "256 runes", &out)
	for _, q := range []string{strings.Repeat("é", 257), ""} {
		res := f.call(t, "search_container_logs", map[string]any{"container": "web", "query": q})
		if res.text != "invalid_arguments: query must be 1 to 256 characters" {
			t.Errorf("query of %d runes: %s; want the invalid_arguments query error", len([]rune(q)), res.raw)
		}
	}
}
