package mcp

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

const (
	streamOut = messagingv1.LogEntry_STREAM_STDOUT
	streamErr = messagingv1.LogEntry_STREAM_STDERR
)

// entry is one tail line stamped ns after t0; ns < 0 means Docker gave no stamp.
func entry(ns int64, s messagingv1.LogEntry_Stream, data string) *messagingv1.TailEntry {
	e := &messagingv1.TailEntry{Stream: s, Data: []byte(data)}
	if ns >= 0 {
		e.TimestampUnixNano = t0.UnixNano() + ns
	}
	return e
}

// R1 — SGR, an OSC title ended by BEL, an OSC 8 hyperlink ended by ESC \ and ESC 7 leave only the
// text; a line with no ESC comes back as it was (AC2; D21).
func TestStripANSI(t *testing.T) {
	in := "\x1b[1;31mred\x1b[0m \x1b]0;title\x07plain \x1b]8;;https://example.test/\x1b\\link\x1b]8;;\x1b\\ \x1b7saved"
	if got := stripANSI(in); got != "red plain link saved" {
		t.Errorf("stripANSI(%q) = %q; want %q", in, got, "red plain link saved")
	}
	plain := "no escape\there\r é"
	if got := stripANSI(plain); got != plain {
		t.Errorf("stripANSI(%q) = %q; want it unchanged", plain, got)
	}
}

// R2 — a malformed sequence ends at the first byte outside its grammar, which is kept and never
// split; unterminated ones are dropped to the end; the output stays valid UTF-8 (AC2; D21).
func TestStripANSIMalformed(t *testing.T) {
	for _, r := range []struct{ in, want string }{
		{"a\x1b[12é b", "aé b"},
		{"tail\x1b", "tail"},
		{"x\x1b]0;never ended é", "x"},
		{"y\x1b[", "y"},
	} {
		if got := stripANSI(r.in); got != r.want || !utf8.ValidString(got) {
			t.Errorf("stripANSI(%q) = %q (valid UTF-8 %v); want %q", r.in, got, utf8.ValidString(got), r.want)
		}
	}
}

// R3 — the 2 KiB cut lands on a rune start, and a line of exactly 2,048 bytes is not cut (AC2; D20).
func TestCutLine(t *testing.T) {
	got, cut := cutLine(strings.Repeat("a", 2047) + "é")
	if len(got) != 2047 || !cut || !utf8.ValidString(got) {
		t.Errorf("2047 bytes + é: %d bytes, cut %v, valid %v; want 2047, true, true", len(got), cut, utf8.ValidString(got))
	}
	exact := strings.Repeat("b", 2048)
	if got, cut := cutLine(exact); got != exact || cut {
		t.Errorf("exactly 2048 bytes: %d bytes, cut %v; want unchanged, false", len(got), cut)
	}
}

// fitOf runs the unfiltered pipeline over resp into a logs reply, as getContainerLogs does.
func fitOf(t *testing.T, resp *messagingv1.TailLogsResponse, want int) (logsOut, []byte) {
	t.Helper()
	n := len(resp.GetEntries())
	out := logsOut{HostID: "h1", ContainerID: hexID("ab", 'a'), ContainerName: "web", Lines: []lineView{},
		Omitted: n, Scanned: n, Unsearched: []unsearchedHost{}}
	envelope, err := envelopeSize(out)
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	out.Lines, out.Omitted, _ = readTail(resp, tailFilter{}, want, envelope) // runFit newest first (spec L1-M9-B27 §10)
	b, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return out, b
}

func TestFitNewest(t *testing.T) {
	// R4 — lines whose JSON grows under HTML escaping: the reply is within 64 KiB as the SDK
	// measures it, the kept lines are the newest contiguous run, oldest first, every other line is
	// counted, and the next older line would not have fitted (AC3; D6, D7).
	t.Run("over_the_cap", func(t *testing.T) {
		resp := &messagingv1.TailLogsResponse{}
		for i := range 200 {
			resp.Entries = append(resp.Entries, entry(int64(i)*int64(time.Second), streamOut,
				fmt.Sprintf("%03d ", i)+strings.Repeat("<&>\t", 200+(i*37)%100)))
		}
		out, b := fitOf(t, resp, 200)
		k := len(out.Lines)
		if len(b) > maxReplyBytes || k == 0 || k+out.Omitted != 200 {
			t.Fatalf("size %d, kept %d, omitted %d; want ≤ %d and kept + omitted = 200", len(b), k, out.Omitted, maxReplyBytes)
		}
		for i, l := range out.Lines {
			if want := string(resp.Entries[200-k+i].Data); l.Message != want {
				t.Fatalf("line %d is %.8q; want entry %d, the newest run oldest first", i, l.Message, 200-k+i)
			}
		}
		older := resp.Entries[200-k-1]
		next, _ := json.Marshal(lineView{Timestamp: "2026-10-31T12:00:00Z", Stream: "stdout", Message: string(older.Data)})
		if len(b) <= maxReplyBytes-(len(next)+16) {
			t.Errorf("size %d with the next older line %d bytes; want a tight fit", len(b), len(next))
		}
	})

	// R5 — under the cap every line is kept, in order, and nothing is omitted (AC3).
	t.Run("under_the_cap", func(t *testing.T) {
		resp := &messagingv1.TailLogsResponse{}
		for i := range 10 {
			resp.Entries = append(resp.Entries, entry(int64(i), streamOut, fmt.Sprintf("line %d", i)))
		}
		out, _ := fitOf(t, resp, 100)
		if len(out.Lines) != 10 || out.Omitted != 0 || out.Lines[0].Message != "line 0" || out.Lines[9].Message != "line 9" {
			t.Errorf("lines %+v, omitted %d; want all 10 in order, 0 omitted", out.Lines, out.Omitted)
		}
	})
}
