package skeleton

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// L1-M8-X16's comparator (spec §6.1): a container's `docker logs --timestamps` against its rows in
// the log store, by the store key (_time in ns, log_stream, ord; D-149). Untagged, so `go test ./...`
// proves it fires before the destructive drill (archive_drill_integration_test.go) relies on it.

type x16Key struct {
	T      int64  // _time as Unix ns; never compared as a string (§7 F4)
	Stream string // "stdout" | "stderr"
	Ord    uint64 // ordinal*1000 + sub (D-149); an expected line has sub 0
}

func (k x16Key) String() string { return fmt.Sprintf("%d/%s/%013d", k.T, k.Stream, k.Ord) }

type x16Line struct {
	Key    x16Key
	Msg    string
	GapRow bool // a store row with kind=gap
}

type x16Diff struct {
	Expected, Rows, Gaps, Dups, Extras, Mismatched, GapRows int
	First                                                   []string // ≤ 5 example keys per class (keys only, never Msg)
}

// Clean is the drill's verdict for one (host, container).
func (d x16Diff) Clean() bool { return d.Gaps+d.Dups+d.Extras+d.Mismatched+d.GapRows == 0 }

func (d x16Diff) String() string {
	return fmt.Sprintf("expected=%d rows=%d gaps=%d dups=%d extras=%d mismatched=%d gap_rows=%d first=%v",
		d.Expected, d.Rows, d.Gaps, d.Dups, d.Extras, d.Mismatched, d.GapRows, d.First)
}

const x16OrdDigits = 13 // logstore's ord width (apps/backend/internal/logstore/key.go)

// x16FromDockerLogs parses one stream of `docker logs --timestamps`: every line is
// "<RFC3339Nano> <msg>\n". The ordinal counts the earlier lines of this stream with the same
// timestamp (D-147), as the agent's keyer does. A line without a timestamp is an error, never a drop.
func x16FromDockerLogs(stream string, out []byte) ([]x16Line, error) {
	if stream != "stdout" && stream != "stderr" {
		return nil, fmt.Errorf("stream %q", stream)
	}
	var lines []x16Line
	seen := map[int64]uint64{}
	for n := 1; len(out) > 0; n++ {
		i := bytes.IndexByte(out, '\n')
		if i < 0 {
			return nil, fmt.Errorf("%s line %d: no terminating newline", stream, n)
		}
		line := string(out[:i])
		out = out[i+1:]
		ts, msg, ok := strings.Cut(line, " ")
		t, err := time.Parse(time.RFC3339Nano, ts)
		if !ok || err != nil {
			return nil, fmt.Errorf("%s line %d: no RFC3339Nano timestamp prefix", stream, n)
		}
		ns := t.UnixNano()
		lines = append(lines, x16Line{Key: x16Key{T: ns, Stream: stream, Ord: seen[ns] * 1000}, Msg: msg})
		seen[ns]++
	}
	return lines, nil
}

// x16FromStore parses the store's JSON lines (`| fields _time, log_stream, ord, _msg, kind`). The
// fields pipe leaves an empty field out, so kind is optional; every other field is required.
func x16FromStore(jsonl []byte) ([]x16Line, error) {
	var lines []x16Line
	sc := bufio.NewScanner(bytes.NewReader(jsonl))
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for n := 1; sc.Scan(); n++ {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		var row map[string]*string
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			return nil, fmt.Errorf("store row %d: not a JSON object of strings", n)
		}
		for _, f := range []string{"_time", "log_stream", "ord", "_msg"} {
			if row[f] == nil {
				return nil, fmt.Errorf("store row %d: no %s", n, f)
			}
		}
		t, err := time.Parse(time.RFC3339Nano, *row["_time"])
		if err != nil {
			return nil, fmt.Errorf("store row %d: _time is not RFC3339Nano", n)
		}
		stream := *row["log_stream"]
		if stream != "stdout" && stream != "stderr" {
			return nil, fmt.Errorf("store row %d: log_stream %.16q", n, stream)
		}
		ordText := *row["ord"]
		ord, err := strconv.ParseUint(ordText, 10, 64)
		if err != nil || len(ordText) != x16OrdDigits {
			return nil, fmt.Errorf("store row %d: ord is not %d digits", n, x16OrdDigits)
		}
		kind := ""
		if row["kind"] != nil {
			kind = *row["kind"]
		}
		if kind != "" && kind != "gap" {
			return nil, fmt.Errorf("store row %d: kind %.16q", n, kind)
		}
		lines = append(lines, x16Line{Key: x16Key{T: t.UnixNano(), Stream: stream, Ord: ord}, Msg: *row["_msg"], GapRow: kind == "gap"})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("store rows: %w", err)
	}
	return lines, nil
}

// x16Compare compares the multisets of keys: a missing copy is a gap, a further copy a duplicate,
// an unexpected key an extra, the same key with another message a mismatch; gap rows count apart.
func x16Compare(want, got []x16Line) x16Diff {
	d := x16Diff{Expected: len(want), Rows: len(got)}
	shown := map[string]int{}
	note := func(class string, k x16Key) {
		if shown[class] < 5 {
			shown[class]++
			d.First = append(d.First, class+":"+k.String())
		}
	}
	wantN, wantMsg := map[x16Key]int{}, map[x16Key]string{}
	for _, l := range want {
		wantN[l.Key]++
		wantMsg[l.Key] = l.Msg
	}
	gotN, mismatched := map[x16Key]int{}, map[x16Key]bool{}
	for _, l := range got {
		switch {
		case l.GapRow:
			d.GapRows++
			note("gap_row", l.Key)
		case wantN[l.Key] == 0:
			d.Extras++
			note("extra", l.Key)
		default:
			gotN[l.Key]++
			if l.Msg != wantMsg[l.Key] && !mismatched[l.Key] {
				mismatched[l.Key] = true
				d.Mismatched++
				note("mismatched", l.Key)
			}
		}
	}
	for _, l := range want {
		if _, done := wantN[l.Key]; !done {
			continue
		}
		w, g := wantN[l.Key], gotN[l.Key]
		delete(wantN, l.Key)
		if g < w {
			d.Gaps += w - g
			note("gap", l.Key)
		}
		if g > w {
			d.Dups += g - w
			note("dup", l.Key)
		}
	}
	return d
}

// x16MetricSum sums a family of a Prometheus text exposition over its label sets; (0, false)
// when the family is absent.
func x16MetricSum(expo []byte, name string) (float64, bool) {
	sum, found := 0.0, false
	for _, line := range strings.Split(string(expo), "\n") {
		rest, ok := strings.CutPrefix(strings.TrimSpace(line), name)
		if !ok || rest == "" || (rest[0] != '{' && rest[0] != ' ') {
			continue
		}
		fields := strings.Fields(rest[strings.LastIndexByte(rest, '}')+1:])
		if len(fields) == 0 {
			continue
		}
		if v, err := strconv.ParseFloat(fields[0], 64); err == nil {
			sum, found = sum+v, true
		}
	}
	return sum, found
}

// x16Archiver is one read of the archiver's /metrics the drill gates and records (§6.5).
type x16Archiver struct {
	Rejected, Expired, DuplicatesDropped, StoreErrors, LinesWritten float64
}

var errX16NoLinesWritten = errors.New("archive_lines_written_total is absent: not the archiver's exposition")

// x16ArchiverRead reads the gate's counters. Absent rejected and expired families are 0 (they may
// be absent at 0, §7 F10), but archive_lines_written_total is required, so a misparse is an error
// and never a vacuous pass.
func x16ArchiverRead(expo []byte) (x16Archiver, error) {
	var a x16Archiver
	var ok bool
	if a.LinesWritten, ok = x16MetricSum(expo, "archive_lines_written_total"); !ok {
		return a, errX16NoLinesWritten
	}
	a.Rejected, _ = x16MetricSum(expo, "archive_rejected_total")
	a.Expired, _ = x16MetricSum(expo, "archive_expired_unarchived_total")
	a.DuplicatesDropped, _ = x16MetricSum(expo, "archive_duplicates_dropped_total")
	a.StoreErrors, _ = x16MetricSum(expo, "archive_store_errors_total")
	return a, nil
}

// T1a–f (AC3): the comparator fires on each class, keys ordinals per stream, compares _time in ns,
// and refuses malformed input.
func TestX16Compare(t *testing.T) {
	const ts = "2026-11-20T10:00:00.500000000Z"
	docker := func(t *testing.T) []x16Line {
		t.Helper()
		out, err := x16FromDockerLogs("stdout", []byte(ts+" n o 1\n"+ts+" n o 2\n"))
		if err != nil {
			t.Fatal(err)
		}
		errLines, err := x16FromDockerLogs("stderr", []byte(ts+" n e 2\n"))
		if err != nil {
			t.Fatal(err)
		}
		return append(out, errLines...)
	}
	row := func(stream, ord, msg, kind string) string {
		r := fmt.Sprintf(`{"_time":"2026-11-20T10:00:00.5Z","log_stream":%q,"ord":%q,"_msg":%q`, stream, ord, msg)
		if kind != "" {
			r += fmt.Sprintf(`,"kind":%q`, kind)
		}
		return r + "}\n"
	}
	clean := row("stdout", "0000000000000", "n o 1", "") + row("stdout", "0000000001000", "n o 2", "") +
		row("stderr", "0000000000000", "n e 2", "")
	cases := []struct {
		name  string
		store string
		want  x16Diff
	}{
		{"a clean", clean, x16Diff{Expected: 3, Rows: 3}},
		{"b gap", row("stdout", "0000000000000", "n o 1", "") + row("stderr", "0000000000000", "n e 2", ""),
			x16Diff{Expected: 3, Rows: 2, Gaps: 1}},
		{"c duplicate", clean + row("stdout", "0000000001000", "n o 2", ""), x16Diff{Expected: 3, Rows: 4, Dups: 1}},
		{"d extra and gap row", clean + row("stdout", "0000000002000", "n o 3", "") +
			row("stdout", "4294967295000", "archive gap", "gap"), x16Diff{Expected: 3, Rows: 5, Extras: 1, GapRows: 1}},
		{"e mismatch", row("stdout", "0000000000000", "n o 1", "") + row("stdout", "0000000001000", "n o X", "") +
			row("stderr", "0000000000000", "n e 2", ""), x16Diff{Expected: 3, Rows: 3, Mismatched: 1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := x16FromStore([]byte(c.store))
			if err != nil {
				t.Fatal(err)
			}
			d := x16Compare(docker(t), got)
			first := d.First // one example key per finding here, never a message
			d.First = nil
			if !reflect.DeepEqual(d, c.want) || len(first) != d.Gaps+d.Dups+d.Extras+d.Mismatched+d.GapRows {
				t.Errorf("x16Compare = %+v (first %v), want %+v", d, first, c.want)
			}
			if d.Clean() != (c.name == "a clean") {
				t.Errorf("Clean() = %v for %s", d.Clean(), c.name)
			}
		})
	}
	t.Run("f malformed", func(t *testing.T) {
		if _, err := x16FromDockerLogs("stdout", []byte(ts+" n o 1\nno prefix here\n")); err == nil {
			t.Error("a docker line without a timestamp parsed; want an error")
		}
		if _, err := x16FromStore([]byte(row("stdout", "000000000000", "n o 1", ""))); err == nil {
			t.Error("a 12-digit ord parsed; want an error")
		}
	})
}

// T2 (AC2): the archiver gate sums a family's label sets, reads an absent family as (0, false),
// and errors when archive_lines_written_total is absent.
func TestX16MetricSum(t *testing.T) {
	expo := []byte("# TYPE archive_rejected_total counter\n" +
		`archive_rejected_total{host_id="host_01",reason="host_mismatch"} 2` + "\n" +
		`archive_rejected_total{host_id="host_02",reason="decode"} 3` + "\n" +
		`archive_rejected_total_extra 100` + "\n" +
		`archive_lines_written_total{host_id="host_01"} 7` + "\n")
	if v, ok := x16MetricSum(expo, "archive_rejected_total"); !ok || v != 5 {
		t.Errorf("rejected = (%v, %v), want (5, true)", v, ok)
	}
	if v, ok := x16MetricSum(expo, "archive_expired_unarchived_total"); ok || v != 0 {
		t.Errorf("absent expired = (%v, %v), want (0, false)", v, ok)
	}
	if a, err := x16ArchiverRead(expo); err != nil || a.Rejected != 5 || a.Expired != 0 || a.LinesWritten != 7 {
		t.Errorf("x16ArchiverRead = %+v, %v; want rejected 5, expired 0, lines 7", a, err)
	}
	if _, err := x16ArchiverRead([]byte(`archive_rejected_total{host_id="host_01"} 0` + "\n")); !errors.Is(err, errX16NoLinesWritten) {
		t.Errorf("x16ArchiverRead without lines written: %v, want errX16NoLinesWritten", err)
	}
}
