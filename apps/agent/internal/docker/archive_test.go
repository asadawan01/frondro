package docker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/moby/moby/api/types/container"
	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// The archive reads' tests (spec L1-M8-A06 §10, T1–T15). The resume cases run every read through
// the daemon's since gate over one message script, so "exactly the lines after the cursor" is
// checked against what a real daemon would send, not against what the reader was handed.

const (
	rfc3339NanoFixed = "2006-01-02T15:04:05.000000000Z07:00" // the daemon's prefix layout
	partialBytes     = 16 << 10                              // moby's copier buffer (spec §7 F3)
)

var archiveBase = time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC).UnixNano()

// at is archiveBase plus us microseconds.
func at(us int64) int64 { return archiveBase + us*int64(time.Microsecond) }

// archiveMsg is one daemon log message: a whole line ending "\n", or one partial of a line. The
// partials of one line share nanos, as moby's copier stamps them (spec §7 F3, G4).
type archiveMsg struct {
	std     byte
	nanos   int64
	payload string
}

// gated is the daemon's since gate (spec §7 F4): skip while a message is stamped before since,
// then deliver everything after, once.
func gated(msgs []archiveMsg, since int64) []archiveMsg {
	for i, m := range msgs {
		if m.nanos >= since {
			return msgs[i:]
		}
	}
	return nil
}

func prefixed(m archiveMsg) string {
	return time.Unix(0, m.nanos).UTC().Format(rfc3339NanoFixed) + " " + m.payload
}

// encodeFrames writes one multiplexed frame per message; encodeRaw concatenates them, as a TTY does.
func encodeFrames(msgs []archiveMsg) []byte {
	var b []byte
	for _, m := range msgs {
		b = append(b, frame(m.std, prefixed(m))...)
	}
	return b
}

func encodeRaw(msgs []archiveMsg) []byte {
	var b []byte
	for _, m := range msgs {
		b = append(b, prefixed(m)...)
	}
	return b
}

// partials sends line as 16 KiB messages sharing nanos, the way the daemon sends a long line.
func partials(std byte, nanos int64, line string) []archiveMsg {
	var out []archiveMsg
	for off := 0; off < len(line); off += partialBytes {
		out = append(out, archiveMsg{std, nanos, line[off:min(off+partialBytes, len(line))]})
	}
	return out
}

// pattern is n bytes with no terminator in them, varied so a misplaced piece cannot rejoin.
func pattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'a' + byte(i%26)
	}
	return b
}

// scripted is a Fake whose archive body is msgs passed through gated; it records what it was asked.
// oneByte serves the body one byte per Read, so every prefix straddles a read (spec L1-M9-A09 D7).
type scripted struct {
	fake    *Fake
	since   int64
	follow  bool
	calls   int
	oneByte bool
}

func newScripted(msgs []archiveMsg, tty bool) *scripted {
	sc := &scripted{}
	encode := encodeFrames
	if tty {
		encode = encodeRaw
	}
	sc.fake = &Fake{LogTTY: tty, ArchiveMeta: map[string]*messagingv1.ArchiveContainer{logID: {Name: "logger"}},
		ArchiveSource: func(since int64, follow bool) io.ReadCloser {
			sc.since, sc.follow, sc.calls = since, follow, sc.calls+1
			var body io.Reader = bytes.NewReader(encode(gated(msgs, since)))
			if sc.oneByte {
				body = iotest.OneByteReader(body)
			}
			return io.NopCloser(body)
		}}
	return sc
}

// chunkings names the two body chunkings every TTY boundary case runs under (spec L1-M9-A09 D7).
var chunkings = []struct {
	name    string
	oneByte bool
}{{"whole", false}, {"one_byte", true}}

type byStream [2][]*messagingv1.ArchiveLogEntry // stdout, stderr

// read drains one archive read of sc from opts' cursors and returns its entries and counts.
func (sc *scripted) read(t *testing.T, opts ArchiveReadOptions) (byStream, ArchiveCounts) {
	t.Helper()
	opts.ContainerID = logID
	s, err := sc.fake.DrainArchiveLogs(context.Background(), opts)
	if err != nil {
		t.Fatalf("DrainArchiveLogs: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	got := collectArchive(t, s)
	if err := s.Err(); err != nil {
		t.Fatalf("Err() = %v after a drain, want nil", err)
	}
	checkKeysIncrease(t, got)
	return got, s.Counts()
}

// collectArchive reads s until Entries() closes, then waits for Done().
func collectArchive(t *testing.T, s *ArchiveStream) byStream {
	t.Helper()
	var out byStream
	deadline := time.After(streamDeadline)
	for {
		select {
		case e, ok := <-s.Entries():
			if !ok {
				select {
				case <-s.Done():
				case <-deadline:
					t.Fatal("Done() still open after Entries() closed")
				}
				return out
			}
			i := pendingIndex(e.GetStream())
			out[i] = append(out[i], e)
		case <-deadline:
			t.Fatalf("Entries() still open after %v", streamDeadline)
			return out
		}
	}
}

// checkKeysIncrease asserts archive.proto :27: within each stream, keys strictly increase.
func checkKeysIncrease(t *testing.T, got byStream) {
	t.Helper()
	for _, es := range got {
		for i := 1; i < len(es); i++ {
			a, b := es[i-1], es[i]
			if a.GetTimestampUnixNano() > b.GetTimestampUnixNano() ||
				(a.GetTimestampUnixNano() == b.GetTimestampUnixNano() && a.GetOrdinal() >= b.GetOrdinal()) {
				t.Errorf("keys do not strictly increase: %v then %v", summary(es[i-1:i]), summary(es[i:i+1]))
			}
		}
	}
}

// summary renders entries as data@µs.ordinal, long data as its length and a split piece with /s.
func summary(es []*messagingv1.ArchiveLogEntry) []string {
	out := make([]string, 0, len(es))
	for _, e := range es {
		text := string(e.GetData())
		if len(text) > 32 {
			text = fmt.Sprintf("<%dB>", len(text))
		}
		if e.GetSplit() {
			text += "/s"
		}
		out = append(out, fmt.Sprintf("%s@%d.%d", text, (e.GetTimestampUnixNano()-archiveBase)/int64(time.Microsecond), e.GetOrdinal()))
	}
	return out
}

func sameEntries(got, want []*messagingv1.ArchiveLogEntry) bool {
	return slices.EqualFunc(got, want, func(a, b *messagingv1.ArchiveLogEntry) bool { return proto.Equal(a, b) })
}

func cursorOf(e *messagingv1.ArchiveLogEntry) *messagingv1.ArchiveState_Cursor {
	return &messagingv1.ArchiveState_Cursor{TimestampUnixNano: e.GetTimestampUnixNano(), Ordinal: e.GetOrdinal()}
}

// framesScript is T1's frames log: interleaved streams, a stderr line stamped before the stdout
// line ahead of it, an empty line, a 3-line tie group, and a line of 2 cuts + 100 B in partials
// inside a tie group, with a stderr line between two of its partials.
func framesScript() ([]archiveMsg, []byte) {
	long := pattern(2*MaxArchivePieceBytes + 100)
	msgs := []archiveMsg{
		{stdOut, at(0), "boot\n"},
		{stdErr, at(1), "err-boot\n"},
		{stdOut, at(10), "\n"},
		{stdOut, at(20), "after\n"},
		{stdErr, at(17), "err-early\n"},
		{stdOut, at(30), "tie-a\n"},
		{stdOut, at(30), "tie-b\n"},
		{stdErr, at(30), "err-tie\n"},
		{stdOut, at(30), "tie-c\n"},
		{stdOut, at(40), "pre-split\n"},
	}
	parts := partials(stdOut, at(40), string(long)+"\n")
	msgs = append(msgs, parts[0], archiveMsg{stdErr, at(40), "err-mid-split\n"})
	msgs = append(msgs, parts[1:]...)
	msgs = append(msgs,
		archiveMsg{stdOut, at(40), "post-split\n"},
		archiveMsg{stdErr, at(50), "err-last\n"},
		archiveMsg{stdOut, at(60), "last\n"},
	)
	return msgs, long
}

func TestArchiveResume(t *testing.T) {
	// T1 — AC1-AC3: a read resumed from every pair of per-stream cursors yields exactly the
	// reference's lines after them, the daemon is asked for the D8 since, and keys repeat exactly.
	t.Run("resume/frames", func(t *testing.T) {
		msgs, long := framesScript()
		sc := newScripted(msgs, false)
		ref, counts := sc.read(t, ArchiveReadOptions{})
		wantOut := []string{"boot@0.0", "@10.0", "after@20.0", "tie-a@30.0", "tie-b@30.1", "tie-c@30.2", "pre-split@40.0",
			"<262144B>/s@40.1", "<262144B>/s@40.2", "<100B>/s@40.3", "post-split@40.4", "last@60.0"}
		wantErr := []string{"err-boot@1.0", "err-early@17.0", "err-tie@30.0", "err-mid-split@40.0", "err-last@50.0"}
		if !slices.Equal(summary(ref[0]), wantOut) || !slices.Equal(summary(ref[1]), wantErr) {
			t.Fatalf("reference read\nstdout %q\nstderr %q\nwant   %q\n       %q", summary(ref[0]), summary(ref[1]), wantOut, wantErr)
		}
		if counts != (ArchiveCounts{}) {
			t.Errorf("reference counts = %+v, want none", counts)
		}
		var joined []byte
		for _, e := range ref[0][7:10] {
			joined = append(joined, e.GetData()...)
		}
		if !bytes.Equal(joined, long) {
			t.Errorf("the split pieces rejoin to %d bytes, not the %d-byte line", len(joined), len(long))
		}
		if again, _ := sc.read(t, ArchiveReadOptions{}); !sameEntries(again[0], ref[0]) || !sameEntries(again[1], ref[1]) {
			t.Errorf("a second zero-cursor read differs: %q / %q", summary(again[0]), summary(again[1]))
		}

		for i := 0; i <= len(ref[0]); i++ {
			for j := 0; j <= len(ref[1]); j++ {
				var opts ArchiveReadOptions
				startOut, startErr := int64(0), int64(0)
				if i > 0 {
					opts.Stdout, startOut = cursorOf(ref[0][i-1]), ref[0][i-1].GetTimestampUnixNano()
				}
				if j > 0 {
					opts.Stderr, startErr = cursorOf(ref[1][j-1]), ref[1][j-1].GetTimestampUnixNano()
				}
				got, counts := sc.read(t, opts)
				if sc.since != min(startOut, startErr) {
					t.Errorf("cursors (%d, %d): the daemon was asked since %d, want %d", i, j, sc.since, min(startOut, startErr))
				}
				if !sameEntries(got[0], ref[0][i:]) || !sameEntries(got[1], ref[1][j:]) {
					t.Errorf("cursors (%d, %d):\nstdout %q\nwant   %q\nstderr %q\nwant   %q",
						i, j, summary(got[0]), summary(ref[0][i:]), summary(got[1]), summary(ref[1][j:]))
				}
				if counts.OutOfOrder != 0 {
					t.Errorf("cursors (%d, %d): OutOfOrder = %d, want 0: an inclusive-since overlap is not a fault", i, j, counts.OutOfOrder)
				}
			}
		}
	})

	// T2 — AC1-AC3, TTY: the same exactness over raw concatenated output, CRLF stripped. It once
	// kept every line under the daemon's 16 KiB partial (A06 D5, R1); since spec L1-M9-A09 T4
	// (AC2, AC3) a 20 KiB line in partials sits in the tie group and an unterminated fragment
	// precedes a later line, under both chunkings.
	t.Run("resume/tty", func(t *testing.T) {
		long := pattern(20 << 10)
		msgs := slices.Concat([]archiveMsg{{stdOut, at(0), "start\r\n"}, {stdOut, at(5), "tie-1\r\n"}},
			partials(stdOut, at(5), string(long)+"\r\n"),
			[]archiveMsg{{stdOut, at(5), "tie-3\r\n"}, {stdOut, at(8), "\r\n"}, {stdOut, at(10), "frag"}, {stdOut, at(12), "end\r\n"}})
		for _, ch := range chunkings {
			t.Run(ch.name, func(t *testing.T) {
				sc := newScripted(msgs, true)
				sc.oneByte = ch.oneByte
				ref, _ := sc.read(t, ArchiveReadOptions{})
				want := []string{"start@0.0", "tie-1@5.0", "<20480B>@5.1", "tie-3@5.2", "@8.0", "frag@10.0", "end@12.0"}
				if !slices.Equal(summary(ref[0]), want) || len(ref[1]) != 0 || !bytes.Equal(ref[0][2].GetData(), long) {
					t.Fatalf("TTY reference = %q / %q, want %q with the long line whole, and no stderr", summary(ref[0]), summary(ref[1]), want)
				}
				for i := 0; i <= len(ref[0]); i++ {
					var opts ArchiveReadOptions
					var wantSince int64
					if i > 0 {
						// A TTY container has no stderr cursor; the collector's Floor bounds only that
						// stream and must not move stdout's start.
						opts.Stdout, opts.Floor = cursorOf(ref[0][i-1]), ref[0][i-1].GetTimestampUnixNano()
						wantSince = opts.Floor
					}
					got, _ := sc.read(t, opts)
					if sc.since != wantSince || !sameEntries(got[0], ref[0][i:]) || len(got[1]) != 0 {
						t.Errorf("cursor %d: since %d (want %d), entries %q, want %q", i, sc.since, wantSince, summary(got[0]), summary(ref[0][i:]))
					}
					for _, e := range got[0] {
						if bytes.ContainsRune(e.GetData(), '\r') {
							t.Errorf("cursor %d: entry %q keeps a carriage return", i, e.GetData())
						}
					}
				}
			})
		}
	})

	// T3 — AC3, D8: with both cursors unset, Floor is the since and each stream starts at its
	// first line at or after it; a line the gate let through below Floor is Skipped.
	t.Run("floor/both_nil", func(t *testing.T) {
		msgs, _ := framesScript()
		sc := newScripted(msgs, false)
		floor := msgs[3].nanos
		got, counts := sc.read(t, ArchiveReadOptions{Floor: floor})
		wantOut := []string{"after@20.0", "tie-a@30.0", "tie-b@30.1", "tie-c@30.2", "pre-split@40.0",
			"<262144B>/s@40.1", "<262144B>/s@40.2", "<100B>/s@40.3", "post-split@40.4", "last@60.0"}
		wantErr := []string{"err-tie@30.0", "err-mid-split@40.0", "err-last@50.0"}
		if sc.since != floor || !slices.Equal(summary(got[0]), wantOut) || !slices.Equal(summary(got[1]), wantErr) {
			t.Errorf("since %d (want %d)\nstdout %q\nwant   %q\nstderr %q\nwant   %q", sc.since, floor,
				summary(got[0]), wantOut, summary(got[1]), wantErr)
		}
		if counts != (ArchiveCounts{Skipped: 1}) {
			t.Errorf("counts = %+v, want the one gated-through err-early line Skipped", counts)
		}
	})

	// T4 — AC3, D8: Floor bounds only the nil-cursor stream; the set stream, whose cursor is
	// older, keeps every line after it, and the since is that older cursor.
	t.Run("floor/one_stream_set", func(t *testing.T) {
		msgs, _ := framesScript()
		sc := newScripted(msgs, false)
		ref, _ := sc.read(t, ArchiveReadOptions{})
		got, counts := sc.read(t, ArchiveReadOptions{Stdout: cursorOf(ref[0][0]), Floor: at(30)})
		wantErr := []string{"err-tie@30.0", "err-mid-split@40.0", "err-last@50.0"}
		if sc.since != at(0) || !sameEntries(got[0], ref[0][1:]) || !slices.Equal(summary(got[1]), wantErr) {
			t.Errorf("since %d (want %d)\nstdout %q\nwant   %q\nstderr %q\nwant   %q", sc.since, at(0),
				summary(got[0]), summary(ref[0][1:]), summary(got[1]), wantErr)
		}
		if counts != (ArchiveCounts{Skipped: 3}) {
			t.Errorf("counts = %+v, want Skipped 3 (boot at the cursor, err-boot and err-early below Floor)", counts)
		}
	})

	// T6 — AC1, AC3, D6: a drain that ended on an unterminated line emits it as its own entry,
	// and after a restart a resumed read neither loses nor glues the next run's first line.
	t.Run("unterminated_then_restart", func(t *testing.T) {
		run1 := []archiveMsg{{stdOut, at(1), "first\n"}, {stdErr, at(1), "err\n"}, {stdOut, at(2), "done"}}
		run2 := []archiveMsg{{stdOut, at(10), "hello\n"}, {stdOut, at(11), "bye\n"}}
		drained, _ := newScripted(run1, false).read(t, ArchiveReadOptions{})
		if want := []string{"first@1.0", "done@2.0"}; !slices.Equal(summary(drained[0]), want) || len(drained[1]) != 1 {
			t.Fatalf("drain of run 1 = %q / %q, want %q and one stderr line", summary(drained[0]), summary(drained[1]), want)
		}
		both := newScripted(slices.Concat(run1, run2), false)
		got, _ := both.read(t, ArchiveReadOptions{Stdout: cursorOf(drained[0][1]), Stderr: cursorOf(drained[1][0])})
		if want := []string{"hello@10.0", "bye@11.0"}; !slices.Equal(summary(got[0]), want) || len(got[1]) != 0 {
			t.Errorf("resumed after the restart = %q / %q, want exactly %q", summary(got[0]), summary(got[1]), want)
		}
		ref, _ := both.read(t, ArchiveReadOptions{})
		if len(ref[0]) != 4 || !proto.Equal(ref[0][1], drained[0][1]) {
			t.Errorf("zero-cursor read over both runs = %q, want \"done\" keyed as the drain keyed it", summary(ref[0]))
		}
	})

	// T7 — AC3, D3: a clock step back is dropped and counted OutOfOrder, never emitted; a
	// resumed read re-observes it (spec R2) and counts its overlap as Skipped.
	t.Run("out_of_order", func(t *testing.T) {
		sc := newScripted([]archiveMsg{
			{stdOut, at(10), "t1\n"}, {stdOut, at(20), "t2\n"}, {stdOut, at(30), "t3\n"},
			{stdOut, at(25), "t2.5\n"}, {stdOut, at(27), "t2.7\n"}, {stdOut, at(40), "t4\n"},
		}, false)
		got, counts := sc.read(t, ArchiveReadOptions{})
		if want := []string{"t1@10.0", "t2@20.0", "t3@30.0", "t4@40.0"}; !slices.Equal(summary(got[0]), want) ||
			counts != (ArchiveCounts{OutOfOrder: 2}) {
			t.Errorf("first read = %q, %+v; want %q with OutOfOrder 2", summary(got[0]), counts, want)
		}
		resumed, counts := sc.read(t, ArchiveReadOptions{Stdout: cursorOf(got[0][0])})
		if want := []string{"t2@20.0", "t3@30.0", "t4@40.0"}; !slices.Equal(summary(resumed[0]), want) ||
			counts != (ArchiveCounts{Skipped: 1, OutOfOrder: 2}) {
			t.Errorf("resumed read = %q, %+v; want %q with Skipped 1, OutOfOrder 2", summary(resumed[0]), counts, want)
		}
	})
}

// T5 — AC2, D1, D4: the cut is lazy and every piece of a cut line is split. Exactly one cut is
// one entry; exactly three cuts are three pieces with no empty fourth; a CRLF just past a full
// buffer leaves no empty piece, and a bare '\r' past it opens the next piece.
func TestArchiveSplit(t *testing.T) {
	const cut = MaxArchivePieceBytes
	x, y, w, v, u := pattern(cut), pattern(3*cut), pattern(3*cut+5), pattern(2*cut), pattern(cut)
	msgs := []archiveMsg{{stdOut, at(1), string(x) + "\n"}}
	msgs = append(msgs, partials(stdOut, at(2), string(y)+"\n")...)
	msgs = append(msgs, archiveMsg{stdOut, at(2), "z\n"})
	msgs = append(msgs, partials(stdOut, at(3), string(w)+"\r\n")...)
	msgs = append(msgs, partials(stdOut, at(4), string(v)+"\r\n")...)
	msgs = append(msgs, archiveMsg{stdOut, at(5), string(u) + "\rmore\n"})
	got, _ := newScripted(msgs, false).read(t, ArchiveReadOptions{})

	entry := func(ts int64, ord uint32, data []byte, split bool) *messagingv1.ArchiveLogEntry {
		return &messagingv1.ArchiveLogEntry{TimestampUnixNano: ts, Stream: messagingv1.LogEntry_STREAM_STDOUT, Ordinal: ord, Data: data, Split: split}
	}
	want := []*messagingv1.ArchiveLogEntry{
		entry(at(1), 0, x, false),
		entry(at(2), 0, y[:cut], true), entry(at(2), 1, y[cut:2*cut], true), entry(at(2), 2, y[2*cut:], true),
		entry(at(2), 3, []byte("z"), false),
		entry(at(3), 0, w[:cut], true), entry(at(3), 1, w[cut:2*cut], true), entry(at(3), 2, w[2*cut:3*cut], true),
		entry(at(3), 3, w[3*cut:], true),
		entry(at(4), 0, v[:cut], true), entry(at(4), 1, v[cut:], true),
		entry(at(5), 0, u, true), entry(at(5), 1, []byte("\rmore"), true),
	}
	if !sameEntries(got[0], want) {
		t.Errorf("split entries\ngot  %q\nwant %q", summary(got[0]), summary(want))
	}
}

// Spec L1-M9-A09 T1–T3: Docker's prefix inside a TTY archive line. Every row runs whole and one
// byte per Read, and both must give exactly the row's entries (D7).
func TestArchiveTTYBoundaries(t *testing.T) {
	entry := func(ts int64, ord uint32, data string, split bool) *messagingv1.ArchiveLogEntry {
		return &messagingv1.ArchiveLogEntry{TimestampUnixNano: ts, Stream: messagingv1.LogEntry_STREAM_STDOUT, Ordinal: ord, Data: []byte(data), Split: split}
	}
	one := func(ts int64, data string) []*messagingv1.ArchiveLogEntry {
		return []*messagingv1.ArchiveLogEntry{entry(ts, 0, data, false)}
	}
	msg := func(ts int64, payload string) []archiveMsg { return []archiveMsg{{stdOut, ts, payload}} }
	a := strings.Repeat("a", 40<<10)
	const first, piece = MaxArchivePieceBytes - dockerPrefixBytes, MaxArchivePieceBytes // A06 G1
	long := string(pattern(2*MaxArchivePieceBytes + 100))
	near := strings.Repeat("2026-11-18T10:00:00.123456789Z", 2*MaxArchivePieceBytes/30+1)[:2*MaxArchivePieceBytes] // no space
	pieces := func(line string) []*messagingv1.ArchiveLogEntry {
		return []*messagingv1.ArchiveLogEntry{entry(at(2), 0, line[:first], true), entry(at(2), 1, line[first:first+piece], true),
			entry(at(2), 2, line[first+piece:], true)}
	}
	rows := []struct {
		name string
		msgs []archiveMsg
		want []*messagingv1.ArchiveLogEntry
	}{
		// T1a–d — AC2, D1, D3: shared-stamp partials rejoin as one line with no prefix text.
		{"continuation/20KiB", slices.Concat(msg(at(1), "before\r\n"), partials(stdOut, at(2), a[:20<<10]+"\r\n"), msg(at(3), "after\r\n")),
			[]*messagingv1.ArchiveLogEntry{entry(at(1), 0, "before", false), entry(at(2), 0, a[:20<<10], false), entry(at(3), 0, "after", false)}},
		{"continuation/40KiB", partials(stdOut, at(2), a+"\r\n"), one(at(2), a)},
		{"continuation/over_the_cut", partials(stdOut, at(2), long+"\r\n"), pieces(long)},
		{"continuation/cr_ends_partial", partials(stdOut, at(2), a[:16383]+"\r\n"), one(at(2), a[:16383])}, // G5
		// T3a–e — AC4, D2: a prefix-shaped string in the line's own text stays.
		{"text_kept/earlier_than_line", msg(at(0), "since 2026-11-18T09:59:59.000000000Z ok\r\n"), one(at(0), "since 2026-11-18T09:59:59.000000000Z ok")},
		{"text_kept/at_body_start", msg(at(0), "2026-11-18T10:00:01.000000000Z msg\r\n"), one(at(0), "2026-11-18T10:00:01.000000000Z msg")},
		{"text_kept/beyond_the_clock", msg(at(0), "x 2099-01-01T00:00:00.000000001Z y\r\n"), one(at(0), "x 2099-01-01T00:00:00.000000001Z y")},
		{"text_kept/near_misses",
			msg(at(0), "a 2026-11-18T10:00:01.123456Z b 2026-11-18T10:00:01.123456789Zc 2026-13-01T10:00:01.123456789Z d 2026-11-18T10:00:01.123456789 e\r\n"),
			one(at(0), "a 2026-11-18T10:00:01.123456Z b 2026-11-18T10:00:01.123456789Zc 2026-13-01T10:00:01.123456789Z d 2026-11-18T10:00:01.123456789 e")},
		{"text_kept/near_misses_over_the_cut", partials(stdOut, at(2), near+"\r\n"), pieces(near)}, // invariant 5: the hold is released
	}
	for _, r := range rows {
		for _, ch := range chunkings {
			t.Run(r.name+"/"+ch.name, func(t *testing.T) {
				sc := newScripted(r.msgs, true)
				sc.oneByte = ch.oneByte
				got, counts := sc.read(t, ArchiveReadOptions{})
				if !sameEntries(got[0], r.want) || len(got[1]) != 0 || counts != (ArchiveCounts{}) {
					t.Errorf("entries %q, counts %+v\nwant    %q and no drops", summary(got[0]), counts, summary(r.want))
				}
			})
		}
	}

	// T2a–b — AC3, D1: after an unterminated fragment, short or in partials, a later message starts
	// a new line, so a read resumed from the drain's cursor keeps the next run's first line.
	for _, r := range []struct {
		name string
		frag []archiveMsg
		data string
	}{
		{"short", msg(at(2), "done"), "done"},
		{"20KiB", partials(stdOut, at(2), a[:20<<10]), a[:20<<10]},
	} {
		for _, ch := range chunkings {
			t.Run("unterminated_then_restart/"+r.name+"/"+ch.name, func(t *testing.T) {
				run1 := slices.Concat(msg(at(1), "first\r\n"), r.frag)
				run2 := slices.Concat(msg(at(10), "run 2 first\r\n"), msg(at(11), "bye\r\n"))
				drain, both := newScripted(run1, true), newScripted(slices.Concat(run1, run2), true)
				drain.oneByte, both.oneByte = ch.oneByte, ch.oneByte
				drained, _ := drain.read(t, ArchiveReadOptions{})
				if len(drained[0]) != 2 || !proto.Equal(drained[0][1], entry(at(2), 0, r.data, false)) {
					t.Fatalf("drain of run 1 = %q, want first and the fragment whole at 2", summary(drained[0]))
				}
				frag := drained[0][1]
				got, counts := both.read(t, ArchiveReadOptions{Stdout: cursorOf(frag), Floor: frag.GetTimestampUnixNano()})
				if want := []string{"run 2 first@10.0", "bye@11.0"}; !slices.Equal(summary(got[0]), want) || counts != (ArchiveCounts{Skipped: 1}) {
					t.Errorf("resumed after the restart = %q, %+v; want exactly %q with the fragment Skipped", summary(got[0]), counts, want)
				}
				if ref, _ := both.read(t, ArchiveReadOptions{}); len(ref[0]) != 4 || !proto.Equal(ref[0][1], frag) {
					t.Errorf("zero-cursor read over both runs = %q, want the fragment keyed as the drain keyed it", summary(ref[0]))
				}
			})
		}
	}
}

func TestArchiveLifecycle(t *testing.T) {
	// T8 — AC5, D9: a drain asks for no follow and ends at the log's end with a nil Err.
	t.Run("drain_eof", func(t *testing.T) {
		sc := newScripted([]archiveMsg{{stdOut, at(1), "a\n"}, {stdErr, at(2), "b\n"}}, false)
		s, err := sc.fake.DrainArchiveLogs(context.Background(), ArchiveReadOptions{ContainerID: logID})
		if err != nil {
			t.Fatalf("DrainArchiveLogs: %v", err)
		}
		got := collectArchive(t, s)
		if sc.calls != 1 || sc.follow || len(got[0]) != 1 || len(got[1]) != 1 || s.Err() != nil {
			t.Errorf("drain: %d source calls, follow %v, entries %q / %q, Err %v; want one no-follow read of both lines ending nil",
				sc.calls, sc.follow, summary(got[0]), summary(got[1]), s.Err())
		}
	})

	// T9 — AC5: a follow read delivers what is written, and cancelling its ctx closes Entries()
	// then Done() with ErrStreamClosed, releasing the body.
	t.Run("follow_cancel", func(t *testing.T) {
		pr, pw := io.Pipe()
		var follow bool
		f := &Fake{ArchiveMeta: map[string]*messagingv1.ArchiveContainer{logID: nil},
			ArchiveSource: func(_ int64, fl bool) io.ReadCloser { follow = fl; return pr }}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s, err := f.OpenArchiveLogs(ctx, ArchiveReadOptions{ContainerID: logID})
		if err != nil {
			t.Fatalf("OpenArchiveLogs: %v", err)
		}
		go func() {
			_, _ = pw.Write(encodeFrames([]archiveMsg{{stdOut, at(1), "one\n"}, {stdErr, at(2), "two\n"}}))
		}()
		for _, want := range []string{"one", "two"} {
			select {
			case e := <-s.Entries():
				if string(e.GetData()) != want {
					t.Fatalf("entry %q, want %q", e.GetData(), want)
				}
			case <-time.After(streamDeadline):
				t.Fatalf("%q did not arrive", want)
			}
		}
		cancel()
		if rest := collectArchive(t, s); len(rest[0])+len(rest[1]) != 0 {
			t.Errorf("entries after cancel: %q / %q", summary(rest[0]), summary(rest[1]))
		}
		_, werr := pw.Write([]byte("x"))
		if !follow || !errors.Is(s.Err(), ErrStreamClosed) || !errors.Is(werr, io.ErrClosedPipe) || !errors.Is(s.Close(), ErrStreamClosed) {
			t.Errorf("follow %v, Err %v, writer %v, Close %v; want follow, ErrStreamClosed, a closed body, the same error again",
				follow, s.Err(), werr, s.Close())
		}
	})

	// T10 — AC5, invariant 5: a stalled consumer stalls the body read; nothing is dropped.
	t.Run("backpressure", func(t *testing.T) {
		pr, pw := io.Pipe()
		f := &Fake{ArchiveMeta: map[string]*messagingv1.ArchiveContainer{logID: {}},
			ArchiveSource: func(int64, bool) io.ReadCloser { return pr }}
		const lines = 256
		msgs := make([]archiveMsg, 0, lines)
		for i := range lines {
			msgs = append(msgs, archiveMsg{stdOut, at(int64(i)), fmt.Sprintf("%04d %s\n", i, strings.Repeat("x", 1000))})
		}
		body := encodeFrames(msgs)
		if len(body) < 4*readBufferBytes {
			t.Fatalf("body %d B is under 4 × the read buffer (G3)", len(body))
		}
		s, err := f.OpenArchiveLogs(context.Background(), ArchiveReadOptions{ContainerID: logID, Buffer: 1})
		if err != nil {
			t.Fatalf("OpenArchiveLogs: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		finished := make(chan struct{})
		go func() { _, _ = pw.Write(body); _ = pw.Close(); close(finished) }()
		first := <-s.Entries()
		select {
		case <-finished:
			t.Fatal("the writer finished while the consumer was stalled: the read did not block")
		case <-time.After(200 * time.Millisecond):
		}
		got := append([]*messagingv1.ArchiveLogEntry{first}, collectArchive(t, s)[0]...)
		if len(got) != lines {
			t.Fatalf("got %d entries, want all %d", len(got), lines)
		}
		for i, e := range got {
			if !strings.HasPrefix(string(e.GetData()), fmt.Sprintf("%04d ", i)) {
				t.Fatalf("entry %d is %.8q, want line %04d: out of order or missing", i, e.GetData(), i)
			}
		}
		select {
		case <-finished:
		case <-time.After(streamDeadline):
			t.Error("the writer never finished after the consumer resumed")
		}
	})
}

func TestArchiveClient(t *testing.T) {
	// T11 — AC4: every invalid option set fails with its sentinel before any daemon call, on the
	// Fake and the Client, for both reads.
	t.Run("validate", func(t *testing.T) {
		d := newFakeDaemon(t)
		c := openClient(t, d.host)
		calls := 0
		fake := &Fake{ArchiveMeta: map[string]*messagingv1.ArchiveContainer{logID: {}},
			ArchiveSource: func(int64, bool) io.ReadCloser { calls++; return io.NopCloser(bytes.NewReader(nil)) }}
		neg := &messagingv1.ArchiveState_Cursor{TimestampUnixNano: -1}
		rows := []struct {
			name string
			opts ArchiveReadOptions
			want error
		}{
			{"bad_id", ArchiveReadOptions{ContainerID: "logger"}, ErrInvalidContainerID},
			{"floor_negative", ArchiveReadOptions{ContainerID: logID, Floor: -1}, ErrInvalidLogOptions},
			{"stdout_cursor_negative", ArchiveReadOptions{ContainerID: logID, Stdout: neg}, ErrInvalidLogOptions},
			{"stderr_cursor_negative", ArchiveReadOptions{ContainerID: logID, Stderr: neg}, ErrInvalidLogOptions},
			{"buffer_negative", ArchiveReadOptions{ContainerID: logID, Buffer: -1}, ErrInvalidLogOptions},
			{"buffer_above_max", ArchiveReadOptions{ContainerID: logID, Buffer: MaxEmitBuffer + 1}, ErrInvalidLogOptions},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				before := len(d.requests())
				for _, eng := range []Engine{c, fake} {
					for _, open := range []func(context.Context, ArchiveReadOptions) (*ArchiveStream, error){eng.OpenArchiveLogs, eng.DrainArchiveLogs} {
						if s, err := open(context.Background(), r.opts); s != nil || !errors.Is(err, r.want) {
							t.Errorf("%T: got %v, %v; want nil and %v", eng, s, err, r.want)
						}
					}
				}
				if n := len(d.requests()) - before; n != 0 || calls != 0 {
					t.Errorf("%d daemon request(s) and %d source call(s) for rejected options", n, calls)
				}
			})
		}
	})

	// T12 — AC4: one inspect, then one follow request for both streams with timestamps and the
	// older cursor's since, never a tail or until; the Client and the Fake key the same bytes alike.
	t.Run("client/open", func(t *testing.T) {
		msgs, _ := framesScript()
		tB := at(1) // stderr's cursor, older than stdout's (tA = at(30))
		body := encodeFrames(gated(msgs, tB))
		opts := ArchiveReadOptions{ContainerID: logID,
			Stdout: &messagingv1.ArchiveState_Cursor{TimestampUnixNano: at(30), Ordinal: 2},
			Stderr: &messagingv1.ArchiveState_Cursor{TimestampUnixNano: tB}}
		d := newFakeDaemon(t)
		d.serveLogs(logScript{writes: writes(body)})
		s, err := openClient(t, d.host).OpenArchiveLogs(context.Background(), opts)
		if err != nil {
			t.Fatalf("OpenArchiveLogs: %v", err)
		}
		viaClient := collectArchive(t, s)

		var inspect, logs []int
		seen := d.requests()
		for i, r := range seen {
			switch {
			case strings.Contains(r, "/containers/"+logID+"/json?"):
				inspect = append(inspect, i)
			case strings.Contains(r, "/containers/"+logID+"/logs?"):
				logs = append(logs, i)
			}
		}
		if len(inspect) != 1 || len(logs) != 1 || inspect[0] > logs[0] {
			t.Fatalf("want one inspect then one logs request, got %q", seen)
		}
		wantQuery := fmt.Sprintf("?follow=1&since=%d.%09d&stderr=1&stdout=1&timestamps=1", tB/int64(time.Second), tB%int64(time.Second))
		if !strings.HasSuffix(seen[logs[0]], wantQuery) {
			t.Errorf("logs request %q, want the query %q", seen[logs[0]], wantQuery)
		}

		f := &Fake{ArchiveMeta: map[string]*messagingv1.ArchiveContainer{logID: {}},
			ArchiveSource: func(int64, bool) io.ReadCloser { return io.NopCloser(bytes.NewReader(body)) }}
		fs, err := f.OpenArchiveLogs(context.Background(), opts)
		if err != nil {
			t.Fatalf("Fake.OpenArchiveLogs: %v", err)
		}
		viaFake := collectArchive(t, fs)
		if len(viaClient[0]) == 0 || viaClient[0][0].GetOrdinal() != 0 || string(viaClient[0][0].GetData()) != "pre-split" ||
			!sameEntries(viaClient[0], viaFake[0]) || !sameEntries(viaClient[1], viaFake[1]) {
			t.Errorf("client %q / %q\nfake   %q / %q\nwant identical, stdout starting after tie-c",
				summary(viaClient[0]), summary(viaClient[1]), summary(viaFake[0]), summary(viaFake[1]))
		}
	})

	// T13 — AC4, G2: a drain from unset cursors sends neither follow nor since, and ends cleanly.
	t.Run("client/drain", func(t *testing.T) {
		d := newFakeDaemon(t)
		d.serveLogs(logScript{writes: writes(encodeFrames([]archiveMsg{{stdOut, at(1), "only\n"}}))})
		s, err := openClient(t, d.host).DrainArchiveLogs(context.Background(), ArchiveReadOptions{ContainerID: logID})
		if err != nil {
			t.Fatalf("DrainArchiveLogs: %v", err)
		}
		got := collectArchive(t, s)
		var logsReq string
		for _, r := range d.requests() {
			if strings.Contains(r, "/containers/"+logID+"/logs?") {
				logsReq = r
			}
		}
		if want := "?stderr=1&stdout=1&timestamps=1"; !strings.HasSuffix(logsReq, want) {
			t.Errorf("logs request %q, want the query %q", logsReq, want)
		}
		if len(got[0]) != 1 || s.Err() != nil {
			t.Errorf("drain = %q, Err %v; want the one line and nil", summary(got[0]), s.Err())
		}
	})

	// T14 — AC1, AC4, D12: the inspect fills ArchiveContainer, and the mapping's edges.
	t.Run("metadata", func(t *testing.T) {
		d := newFakeDaemon(t)
		s, err := openClient(t, d.host).DrainArchiveLogs(context.Background(), ArchiveReadOptions{ContainerID: logID})
		if err != nil {
			t.Fatalf("DrainArchiveLogs: %v", err)
		}
		collectArchive(t, s)
		want := &messagingv1.ArchiveContainer{Name: "logger", Image: "acme/logger:1.4", ComposeProject: "shop",
			ComposeService: "logger", ComposeNumber: 2, ComposeOneoff: true,
			CreatedUnixNano: time.Date(2026, 9, 16, 9, 0, 0, 5, time.UTC).UnixNano(),
			StartedUnixNano: time.Date(2026, 9, 16, 9, 0, 1, 0, time.UTC).UnixNano()}
		if !proto.Equal(s.Container(), want) {
			t.Errorf("Container() = %v, want %v", s.Container(), want)
		}

		labelled := func(k, v string) *container.InspectResponse {
			return &container.InspectResponse{Name: "/x", Image: "sha256:1", Config: &container.Config{Labels: map[string]string{k: v}}}
		}
		base := func(set func(*messagingv1.ArchiveContainer)) *messagingv1.ArchiveContainer {
			a := &messagingv1.ArchiveContainer{Name: "x", Image: "sha256:1"}
			if set != nil {
				set(a)
			}
			return a
		}
		rows := []struct {
			name string
			in   *container.InspectResponse
			want *messagingv1.ArchiveContainer
		}{
			{"number_empty", labelled(labelComposeNumber, ""), base(nil)},
			{"number_not_decimal", labelled(labelComposeNumber, "abc"), base(nil)},
			{"number_negative", labelled(labelComposeNumber, "-1"), base(nil)},
			{"number_over_uint32", labelled(labelComposeNumber, "4294967296"), base(nil)},
			{"number_valid", labelled(labelComposeNumber, "7"), base(func(a *messagingv1.ArchiveContainer) { a.ComposeNumber = 7 })},
			{"oneoff_True", labelled(labelComposeOneoff, "True"), base(func(a *messagingv1.ArchiveContainer) { a.ComposeOneoff = true })},
			{"oneoff_lower_true", labelled(labelComposeOneoff, "true"), base(nil)},
			{"oneoff_False", labelled(labelComposeOneoff, "False"), base(nil)},
			{"nil_config_nil_state_never_created", &container.InspectResponse{Name: "/x", Image: "sha256:1", Created: "0001-01-01T00:00:00Z"}, base(nil)},
		}
		for _, r := range rows {
			if got := archiveContainerFromSDK(r.in); !proto.Equal(got, r.want) {
				t.Errorf("%s: got %v, want %v", r.name, got, r.want)
			}
		}
	})

	// T15 — AC4, D11: a missing container, at inspect or at the log request, is
	// ErrContainerNotFound and a failing daemon ErrUnavailable; nothing is started.
	t.Run("client/errors", func(t *testing.T) {
		d := newFakeDaemon(t)
		c := openClient(t, d.host)
		rows := []struct {
			name string
			eng  Engine
			id   string
			want error
		}{
			{"inspect_404", c, unknownID, ErrContainerNotFound},
			{"inspect_500", c, brokenID, ErrUnavailable},
			{"logs_404", c, webID, ErrContainerNotFound},
			{"fake_unknown_id", &Fake{}, unknownID, ErrContainerNotFound},
			{"fake_down", &Fake{Down: true}, logID, ErrUnavailable},
		}
		for _, r := range rows {
			if s, err := r.eng.OpenArchiveLogs(context.Background(), ArchiveReadOptions{ContainerID: r.id}); s != nil || !errors.Is(err, r.want) {
				t.Errorf("%s: got %v, %v; want nil and %v", r.name, s, err, r.want)
			}
		}
		if !slices.ContainsFunc(d.requests(), func(r string) bool { return strings.Contains(r, "/containers/"+webID+"/logs?") }) {
			t.Error("logs_404 never reached the log request")
		}
	})
}
