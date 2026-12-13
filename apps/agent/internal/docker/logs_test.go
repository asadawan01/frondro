package docker

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"
	"testing/iotest"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// Fixtures. The daemon writes RFC3339NanoFixed inside the frame payload, one space before the
// line, so tsOffset is 35 bytes where tsA is 30: nothing may slice the prefix by index.
const (
	logHost  = "host_01"
	tsA      = "2026-09-16T10:00:00.000000001Z"
	tsB      = "2026-09-16T10:00:02.000000002Z"
	tsOffset = "2026-09-16T15:30:00.000000000+05:30"

	stdIn  byte = 0
	stdOut byte = 1
	stdErr byte = 2
	stdSys byte = 3

	streamDeadline = 5 * time.Second
)

var (
	nanoA      = time.Date(2026, 9, 16, 10, 0, 0, 1, time.UTC).UnixNano()
	nanoB      = time.Date(2026, 9, 16, 10, 0, 2, 2, time.UTC).UnixNano()
	nanoOffset = time.Date(2026, 9, 16, 10, 0, 0, 0, time.UTC).UnixNano()
)

func frame(std byte, payload string) []byte { return frameBytes(std, []byte(payload)) }

func frameBytes(std byte, payload []byte) []byte {
	header := make([]byte, frameHeaderLen)
	header[0] = std
	binary.BigEndian.PutUint32(header[4:], uint32(len(payload))) //nolint:gosec // G115: test fixtures are small
	return append(header, payload...)
}

// writes turns byte chunks into one flushed daemon write each.
func writes(chunks ...[]byte) []func(io.Writer) {
	out := make([]func(io.Writer), 0, len(chunks))
	for _, chunk := range chunks {
		out = append(out, func(w io.Writer) { _, _ = w.Write(chunk) })
	}
	return out
}

// openLogs serves script through a fresh fake daemon and opens a stream against it.
func openLogs(t *testing.T, script logScript, mutate func(*LogOptions)) (*fakeDaemon, *LogStream) {
	t.Helper()
	d := newFakeDaemon(t)
	d.serveLogs(script)
	c := openClient(t, d.host)
	opts := LogOptions{HostID: logHost, ContainerID: logID, TailLines: 500}
	if mutate != nil {
		mutate(&opts)
	}
	s, err := c.OpenLogs(context.Background(), opts)
	if err != nil {
		t.Fatalf("OpenLogs: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return d, s
}

// drainEvery reads until Entries() closes, pausing between receives so a small buffer fills.
func drainEvery(t *testing.T, s *LogStream, pause time.Duration) []*messagingv1.LogEntry {
	t.Helper()
	var got []*messagingv1.LogEntry
	deadline := time.After(streamDeadline)
	for {
		select {
		case e, ok := <-s.Entries():
			if !ok {
				return got
			}
			got = append(got, e)
			if pause > 0 {
				time.Sleep(pause)
			}
		case <-deadline:
			t.Fatalf("Entries() still open after %v with %d entries", streamDeadline, len(got))
			return got
		}
	}
}

// sameCause reports whether got carries want, where a nil want means a clean end.
func sameCause(got, want error) bool {
	if want == nil {
		return got == nil
	}
	return errors.Is(got, want)
}

func drain(t *testing.T, s *LogStream) []*messagingv1.LogEntry {
	t.Helper()
	return drainEvery(t, s, 0)
}

func texts(entries []*messagingv1.LogEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, string(e.GetData()))
	}
	return out
}

func kinds(entries []*messagingv1.LogEntry) []messagingv1.LogEntry_Stream {
	out := make([]messagingv1.LogEntry_Stream, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.GetStream())
	}
	return out
}

// wantEnded asserts the StreamStatus A05 leaves behind is complete enough for MVP-M2-A07 to
// publish unmodified (spec D3).
func wantEnded(t *testing.T, s *LogStream) {
	t.Helper()
	got := s.Status()
	if got == nil {
		t.Fatal("Status() is nil after Done() closed")
	}
	key := s.Key()
	if got.GetSchemaVersion() != 1 || len(got.GetStatusId()) != 32 || got.GetStreamType() != "logs" ||
		got.GetHostId() != key.HostID || got.GetContainerId() != key.ContainerID ||
		got.GetStreamGeneration() != key.StreamGeneration || got.GetTimestampUnixNano() == 0 ||
		got.GetState() != messagingv1.StreamState_STREAM_STATE_ENDED {
		t.Errorf("Status() = %v, want a complete ENDED status for %+v", got, key)
	}
}

// T7 — the request A05 issues: one inspect for the framing mode, then exactly one follow
// stream carrying both fds, timestamps and the tail rendered as a decimal string; and every
// invalid option is refused before the daemon is asked at all (AC2; spec D10, G1).
func TestOpenLogsRequest(t *testing.T) {
	t.Run("request_carries_follow_timestamps_both_streams_and_tail", func(t *testing.T) {
		d, s := openLogs(t, logScript{writes: writes(frame(stdOut, tsA+" only\n"))}, nil)
		drain(t, s)

		inspect, logs := -1, -1
		seen := d.requests()
		for i, r := range seen {
			switch {
			case strings.Contains(r, "/containers/"+logID+"/logs?"):
				if logs >= 0 {
					t.Errorf("a second logs request reached the daemon: %q", seen)
				}
				logs = i
			case strings.Contains(r, "/containers/"+logID+"/json?"):
				if inspect >= 0 {
					t.Errorf("a second inspect reached the daemon: %q", seen)
				}
				inspect = i
			}
		}
		if inspect < 0 || logs < 0 || inspect > logs {
			t.Fatalf("want one inspect then one logs request, got indexes %d and %d in %q", inspect, logs, seen)
		}
		const wantQuery = "follow=1&stderr=1&stdout=1&tail=500&timestamps=1"
		if !strings.HasSuffix(seen[logs], "?"+wantQuery) {
			t.Errorf("logs request %q, want the query %q", seen[logs], wantQuery)
		}
	})

	// MVP-M3-A10 D9 — the include flags select which halves of the output the daemon sends,
	// and both false means both: a stream with neither half could never emit, and proto3 bool
	// has no presence, so the zero value has to keep meaning "the whole stream". The
	// normalisation lives in validate(), which is why Client and Fake cannot diverge on it.
	t.Run("include_flags_select_streams_and_both_false_means_both", func(t *testing.T) {
		rows := []struct {
			name           string
			stdout, stderr bool
			wantQuery      string
		}{
			{"both_false_means_both", false, false, "follow=1&stderr=1&stdout=1&tail=500&timestamps=1"},
			{"stdout_only", true, false, "follow=1&stdout=1&tail=500&timestamps=1"},
			{"stderr_only", false, true, "follow=1&stderr=1&tail=500&timestamps=1"},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				d, s := openLogs(t, logScript{writes: writes(frame(stdOut, tsA+" only\n"))}, func(o *LogOptions) {
					o.IncludeStdout, o.IncludeStderr = r.stdout, r.stderr
				})
				drain(t, s)
				var logsReq string
				for _, req := range d.requests() {
					if strings.Contains(req, "/containers/"+logID+"/logs?") {
						logsReq = req
					}
				}
				if !strings.HasSuffix(logsReq, "?"+r.wantQuery) {
					t.Errorf("logs request %q, want the query %q", logsReq, r.wantQuery)
				}
			})
		}
	})

	t.Run("invalid_options_rejected", func(t *testing.T) {
		d := newFakeDaemon(t)
		c := openClient(t, d.host)
		rows := []struct {
			name string
			opts LogOptions
			want error
		}{
			{"tail_zero", LogOptions{HostID: logHost, ContainerID: logID, TailLines: 0}, ErrInvalidTailLines},
			{"tail_negative", LogOptions{HostID: logHost, ContainerID: logID, TailLines: -1}, ErrInvalidTailLines},
			{"tail_above_max", LogOptions{HostID: logHost, ContainerID: logID, TailLines: MaxTailLines + 1}, ErrInvalidTailLines},
			{"host_empty", LogOptions{ContainerID: logID, TailLines: 500}, ErrInvalidLogOptions},
			{"container_id_not_hex", LogOptions{HostID: logHost, ContainerID: "logger", TailLines: 500}, ErrInvalidContainerID},
			{"buffer_above_max", LogOptions{HostID: logHost, ContainerID: logID, TailLines: 500, Buffer: MaxEmitBuffer + 1}, ErrInvalidLogOptions},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				before := len(d.requests())
				s, err := c.OpenLogs(context.Background(), r.opts)
				if s != nil || !errors.Is(err, r.want) {
					t.Errorf("OpenLogs(%+v) = %v, %v; want nil and %v", r.opts, s, err, r.want)
				}
				if got := len(d.requests()) - before; got != 0 {
					t.Errorf("%d request(s) reached the daemon for rejected options %+v", got, r.opts)
				}
				if code := ErrorCode(err); code != messagingv1.ErrorCode_ERROR_CODE_INVALID_REQUEST {
					t.Errorf("ErrorCode(%v) = %v, want INVALID_REQUEST", err, code)
				}
			})
		}
	})
}

// T8 — stdout/stderr attribution in both framing modes, including the legal frame types a
// naive header reader rejects, and the two ways a stream must fail rather than guess
// (AC1 clause 1, AC3, AC5; spec D11, D12, G8).
func TestDemuxAttribution(t *testing.T) {
	t.Run("multiplexed_frames_attributed", func(t *testing.T) {
		body := bytes.Join([][]byte{
			frame(stdOut, tsA+" alpha\n"),
			frame(stdErr, tsA+" beta\n"),
			frame(stdOut, tsA+" gamma\n"),
		}, nil)
		_, s := openLogs(t, logScript{writes: writes(body)}, nil)
		got := drain(t, s)
		wantKinds := []messagingv1.LogEntry_Stream{
			messagingv1.LogEntry_STREAM_STDOUT,
			messagingv1.LogEntry_STREAM_STDERR,
			messagingv1.LogEntry_STREAM_STDOUT,
		}
		if fmt.Sprint(texts(got)) != fmt.Sprint([]string{"alpha", "beta", "gamma"}) ||
			fmt.Sprint(kinds(got)) != fmt.Sprint(wantKinds) {
			t.Errorf("entries = %v / %v, want alpha,beta,gamma attributed out,err,out in written order",
				texts(got), kinds(got))
		}
	})

	t.Run("tty_stream_is_all_stdout", func(t *testing.T) {
		body := []byte(tsA + " alpha\r\n" + tsB + " beta\n")
		_, s := openLogs(t, logScript{tty: true, writes: writes(body)}, nil)
		got := drain(t, s)
		if fmt.Sprint(texts(got)) != fmt.Sprint([]string{"alpha", "beta"}) {
			t.Errorf("TTY entries = %v, want the raw lines uncorrupted", texts(got))
		}
		for _, e := range got {
			if e.GetStream() != messagingv1.LogEntry_STREAM_STDOUT {
				t.Errorf("TTY entry %q attributed %v, want STDOUT: a TTY container has one stream", e.GetData(), e.GetStream())
			}
		}
		if len(got) != 2 || got[0].GetTimestampUnixNano() != nanoA || got[1].GetTimestampUnixNano() != nanoB {
			t.Errorf("TTY timestamps = %v, want each line's own prefix parsed", got)
		}
	})

	t.Run("stdin_frame_type_is_stdout", func(t *testing.T) {
		_, s := openLogs(t, logScript{writes: writes(frame(stdIn, tsA+" zero\n"))}, nil)
		got := drain(t, s)
		if len(got) != 1 || got[0].GetStream() != messagingv1.LogEntry_STREAM_STDOUT || string(got[0].GetData()) != "zero" {
			t.Errorf("a type-0 frame gave %v, want one STDOUT entry %q", texts(got), "zero")
		}
		if err := s.Err(); err != nil {
			t.Errorf("Err() = %v, want nil: stdcopy documents type 0 as a legal frame", err)
		}
	})

	t.Run("systemerr_frame_ends_stream", func(t *testing.T) {
		_, s := openLogs(t, logScript{writes: writes(frame(stdSys, "engine went away"))}, nil)
		if got := drain(t, s); len(got) != 0 {
			t.Errorf("a Systemerr frame produced %v, want no LogEntry", texts(got))
		}
		if !errors.Is(s.Err(), ErrUnavailable) {
			t.Errorf("Err() = %v, want ErrUnavailable", s.Err())
		}
		wantEnded(t, s)
	})

	t.Run("raw_bytes_served_to_a_multiplexed_reader_fail_loudly", func(t *testing.T) {
		_, s := openLogs(t, logScript{writes: writes([]byte(tsA + " plain text, no frame header\n"))}, nil)
		if got := drain(t, s); len(got) != 0 {
			t.Errorf("unframed bytes produced %v, want no entry: reinterpreting corrupts every line", texts(got))
		}
		if !errors.Is(s.Err(), ErrLogFraming) {
			t.Errorf("Err() = %v, want ErrLogFraming", s.Err())
		}
	})
}

// T9 — reassembly: a line survives a read boundary, a frame boundary and the daemon's habit of
// re-prefixing a timestamp onto every partial of a long line (moby #37681); the two streams
// reassemble independently; an unterminated last line is data (AC1 clause 2, AC3; spec D13).
func TestReassembly(t *testing.T) {
	t.Run("line_split_across_two_reads_emits_once", func(t *testing.T) {
		full := frame(stdOut, tsA+" split across two reads\n")
		_, s := openLogs(t, logScript{writes: writes(full[:12], full[12:])}, nil)
		got := drain(t, s)
		if len(got) != 1 || string(got[0].GetData()) != "split across two reads" {
			t.Errorf("entries = %v, want exactly one reassembled line", texts(got))
		}
	})

	t.Run("line_split_across_two_frames_strips_both_timestamps", func(t *testing.T) {
		body := bytes.Join([][]byte{
			frame(stdOut, tsA+" first-half"),
			frame(stdOut, tsB+" second-half\n"),
		}, nil)
		_, s := openLogs(t, logScript{writes: writes(body)}, nil)
		got := drain(t, s)
		if len(got) != 1 || string(got[0].GetData()) != "first-halfsecond-half" {
			t.Errorf("entries = %v, want one entry with no timestamp embedded mid-line", texts(got))
		}
	})

	t.Run("first_fragment_timestamp_wins", func(t *testing.T) {
		body := bytes.Join([][]byte{
			frame(stdOut, tsA+" first-half"),
			frame(stdOut, tsB+" second-half\n"),
		}, nil)
		_, s := openLogs(t, logScript{writes: writes(body)}, nil)
		got := drain(t, s)
		if len(got) != 1 || got[0].GetTimestampUnixNano() != nanoA {
			t.Errorf("timestamp = %d, want the first fragment's %d", got[0].GetTimestampUnixNano(), nanoA)
		}
	})

	t.Run("stdout_and_stderr_reassemble_independently", func(t *testing.T) {
		body := bytes.Join([][]byte{
			frame(stdOut, tsA+" out-"),
			frame(stdErr, tsA+" err-line\n"),
			frame(stdOut, tsB+" part\n"),
		}, nil)
		_, s := openLogs(t, logScript{writes: writes(body)}, nil)
		got := drain(t, s)
		if fmt.Sprint(texts(got)) != fmt.Sprint([]string{"err-line", "out-part"}) {
			t.Errorf("entries = %v, want the stderr line first and the stdout line rejoined", texts(got))
		}
	})

	t.Run("unterminated_tail_flushes_at_eof", func(t *testing.T) {
		_, s := openLogs(t, logScript{writes: writes(frame(stdOut, tsA+" no newline here"))}, nil)
		got := drain(t, s)
		if len(got) != 1 || string(got[0].GetData()) != "no newline here" {
			t.Errorf("entries = %v, want the unterminated last line flushed", texts(got))
		}
	})

	t.Run("crlf_and_lf_terminators_both_stripped", func(t *testing.T) {
		rows := []struct{ name, payload, want string }{
			{"crlf", tsA + " carriage\r\n", "carriage"},
			{"lf", tsA + " bare\n", "bare"},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				_, s := openLogs(t, logScript{writes: writes(frame(stdOut, r.payload))}, nil)
				got := drain(t, s)
				if len(got) != 1 || string(got[0].GetData()) != r.want {
					t.Errorf("entries = %q, want %q with the terminator removed", texts(got), r.want)
				}
			})
		}
	})
}

// T10 — normalization: data is raw bytes, the timestamp prefix is parsed and removed or left
// entirely alone, and the entry carries a contiguous sequence and its container id but no host
// (AC1 clause 4, AC3; spec D1, D13, G4).
func TestNormalization(t *testing.T) {
	t.Run("invalid_utf8_survives_byte_identical", func(t *testing.T) {
		raw := []byte{0xff, 0xfe, 0x00, 0x80}
		payload := append([]byte(tsA+" "), raw...)
		payload = append(payload, '\n')
		_, s := openLogs(t, logScript{writes: writes(frameBytes(stdOut, payload))}, nil)
		got := drain(t, s)
		if len(got) != 1 || !bytes.Equal(got[0].GetData(), raw) {
			t.Errorf("data = %#v, want the source bytes %#v byte-identical", got[0].GetData(), raw)
		}
	})

	t.Run("timestamp_prefix_parsed_and_removed", func(t *testing.T) {
		rows := []struct {
			name, payload, wantData string
			wantNano                int64
		}{
			{"utc_nine_digits", tsA + " hello\n", "hello", nanoA},
			{"offset_prefix", tsOffset + " hello\n", "hello", nanoOffset},
			{"absent_prefix", "hello world\n", "hello world", 0},
			{"unparsable_prefix", "notatime hello\n", "notatime hello", 0},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				_, s := openLogs(t, logScript{writes: writes(frame(stdOut, r.payload))}, nil)
				got := drain(t, s)
				if len(got) != 1 || string(got[0].GetData()) != r.wantData || got[0].GetTimestampUnixNano() != r.wantNano {
					t.Errorf("entry = %q @ %d, want %q @ %d", texts(got), got[0].GetTimestampUnixNano(), r.wantData, r.wantNano)
				}
			})
		}
	})

	t.Run("sequence_contiguous_and_container_id_stamped_with_no_host_id", func(t *testing.T) {
		var body []byte
		for i := 0; i < 5; i++ {
			body = append(body, frame(stdOut, fmt.Sprintf("%s line-%d\n", tsA, i))...)
		}
		_, s := openLogs(t, logScript{writes: writes(body)}, nil)
		got := drain(t, s)
		if len(got) != 5 {
			t.Fatalf("got %d entries, want 5", len(got))
		}
		for i, e := range got {
			if e.GetSequence() != uint64(i) || e.GetContainerId() != logID {
				t.Errorf("entry %d: sequence %d, container_id %q; want %d and %q", i, e.GetSequence(), e.GetContainerId(), i, logID)
			}
		}
		if got[0].ProtoReflect().Descriptor().Fields().ByName("host_id") != nil {
			t.Error("LogEntry carries a host_id field; spec D1 puts the host on LogBatch alone")
		}
		if s.Key().HostID != logHost {
			t.Errorf("Key().HostID = %q, want %q: the stream Key is the only host carrier", s.Key().HostID, logHost)
		}
	})
}

// T11 — invariant 5 at the boundary A05 creates: the emit channel is bounded and blocks rather
// than dropping, and a line longer than the reassembly cap force-flushes and continues instead
// of growing the heap (AC6; spec D7, D8).
func TestBounds(t *testing.T) {
	t.Run("emit_channel_blocks_rather_than_dropping", func(t *testing.T) {
		var body []byte
		want := make([]string, 0, 10)
		for i := 0; i < 10; i++ {
			body = append(body, frame(stdOut, fmt.Sprintf("%s line-%d\n", tsA, i))...)
			want = append(want, fmt.Sprintf("line-%d", i))
		}
		_, s := openLogs(t, logScript{writes: writes(body)}, func(o *LogOptions) { o.Buffer = 2 })
		if got := cap(s.Entries()); got != 2 {
			t.Errorf("cap(Entries()) = %d, want the requested 2", got)
		}
		got := drainEvery(t, s, 2*time.Millisecond)
		if fmt.Sprint(texts(got)) != fmt.Sprint(want) {
			t.Errorf("entries = %v, want all 10 in order: a full channel must block, never drop", texts(got))
		}
	})

	t.Run("oversized_line_force_flushes_and_continues", func(t *testing.T) {
		const half = 600_000
		first := bytes.Repeat([]byte("x"), half)
		second := bytes.Repeat([]byte("y"), half)
		body := bytes.Join([][]byte{
			frameBytes(stdOut, append([]byte(tsA+" "), first...)),
			frameBytes(stdOut, append(append([]byte(tsB+" "), second...), '\n')),
		}, nil)
		_, s := openLogs(t, logScript{writes: writes(body)}, nil)
		got := drain(t, s)
		if len(got) < 2 {
			t.Fatalf("got %d entries, want at least 2: a %d-byte line must force-flush", len(got), 2*half)
		}
		if n := len(got[0].GetData()); n != MaxLineBytes {
			t.Errorf("first entry is %d bytes, want the %d-byte cap", n, MaxLineBytes)
		}
		var joined []byte
		for _, e := range got {
			joined = append(joined, e.GetData()...)
		}
		if !bytes.Equal(joined, append(append([]byte(nil), first...), second...)) {
			t.Errorf("the %d force-flushed entries do not rejoin to the source line (%d of %d bytes)",
				len(got), len(joined), 2*half)
		}
	})
}

// T12 — ordering and generations: Docker's tail replay reaches the consumer before live output
// under one generation, and two opens of the same container never share a sequence space
// (AC1 clause 3, AC4; ARCHITECTURE.md §42.1, §29.2).
func TestOrdering(t *testing.T) {
	t.Run("tail_lines_arrive_before_live_output", func(t *testing.T) {
		var tail, live []byte
		for i := 0; i < 500; i++ {
			tail = append(tail, frame(stdOut, fmt.Sprintf("%s tail-%d\n", tsA, i))...)
		}
		for i := 0; i < 5; i++ {
			live = append(live, frame(stdOut, fmt.Sprintf("%s live-%d\n", tsB, i))...)
		}
		minted := 0
		_, s := openLogs(t, logScript{writes: writes(tail, live)}, func(o *LogOptions) {
			o.NewGeneration = func() string { minted++; return "gen-tail-live" }
		})
		got := drain(t, s)
		if len(got) != 505 {
			t.Fatalf("got %d entries, want 500 tail then 5 live", len(got))
		}
		for i, e := range got {
			want := fmt.Sprintf("tail-%d", i)
			if i >= 500 {
				want = fmt.Sprintf("live-%d", i-500)
			}
			if string(e.GetData()) != want || e.GetSequence() != uint64(i) {
				t.Fatalf("entry %d = %q @ seq %d, want %q @ seq %d", i, e.GetData(), e.GetSequence(), want, i)
			}
		}
		if minted != 1 || s.Key().StreamGeneration != "gen-tail-live" {
			t.Errorf("minted %d generations for one open (key %+v); tail and live share one", minted, s.Key())
		}
	})

	t.Run("two_opens_get_distinct_generations_each_from_zero", func(t *testing.T) {
		d := newFakeDaemon(t)
		d.serveLogs(logScript{writes: writes(frame(stdOut, tsA+" only\n"))})
		c := openClient(t, d.host)
		names := []string{"gen-a", "gen-b"}
		next := 0
		mint := func() string { g := names[next]; next++; return g }
		seen := make([]string, 0, len(names))
		for range names {
			s, err := c.OpenLogs(context.Background(), LogOptions{
				HostID: logHost, ContainerID: logID, TailLines: 500, NewGeneration: mint,
			})
			if err != nil {
				t.Fatalf("OpenLogs: %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			got := drain(t, s)
			if len(got) != 1 || got[0].GetSequence() != 0 {
				t.Fatalf("generation %q first entry sequence = %v, want 0", s.Key().StreamGeneration, got)
			}
			seen = append(seen, s.Key().StreamGeneration)
		}
		if seen[0] == seen[1] || fmt.Sprint(seen) != fmt.Sprint(names) {
			t.Errorf("generations = %v, want two distinct ones %v", seen, names)
		}
	})
}

// T13 — the end of a stream, whichever way it ends: the entries channel closes, then Done(),
// with the right cause and a publishable ENDED status, Close is idempotent, and no goroutine
// of the stream is left running (AC1 clause 5, AC5; spec D9).
func TestTeardown(t *testing.T) {
	rows := []struct {
		name string
		hold bool
		end  func(s *LogStream, cancel context.CancelFunc)
		want error
	}{
		{"close", true, func(s *LogStream, _ context.CancelFunc) { _ = s.Close() }, ErrStreamClosed},
		{"ctx_cancel", true, func(_ *LogStream, cancel context.CancelFunc) { cancel() }, ErrStreamClosed},
		{"clean_eof", false, func(*LogStream, context.CancelFunc) {}, nil},
	}
	for _, r := range rows {
		t.Run("stream_end_closes_entries_then_done/"+r.name, func(t *testing.T) {
			d := newFakeDaemon(t)
			d.serveLogs(logScript{writes: writes(frame(stdOut, tsA+" alpha\n")), hold: r.hold})
			c := openClient(t, d.host)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			baseline := runtime.NumGoroutine()
			s, err := c.OpenLogs(ctx, LogOptions{HostID: logHost, ContainerID: logID, TailLines: 500})
			if err != nil {
				t.Fatalf("OpenLogs: %v", err)
			}
			select {
			case e, ok := <-s.Entries():
				if !ok || string(e.GetData()) != "alpha" {
					t.Fatalf("first entry = %q (open=%v), want %q", e.GetData(), ok, "alpha")
				}
			case <-time.After(streamDeadline):
				t.Fatal("no entry arrived before the stream was torn down")
			}

			r.end(s, cancel)
			if rest := drain(t, s); len(rest) > 1 {
				t.Errorf("%d entries after the single scripted line", len(rest))
			}
			select {
			case <-s.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("Done() did not close within 2s after Entries() closed")
			}
			if got := s.Err(); !sameCause(got, r.want) {
				t.Errorf("Err() = %v, want %v", got, r.want)
			}
			wantEnded(t, s)
			if again := s.Close(); !sameCause(again, r.want) {
				t.Errorf("a second Close() returned %v, want the same %v", again, r.want)
			}

			deadline := time.Now().Add(2 * time.Second)
			for runtime.NumGoroutine() > baseline {
				if time.Now().After(deadline) {
					t.Errorf("goroutines did not return to the pre-open baseline within 2s: %d, want <= %d",
						runtime.NumGoroutine(), baseline)
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// T14 — invariant 1: the SDK-free Fake implements the widened Engine and, fed the same bytes,
// produces the same entries as the SDK-backed Client. That parity is what makes the double
// trustworthy for every later task, and the `var _ Engine = (*Fake)(nil)` assertion in fake.go
// is the compile-time proof that no SDK type reaches an Engine signature (AC7).
func TestFakeOpenLogsParity(t *testing.T) {
	rows := []struct {
		name string
		tty  bool
		body []byte
	}{
		{"multiplexed", false, bytes.Join([][]byte{
			frame(stdOut, tsA+" alpha\n"), frame(stdErr, tsB+" beta\n"),
		}, nil)},
		{"tty", true, []byte(tsA + " alpha\r\n" + tsB + " beta\n")},
	}
	for _, r := range rows {
		t.Run("fake_matches_client_for_the_same_bytes/"+r.name, func(t *testing.T) {
			_, s := openLogs(t, logScript{tty: r.tty, writes: writes(r.body)}, nil)
			viaClient := drain(t, s)

			fake := &Fake{LogTTY: r.tty, LogSource: func() io.ReadCloser { return io.NopCloser(bytes.NewReader(r.body)) }}
			fs, err := fake.OpenLogs(context.Background(), LogOptions{HostID: logHost, ContainerID: logID, TailLines: 500})
			if err != nil {
				t.Fatalf("Fake.OpenLogs: %v", err)
			}
			t.Cleanup(func() { _ = fs.Close() })
			viaFake := drain(t, fs)

			if len(viaClient) != len(viaFake) {
				t.Fatalf("client emitted %v, fake emitted %v", texts(viaClient), texts(viaFake))
			}
			for i := range viaClient {
				if !proto.Equal(viaClient[i], viaFake[i]) {
					t.Errorf("entry %d: client %v, fake %v", i, viaClient[i], viaFake[i])
				}
			}
			if fs.Key().StreamGeneration == s.Key().StreamGeneration {
				t.Error("two opens shared one stream_generation")
			}
		})
	}

	t.Run("fake_matches_client_for_the_same_bytes/validation_parity", func(t *testing.T) {
		valid := LogOptions{HostID: logHost, ContainerID: logID, TailLines: 500}
		bad := valid
		bad.TailLines = 0
		if _, err := (&Fake{}).OpenLogs(context.Background(), bad); !errors.Is(err, ErrInvalidTailLines) {
			t.Errorf("Fake.OpenLogs(tail 0) = %v, want ErrInvalidTailLines like the Client", err)
		}
		if _, err := (&Fake{Down: true}).OpenLogs(context.Background(), valid); !errors.Is(err, ErrUnavailable) {
			t.Errorf("Fake.OpenLogs while down = %v, want ErrUnavailable", err)
		}
	})
}

// tailFake runs one Fake.TailLogs over body, which the real readTail consumes.
func tailFake(t *testing.T, tty bool, body []byte, n int) *messagingv1.TailLogsResponse {
	t.Helper()
	f := &Fake{LogTTY: tty, LogSource: func() io.ReadCloser { return io.NopCloser(bytes.NewReader(body)) }}
	resp, err := f.TailLogs(context.Background(), TailOptions{ContainerID: logID, TailLines: n})
	if err != nil {
		t.Fatalf("Fake.TailLogs: %v", err)
	}
	return resp
}

func tailTexts(resp *messagingv1.TailLogsResponse) []string {
	out := make([]string, 0, len(resp.GetEntries()))
	for _, e := range resp.GetEntries() {
		out = append(out, string(e.GetData()))
	}
	return out
}

// MVP-M5-A14 T1-T2 — the one-shot tail's Docker traffic is a fixed, read-only call shape: one
// inspect, then one logs request that never follows; a missing container stops at the inspect
// (AC4; spec D8, D22, D24).
func TestTailLogsRequest(t *testing.T) {
	t.Run("one_inspect_then_one_non_following_read", func(t *testing.T) {
		d := newFakeDaemon(t)
		d.serveLogs(logScript{writes: writes(frame(stdOut, tsA+" only\n"))})
		c := openClient(t, d.host)
		resp, err := c.TailLogs(context.Background(), TailOptions{ContainerID: logID, TailLines: 500, Until: 1727380000000000042})
		if err != nil {
			t.Fatalf("TailLogs: %v", err)
		}
		if got := tailTexts(resp); len(got) != 1 || got[0] != "only" || resp.GetTruncated() {
			t.Errorf("reply = %q truncated=%v, want [only] untruncated", got, resp.GetTruncated())
		}
		inspect, logs := -1, -1
		seen := d.requests()
		for i, r := range seen {
			switch {
			case strings.Contains(r, "/containers/"+logID+"/logs?"):
				if logs >= 0 {
					t.Errorf("a second logs request reached the daemon: %q", seen)
				}
				logs = i
			case strings.Contains(r, "/containers/"+logID+"/json?"):
				if inspect >= 0 {
					t.Errorf("a second inspect reached the daemon: %q", seen)
				}
				inspect = i
			}
		}
		if inspect < 0 || logs < 0 || inspect > logs {
			t.Fatalf("want one inspect then one logs request, got indexes %d and %d in %q", inspect, logs, seen)
		}
		const wantQuery = "stderr=1&stdout=1&tail=500&timestamps=1&until=1727380000.000000042"
		if !strings.HasSuffix(seen[logs], "?"+wantQuery) || strings.Contains(seen[logs], "follow") {
			t.Errorf("logs request %q, want exactly the query %q and no follow", seen[logs], wantQuery)
		}
	})

	// L1-M2-B12 D1, D8: until 0 sends the daemon no until key, so the cut is the host daemon's now.
	t.Run("zero_until_leaves_the_cut_to_the_daemon", func(t *testing.T) {
		d := newFakeDaemon(t)
		d.serveLogs(logScript{writes: writes(frame(stdOut, tsA+" only\n"))})
		c := openClient(t, d.host)
		if _, err := c.TailLogs(context.Background(), TailOptions{ContainerID: logID, TailLines: 500}); err != nil {
			t.Fatalf("TailLogs: %v", err)
		}
		var logs []string
		for _, r := range d.requests() {
			if strings.Contains(r, "/containers/"+logID+"/logs?") {
				logs = append(logs, r)
			}
		}
		const wantQuery = "?stderr=1&stdout=1&tail=500&timestamps=1"
		if len(logs) != 1 || !strings.HasSuffix(logs[0], wantQuery) || strings.Contains(logs[0], "until") {
			t.Errorf("logs requests %q, want one ending %q with no until", logs, wantQuery)
		}
	})

	t.Run("missing_container_is_not_found", func(t *testing.T) {
		d := newFakeDaemon(t)
		c := openClient(t, d.host)
		resp, err := c.TailLogs(context.Background(), TailOptions{ContainerID: unknownID, TailLines: 500})
		if resp != nil || !errors.Is(err, ErrContainerNotFound) {
			t.Fatalf("TailLogs(unknown) = %v, %v; want nil and ErrContainerNotFound", resp, err)
		}
		for _, r := range d.requests() {
			if strings.Contains(r, "/logs") {
				t.Errorf("a logs request reached the daemon for a missing container: %q", r)
			}
		}
	})
}

// MVP-M5-A14 T3-T5 — invariant 5 at the new boundary: whatever the body holds, the reply keeps
// at most N entries and at most MaxTailReplyBytes, dropping the oldest first; a long line is
// cut at a rune start and flagged; truncated is set iff an entry was dropped (AC1, AC2).
func TestTailLogsBounds(t *testing.T) {
	t.Run("entries_capped_newest_kept_oldest_first", func(t *testing.T) {
		var body []byte
		for i := 1; i <= 12; i++ {
			body = append(body, frame(stdOut, fmt.Sprintf("%s line-%02d\n", tsA, i))...)
		}
		resp := tailFake(t, false, body, 5)
		want := []string{"line-08", "line-09", "line-10", "line-11", "line-12"}
		if got := tailTexts(resp); fmt.Sprint(got) != fmt.Sprint(want) || !resp.GetTruncated() {
			t.Errorf("reply = %q truncated=%v, want %q truncated", got, resp.GetTruncated(), want)
		}
	})

	t.Run("reply_bytes_capped_by_dropping_oldest", func(t *testing.T) {
		const lines = 60 // 60 x 15 KiB ~ 900 KiB: over the reply cap, under the entry cap
		var body []byte
		for i := 0; i < lines; i++ {
			body = append(body, frame(stdOut, fmt.Sprintf("%s %02d:%s\n", tsA, i, strings.Repeat("x", 15<<10-3)))...)
		}
		resp := tailFake(t, false, body, 500)
		wire, err := proto.Marshal(resp)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if proto.Size(resp) > MaxTailReplyBytes || len(wire) >= 1<<20 || !resp.GetTruncated() {
			t.Fatalf("reply is %d bytes (truncated=%v), want <= %d and truncated", len(wire), resp.GetTruncated(), MaxTailReplyBytes)
		}
		got := tailTexts(resp)
		t.Logf("kept %d of %d entries in a %d-byte reply (cap %d)", len(got), lines, len(wire), MaxTailReplyBytes)
		if len(got) < 50 || len(got) >= lines {
			t.Fatalf("kept %d entries, want the reply filled close to the cap (>= 50) and some dropped", len(got))
		}
		for i, text := range got { // the newest contiguous suffix, oldest first
			if want := fmt.Sprintf("%02d:", lines-len(got)+i); !strings.HasPrefix(text, want) {
				t.Fatalf("entry %d starts %q, want %q", i, text[:3], want)
			}
		}
	})

	t.Run("long_line_cut_at_a_rune_boundary", func(t *testing.T) {
		// A 3-byte rune occupies bytes 16383..16385, straddling the 16384-byte cut.
		long := strings.Repeat("a", MaxTailLineBytes-1) + "€" + strings.Repeat("b", 40<<10-MaxTailLineBytes-2)
		body := bytes.Join([][]byte{frame(stdErr, tsA+" "+long+"\n"), frame(stdOut, tsB+" short\n")}, nil)
		resp := tailFake(t, false, body, 500)
		entries := resp.GetEntries()
		if len(entries) != 2 || resp.GetTruncated() {
			t.Fatalf("reply = %d entries truncated=%v, want 2 untruncated", len(entries), resp.GetTruncated())
		}
		cut := entries[0]
		if n := len(cut.GetData()); n > MaxTailLineBytes || n < MaxTailLineBytes-3 || !utf8.Valid(cut.GetData()) ||
			!strings.HasPrefix(long, string(cut.GetData())) || !cut.GetDataTruncated() {
			t.Errorf("cut entry: %d bytes, valid=%v, flagged=%v; want a valid UTF-8 prefix of <= %d bytes, flagged",
				n, utf8.Valid(cut.GetData()), cut.GetDataTruncated(), MaxTailLineBytes)
		}
		if cut.GetTimestampUnixNano() != nanoA || cut.GetStream() != messagingv1.LogEntry_STREAM_STDERR {
			t.Errorf("cut entry @ %d on %v, want its timestamp and stream untouched", cut.GetTimestampUnixNano(), cut.GetStream())
		}
		if short := entries[1]; string(short.GetData()) != "short" || short.GetDataTruncated() {
			t.Errorf("short entry = %q flagged=%v, want it whole and unflagged", short.GetData(), short.GetDataTruncated())
		}
	})
}

// MVP-M5-A14 T6-T7 — W13 merges the tail in front of the live stream on (timestamp, stream,
// data), so for the same Docker bytes the tail must be the live path's suffix byte for byte:
// the same lineReader, the same fragment prefix strip, CR trim and EOF flush. The body is read
// one byte per call so every line also reassembles across reads (AC3; spec D3).
func TestTailLogsMatchesLivePath(t *testing.T) {
	rows := []struct {
		name string
		tty  bool
		body []byte
		want int // live entries, so the comparison cannot pass empty
	}{
		{"frames", false, bytes.Join([][]byte{
			frame(stdOut, tsA+" alpha\n"),
			frame(stdErr, tsA+" beta\r\n"),
			frame(stdOut, tsA+" first-half"),
			frame(stdErr, "no timestamp here\n"),
			frame(stdOut, tsB+" second-half\n"),
			frame(stdOut, tsOffset+" last"),
		}, nil), 5},
		{"tty", true, []byte(tsA + " alpha\r\n" + "no timestamp here\n" + tsB + " beta\r\n" + tsOffset + " last"), 4},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			f := &Fake{LogTTY: r.tty, LogSource: func() io.ReadCloser {
				return io.NopCloser(iotest.OneByteReader(bytes.NewReader(r.body)))
			}}
			s, err := f.OpenLogs(context.Background(), LogOptions{HostID: logHost, ContainerID: logID, TailLines: 500})
			if err != nil {
				t.Fatalf("Fake.OpenLogs: %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			live := drain(t, s)
			if len(live) != r.want {
				t.Fatalf("live path emitted %q, want %d entries", texts(live), r.want)
			}
			for _, n := range []int{500, 2} {
				resp, err := f.TailLogs(context.Background(), TailOptions{ContainerID: logID, TailLines: n})
				if err != nil {
					t.Fatalf("Fake.TailLogs(%d): %v", n, err)
				}
				want := live[max(0, len(live)-n):]
				got := resp.GetEntries()
				if len(got) != len(want) {
					t.Fatalf("tail(%d) = %q, want the live suffix %q", n, tailTexts(resp), texts(want))
				}
				for i := range want {
					if got[i].GetTimestampUnixNano() != want[i].GetTimestampUnixNano() || got[i].GetStream() != want[i].GetStream() ||
						!bytes.Equal(got[i].GetData(), want[i].GetData()) || got[i].GetDataTruncated() {
						t.Errorf("tail(%d) entry %d = (%d, %v, %q), live = (%d, %v, %q)", n, i,
							got[i].GetTimestampUnixNano(), got[i].GetStream(), got[i].GetData(),
							want[i].GetTimestampUnixNano(), want[i].GetStream(), want[i].GetData())
					}
					if r.tty && got[i].GetStream() != messagingv1.LogEntry_STREAM_STDOUT {
						t.Errorf("tty entry %d on %v, want STDOUT: a TTY container has one stream", i, got[i].GetStream())
					}
				}
			}
		})
	}
}
