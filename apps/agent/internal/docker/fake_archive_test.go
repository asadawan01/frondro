package docker

import (
	"io"
	"testing"
	"testing/synctest"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// L1-M8-A07 T13 — the one guard for FakeArchiveLog (spec D21): read through the real reader and
// keyer, it serves the daemon's contract that T1–T18's "every line" claims rest on. The gate is
// inclusive and one-time, a drain ends at the end, a follow blocks and then delivers or ends, a
// removal fails the read, TTY yields the same keys, and the probes count (AC1).
func TestFakeArchiveLogServesTheDaemonContract(t *testing.T) {
	const stdout, stderr = messagingv1.LogEntry_STREAM_STDOUT, messagingv1.LogEntry_STREAM_STDERR
	fill := func(l *FakeArchiveLog) {
		l.Append(stdout, at(10), []byte("ten"))
		l.Append(stderr, at(20), []byte("twenty"))
		l.Append(stdout, at(25), []byte("twenty-five"))
		l.Append(stdout, at(15), []byte("fifteen, after the gate")) // a clock step back on stdout
		l.Append(stdout, at(30), pattern(2*MaxArchivePieceBytes+100))
	}
	keys := func(got byStream) [][2]int64 {
		var out [][2]int64
		for i, es := range got {
			for _, e := range es {
				out = append(out, [2]int64{int64(i)<<32 | int64(e.GetOrdinal()), e.GetTimestampUnixNano()})
			}
		}
		return out
	}
	fake := func(l *FakeArchiveLog) *Fake {
		return &Fake{ArchiveMeta: map[string]*messagingv1.ArchiveContainer{logID: {Name: "logger"}},
			ArchiveSourceFor: func(id string, since int64, follow bool) io.ReadCloser { return l.Source(since, follow) }}
	}

	synctest.Test(t, func(t *testing.T) {
		frames := NewFakeArchiveLog(false, true)
		fill(frames)
		f := fake(frames)

		// Floor at(20) on nil cursors makes the daemon's since at(20): ten is gated out, twenty
		// passes (inclusive), and fifteen still arrives after twenty-five (one-time), to be
		// dropped by the keyer as out of order rather than never sent.
		s, err := f.DrainArchiveLogs(t.Context(), ArchiveReadOptions{ContainerID: logID, Floor: at(20)})
		if err != nil {
			t.Fatalf("DrainArchiveLogs: %v", err)
		}
		got := collectArchive(t, s)
		if err := s.Err(); err != nil {
			t.Fatalf("a drain ended with %v, want nil at the end of the log", err)
		}
		if n := len(got[0]); n != 4 || got[0][0].GetTimestampUnixNano() != at(25) || !got[0][3].GetSplit() || len(got[1]) != 1 {
			t.Errorf("drain from at(20) gave %d stdout and %d stderr entries, want twenty-five, at(30)'s 3 split pieces and twenty",
				n, len(got[1]))
		}
		if c := s.Counts(); c.OutOfOrder != 1 || c.Skipped != 0 {
			t.Errorf("counts %+v, want the one-time gate to pass fifteen (OutOfOrder 1, Skipped 0)", c)
		}
		served := frames.Served()

		// A follow from the first line delivers everything, blocks at the end, takes an Append,
		// and ends cleanly at Stop.
		s, err = f.OpenArchiveLogs(t.Context(), ArchiveReadOptions{ContainerID: logID})
		if err != nil {
			t.Fatalf("OpenArchiveLogs: %v", err)
		}
		synctest.Wait()
		if now, _ := frames.Open(); now != 1 {
			t.Errorf("Open().now = %d with one follow open, want 1", now)
		}
		pending := len(s.Entries())
		select {
		case <-s.Done():
			t.Fatal("a follow of a running container ended at the end of its log")
		default:
		}
		frames.Append(stdout, at(40), []byte("forty"))
		synctest.Wait()
		if n := len(s.Entries()); n != pending+1 {
			t.Errorf("Append gave a blocked follow %d new entries, want 1", n-pending)
		}
		frames.Stop()
		followed := collectArchive(t, s)
		if err := s.Err(); err != nil {
			t.Errorf("a follow ended by Stop has Err %v, want nil", err)
		}
		if n := len(followed[0]) + len(followed[1]); n != 7 {
			t.Errorf("the follow gave %d entries, want ten, twenty, twenty-five, three pieces and forty (fifteen is out of order)", n)
		}

		// TTY: the same stdout lines yield the same keys.
		tty := NewFakeArchiveLog(true, false)
		tty.Append(stdout, at(10), []byte("ten"))
		tty.Append(stdout, at(10), []byte("ten again"))
		tty.Append(stdout, at(30), []byte("thirty"))
		plain := NewFakeArchiveLog(false, false)
		plain.Append(stdout, at(10), []byte("ten"))
		plain.Append(stdout, at(10), []byte("ten again"))
		plain.Append(stdout, at(30), []byte("thirty"))
		var byMode [2][][2]int64
		for i, l := range []*FakeArchiveLog{tty, plain} {
			s, err := fake(l).DrainArchiveLogs(t.Context(), ArchiveReadOptions{ContainerID: logID})
			if err != nil {
				t.Fatalf("DrainArchiveLogs: %v", err)
			}
			byMode[i] = keys(collectArchive(t, s))
		}
		if len(byMode[0]) != 3 || len(byMode[0]) != len(byMode[1]) || byMode[0][1] != byMode[1][1] || byMode[0][2] != byMode[1][2] {
			t.Errorf("TTY keys %v, frame keys %v: want the same three", byMode[0], byMode[1])
		}

		// Remove fails an open follow; the probes add up.
		frames.Start()
		s, err = f.OpenArchiveLogs(t.Context(), ArchiveReadOptions{ContainerID: logID})
		if err != nil {
			t.Fatalf("OpenArchiveLogs: %v", err)
		}
		synctest.Wait()
		frames.Remove()
		collectArchive(t, s)
		if s.Err() == nil {
			t.Error("a follow whose container was removed ended with a nil Err, want a failure")
		}
		follows, drains := frames.Opens()
		now, peak := frames.Open()
		if follows != 2 || drains != 1 || now != 0 || peak != 1 {
			t.Errorf("Opens() = (%d, %d), Open() = (%d, %d); want (2, 1) and (0, 1)", follows, drains, now, peak)
		}
		if served <= 0 || frames.Served() <= 2*served {
			t.Errorf("Served() %d after the drain, %d after two follows from the start: want it to grow with every byte handed out",
				served, frames.Served())
		}
	})
}
