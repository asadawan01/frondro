package docker

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// This file is the test model of one container's log file as the daemon serves archive reads
// (spec L1-M8-A07 D21): the collector's tests in three packages share it, so "every line" is
// decided against one daemon model. It imports no Docker SDK, as fake.go does not.

const (
	fakePrefixLayout = "2006-01-02T15:04:05.000000000Z07:00" // the daemon's RFC3339NanoFixed
	fakePartialBytes = 16 << 10                              // moby's copier buffer (spec L1-M8-A06 §7 F3)
	fakeStdout       = 1                                     // stdcopy frame types
	fakeStderr       = 2
)

var (
	errFakeSourceClosed = errors.New("docker fake: archive source closed")
	errFakeRemoved      = errors.New("docker fake: container removed")
)

// FakeArchiveLog is one container's log file as the daemon serves archive reads: append-only
// messages, each one stdcopy frame (TTY: raw bytes) carrying the RFC3339NanoFixed prefix and a
// space, behind the daemon's one-time inclusive since gate (spec L1-M8-A06 §7 F4). A line longer
// than 16 KiB is sent as 16 KiB partials sharing its timestamp, as moby's copier does, in either
// mode: a TTY's partials are concatenated with their prefixes (spec L1-M9-A09 D7; this replaced
// "a TTY line is one message (A06 R1 stays with the owner)", ruled 2026-11-20). A follow source
// blocks at the end until Append, Stop (then EOF at the end) or Remove (then an error); a drain
// source ends at the end. Safe for concurrent use; a reader blocks only on channels, so it is
// durably blocked in a testing/synctest bubble.
type FakeArchiveLog struct {
	mu      sync.Mutex
	tty     bool
	msgs    []fakeMsg
	running bool
	removed bool
	changed chan struct{} // closed and replaced on every change: the readers' wake-up

	open, peak      int
	follows, drains int
	served          int64
}

// fakeMsg is one daemon log message and the exact bytes the daemon sends for it.
type fakeMsg struct {
	ts   int64
	wire []byte
}

// NewFakeArchiveLog returns an empty log; running decides whether a follow source blocks at
// its end or ends there.
func NewFakeArchiveLog(tty, running bool) *FakeArchiveLog {
	return &FakeArchiveLog{tty: tty, running: running, changed: make(chan struct{})}
}

// Append writes one whole line stamped ts (unix ns) to st; the "\n" is added. A TTY log has one
// stream, so st is ignored there.
func (l *FakeArchiveLog) Append(st messagingv1.LogEntry_Stream, ts int64, line []byte) {
	prefix := time.Unix(0, ts).UTC().Format(fakePrefixLayout) + " "
	std := byte(fakeStdout)
	if st == messagingv1.LogEntry_STREAM_STDERR {
		std = fakeStderr
	}
	var msgs []fakeMsg
	for off := 0; ; off += fakePartialBytes {
		end := min(off+fakePartialBytes, len(line))
		payload := append([]byte(prefix), line[off:end]...)
		last := end == len(line)
		if last {
			payload = append(payload, '\n')
		}
		wire := payload // TTY: raw bytes, no frame
		if !l.tty {
			wire = make([]byte, 8, 8+len(payload))
			wire[0] = std
			binary.BigEndian.PutUint32(wire[4:], uint32(len(payload))) //nolint:gosec // G115: a test line is far below 4 GiB
			wire = append(wire, payload...)
		}
		msgs = append(msgs, fakeMsg{ts: ts, wire: wire})
		if last {
			break
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.msgs = append(l.msgs, msgs...)
	l.wakeLocked()
}

// Stop marks the container exited: a follow source ends at the end of the log.
func (l *FakeArchiveLog) Stop() { l.setRunning(false) }

// Start marks it running again: follow sources block at the end.
func (l *FakeArchiveLog) Start() { l.setRunning(true) }

func (l *FakeArchiveLog) setRunning(running bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.running = running
	l.wakeLocked()
}

// Remove marks the container removed: every open source's next Read fails, as does every new one.
func (l *FakeArchiveLog) Remove() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.removed, l.running = true, false
	l.wakeLocked()
}

func (l *FakeArchiveLog) wakeLocked() {
	close(l.changed)
	l.changed = make(chan struct{})
}

// Source opens one daemon body over the log: since is the daemon's since (unix ns, 0 = from the
// first line) and follow whether it follows. It has the shape Fake.ArchiveSourceFor wants after
// the container id is dropped.
func (l *FakeArchiveLog) Source(since int64, follow bool) io.ReadCloser {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.open++
	l.peak = max(l.peak, l.open)
	if follow {
		l.follows++
	} else {
		l.drains++
	}
	return &fakeArchiveSource{log: l, since: since, follow: follow, closed: make(chan struct{})}
}

// Served is the bytes handed to readers so far: the pause probe (spec L1-M8-A07 G4).
func (l *FakeArchiveLog) Served() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.served
}

// Open reports the sources open now and the most ever open at once.
func (l *FakeArchiveLog) Open() (now, peak int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.open, l.peak
}

// Opens reports how many follow and drain sources were opened in all.
func (l *FakeArchiveLog) Opens() (follow, drain int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.follows, l.drains
}

// fakeArchiveSource is one body. Exactly one goroutine reads it (the ArchiveStream's reader);
// Close may come from any goroutine.
type fakeArchiveSource struct {
	log    *FakeArchiveLog
	since  int64
	follow bool
	gated  bool   // the since gate has passed: everything after is sent (one-time)
	next   int    // the next message index
	pend   []byte // the unsent rest of the current message
	closed chan struct{}
	once   sync.Once
}

func (s *fakeArchiveSource) Read(p []byte) (int, error) {
	for {
		select {
		case <-s.closed:
			return 0, errFakeSourceClosed
		default:
		}
		l := s.log
		if len(s.pend) > 0 {
			n := copy(p, s.pend)
			s.pend = s.pend[n:]
			l.mu.Lock()
			l.served += int64(n)
			l.mu.Unlock()
			return n, nil
		}
		l.mu.Lock()
		if l.removed {
			l.mu.Unlock()
			return 0, errFakeRemoved
		}
		for s.next < len(l.msgs) && len(s.pend) == 0 {
			m := l.msgs[s.next]
			s.next++
			if !s.gated && m.ts < s.since {
				continue
			}
			s.gated, s.pend = true, m.wire
		}
		if len(s.pend) > 0 {
			l.mu.Unlock()
			continue
		}
		if !s.follow || !l.running {
			l.mu.Unlock()
			return 0, io.EOF
		}
		changed := l.changed
		l.mu.Unlock()
		select {
		case <-changed:
		case <-s.closed:
			return 0, errFakeSourceClosed
		}
	}
}

func (s *fakeArchiveSource) Close() error {
	s.once.Do(func() {
		close(s.closed)
		s.log.mu.Lock()
		s.log.open--
		s.log.mu.Unlock()
	})
	return nil
}
