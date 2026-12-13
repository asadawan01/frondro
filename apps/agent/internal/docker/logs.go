package docker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/client"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/stream"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// This file is the boundary at which Docker stops existing (ARCHITECTURE.md §7 :985). It
// opens one ContainerLogs follow stream per source with Tail and Follow (§13 :1274-1286),
// demultiplexes Docker's 8-byte frame framing — or correctly does not, for a TTY container —
// strips the daemon's textual timestamp prefix, reassembles lines split across reads, and
// emits messagingv1.LogEntry values. The initial tail and the live output that follows share
// one stream_generation and one sequence space (§42.1 :2606-2617), and frames are consumed in
// arrival order so interleaved stdout/stderr ordering survives (§44 :2660-2665). Nothing
// downstream sees a frame header, a Docker timestamp string, or a demux state machine.
// TailLogs, the one-shot backfill read (§42.2 step 3), runs the same lineReader over a
// non-following body with no key, no sequence and no goroutine (spec MVP-M5-A14 D3).

// Bounds. All are limits by intent, not configuration (MVP_DESIGN.md §6.5): only
// DEFAULT_TAIL_LINES is a scope §5.1 value, and it is parsed in internal/config.
const (
	MinTailLines      = 1       // Docker's tail=0 returns no history at all (spec D10)
	MaxTailLines      = 5000    // ARCHITECTURE.md §42's largest configurable range (100/500/1000/5000)
	DefaultEmitBuffer = 256     // entries buffered between the reader and its consumer (D7)
	MaxEmitBuffer     = 4096    // the largest emit channel a caller may ask for
	MaxLineBytes      = 1 << 20 // 1 MiB reassembly cap; overflow force-flushes (D8)

	maxFrameBytes   = 1 << 20 // a frame declaring more than this is ErrLogFraming
	frameHeaderLen  = 8       // stdcopy: [type,0,0,0,size0..size3]
	readBufferBytes = 32 << 10
	streamTypeLogs  = "logs"     // StreamStatus.stream_type (telemetry.proto:131)
	newlineByte     = byte('\n') // the only terminator Docker's log drivers emit

	// One-shot tail bounds (ARCHITECTURE.md §42.2 step 3, §46; spec MVP-M5-A14 D4, D6, D7).
	MaxTailReplyBytes = 768 << 10 // encoded TailLogsResponse ceiling, under NATS max_payload 1 MiB
	MaxTailLineBytes  = 16 << 10  // data bytes kept per TailEntry; longer data is cut and flagged

	tailReplyReserve = 16 // bytes kept back for TailLogsResponse.truncated (2 on the wire)
	tailEntriesField = 3  // TailLogsResponse.entries, whose wire cost the collector sums

	// Docker's per-message prefix as a TTY archive read meets it inside a line (spec L1-M9-A09
	// §6.1): RFC3339NanoFixed and one space, 31 bytes under Z and 36 under a ±hh:mm offset. A
	// read holds at most maxDockerPrefixBytes-1 bytes of one until it decides (invariant 5).
	dockerPrefixBytes    = 31
	maxDockerPrefixBytes = 36
)

// Where a raw archive read stands in the current Docker message (spec L1-M9-A09 §6.1). The zero
// value is a line's start, so live and frame reads, which never scan, keep it.
const (
	bodyPrefix = iota // the line's leading prefix is still arriving; it stays in p.buf for resolve
	bodyStart         // at a message body's first byte: Docker sends no empty message, so text
	bodyData          // past it: a Docker prefix here starts another message
)

// LogOptions configures one follow stream. Zero values are rejected except Buffer and
// NewGeneration, which have documented defaults.
type LogOptions struct {
	HostID        string                // required; goes into the stream Key, never onto a LogEntry
	ContainerID   string                // required; full 64-hex id
	TailLines     int                   // required; MinTailLines..MaxTailLines (spec D10)
	Buffer        int                   // 0 → DefaultEmitBuffer; 1..MaxEmitBuffer otherwise (D7)
	NewGeneration stream.GenerationFunc // nil → stream.NewGeneration; the deterministic-test seam

	// Which halves of the container's output to follow. Both false means **both**, so the
	// zero value stays the documented default for every caller and a minimal wire request —
	// proto3 bool has no presence — asks for the whole stream rather than an empty one
	// (spec MVP-M3-A10 D9).
	IncludeStdout bool
	IncludeStderr bool
}

// validate rejects the whole option set before any request reaches the daemon, and applies the
// one normalisation the option set has: both include flags false means both streams. It lives
// here, not at the call site, so Client and Fake cannot diverge (spec MVP-M3-A10 D9).
func (o *LogOptions) validate() error {
	if !o.IncludeStdout && !o.IncludeStderr {
		o.IncludeStdout, o.IncludeStderr = true, true
	}
	if strings.TrimSpace(o.HostID) == "" {
		return fmt.Errorf("%w: host id is empty", ErrInvalidLogOptions)
	}
	if err := validateContainerID(o.ContainerID); err != nil {
		return err
	}
	if o.TailLines < MinTailLines || o.TailLines > MaxTailLines {
		return fmt.Errorf("%w: want %d..%d, got %d", ErrInvalidTailLines, MinTailLines, MaxTailLines, o.TailLines)
	}
	if o.Buffer < 0 || o.Buffer > MaxEmitBuffer {
		return fmt.Errorf("%w: buffer wants 0..%d, got %d", ErrInvalidLogOptions, MaxEmitBuffer, o.Buffer)
	}
	return nil
}

// LogStream is one live Docker follow stream, normalized. Exactly one goroutine reads the
// Docker body; it is the only writer of Entries() and the only closer of Entries() and
// Done(). Not safe to copy. Close, or cancel the ctx passed to OpenLogs — both are
// idempotent and either one ends the stream.
type LogStream struct {
	key  stream.Key
	seq  *stream.Sequencer
	tty  bool
	body io.ReadCloser

	ctx     context.Context
	cancel  context.CancelFunc
	entries chan *messagingv1.LogEntry
	done    chan struct{}

	stopOnCancel func() bool // deregisters the ctx-cancel body closer
	closeOnce    sync.Once
	mu           sync.Mutex
	err          error
	status       *messagingv1.StreamStatus
}

// pending is one stream's reassembly buffer: the bytes seen since the last terminator, the
// timestamp the line started with, and whether that timestamp has been resolved yet.
type pending struct {
	buf     []byte
	ts      int64
	tsKnown bool
	cut     bool // this line has already emitted a piece (archive reads); reset() clears it

	// Raw archive reads only (spec L1-M9-A09 §6.1); zero on live and frame reads.
	hold []byte // a possible Docker prefix cut by a read's end, never in buf until it decides
	body int    // bodyPrefix, bodyStart or bodyData
}

// lineReader is the demultiplexer and line reassembler, shared by the follow stream and the
// one-shot tail (spec MVP-M5-A14 D3) so both produce byte-identical (timestamp, stream, data)
// for the same Docker bytes. It holds no key, no Sequencer and no goroutine: emit decides what
// an entry becomes.
type lineReader struct {
	ctx  context.Context // a read failure after ctx ends is ErrStreamClosed, not ErrUnavailable
	body io.Reader
	tty  bool

	// archive selects the archive reads' rules: MaxArchivePieceBytes, the lazy cut and the
	// frame-mode timestamp boundary (spec L1-M8-A06 D1, D4, D6), and in raw mode the TTY
	// message boundary (spec L1-M9-A09 D1). Live reads leave it false.
	archive bool

	// pending holds each stream's partially reassembled line. stdout and stderr keep
	// separate buffers because Docker interleaves their frames (spec §6 contract 5).
	pending [2]pending

	// emit receives each completed entry; data is valid only during the call. split marks one
	// piece of a line this reader cut; live adapters ignore it.
	emit func(st messagingv1.LogEntry_Stream, ts int64, data []byte, split bool) error
}

// read consumes body to EOF in the framing mode inspect reported.
func (r *lineReader) read() error {
	if r.tty {
		return r.readRaw()
	}
	return r.readFrames()
}

func (p *pending) reset() {
	p.buf, p.ts, p.tsKnown, p.cut = p.buf[:0], 0, false, false
	p.hold, p.body = p.hold[:0], bodyPrefix
}

// resolve returns the timestamp and payload for emitting p's first n buffered bytes. In raw
// (TTY) mode the prefix sits at the head of the assembled line, so it is taken off here, once
// per line; in frame mode it was already taken off each fragment as it arrived.
func (p *pending) resolve(n int, raw bool) (int64, []byte) {
	b := p.buf[:n]
	if raw && !p.tsKnown {
		p.ts, b = splitTimestamp(b)
		p.tsKnown = true
	}
	return p.ts, b
}

// OpenLogs starts one follow stream for opts.ContainerID and returns immediately. It costs
// two round trips: an inspect for Config.Tty — the only way to learn the framing mode, since
// ContainerLogsResult exposes no Content-Type (spec D11) — then the log stream itself. Any
// failure before the reader goroutine starts returns an error and starts nothing.
func (c *Client) OpenLogs(ctx context.Context, opts LogOptions) (*LogStream, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	res, err := c.sdk.ContainerInspect(ctx, opts.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		if cerrdefs.IsNotFound(err) {
			return nil, fmt.Errorf("%w: open logs %s: %v", ErrContainerNotFound, opts.ContainerID, err)
		}
		return nil, fmt.Errorf("%w: open logs %s: %v", ErrUnavailable, opts.ContainerID, err)
	}
	// A nil Config means "no TTY", the safe default: a multiplexed reader fed raw bytes
	// fails loudly, while a raw reader fed frames corrupts every line silently.
	tty := res.Container.Config != nil && res.Container.Config.Tty

	key, seq, err := newStreamKey(opts)
	if err != nil {
		return nil, err
	}
	body, err := c.sdk.ContainerLogs(ctx, opts.ContainerID, client.ContainerLogsOptions{
		// validate has already normalised both-false to both-true, so at least one is set.
		ShowStdout: opts.IncludeStdout,
		ShowStderr: opts.IncludeStderr,
		Follow:     true,
		// Always asked for, never varied: the reassembler parses the RFC3339 prefix and the
		// batch is shared by every requester of the key, so a per-requester display
		// preference cannot be honoured at the source (spec MVP-M3-A10 D9).
		Timestamps: true,
		Tail:       strconv.Itoa(opts.TailLines), // Tail is a string; "" or "all" means unbounded
	})
	if err != nil {
		return nil, fmt.Errorf("%w: open logs %s: %v", ErrUnavailable, opts.ContainerID, err)
	}
	return newLogStream(ctx, body, tty, key, seq, opts.Buffer), nil
}

// newStreamKey mints a fresh stream_generation for this open and the Sequencer that issues in
// it, so two opens of the same container never share a sequence space (ARCHITECTURE.md §29.2).
func newStreamKey(opts LogOptions) (stream.Key, *stream.Sequencer, error) {
	newGeneration := opts.NewGeneration
	if newGeneration == nil {
		newGeneration = stream.NewGeneration
	}
	key := stream.Key{
		HostID:           opts.HostID,
		ContainerID:      opts.ContainerID,
		StreamGeneration: newGeneration(),
	}
	seq, err := stream.NewSequencer(key)
	if err != nil {
		return stream.Key{}, nil, fmt.Errorf("%w: open logs: %v", ErrInvalidLogOptions, err)
	}
	return key, seq, nil
}

// newLogStream owns body from here on and starts the one reader goroutine. It takes no SDK
// type, so Fake reuses it (MVP-M1-A02 H3).
func newLogStream(ctx context.Context, body io.ReadCloser, tty bool, key stream.Key, seq *stream.Sequencer, buffer int) *LogStream {
	if buffer <= 0 {
		buffer = DefaultEmitBuffer
	}
	streamCtx, cancel := context.WithCancel(ctx)
	s := &LogStream{
		key:     key,
		seq:     seq,
		tty:     tty,
		body:    body,
		ctx:     streamCtx,
		cancel:  cancel,
		entries: make(chan *messagingv1.LogEntry, buffer),
		done:    make(chan struct{}),
	}
	// Cancelling ctx must end the stream exactly as Close does, whatever the body is: the
	// SDK's own reader closes on the caller's ctx, an injected one may not.
	s.stopOnCancel = context.AfterFunc(streamCtx, func() { _ = body.Close() })
	go s.run()
	return s
}

// Key is the (host, container, generation) scope this stream issues sequences in. Safe to
// call at any time.
func (s *LogStream) Key() stream.Key { return s.key }

// Entries is the bounded emit channel, in stream order: the tail lines Docker replays first,
// then live output, one generation throughout (ARCHITECTURE.md §42.1). It is closed exactly
// once, after the last entry, when the stream ends. A full channel blocks the reader rather
// than dropping — a consumer that stops draining stalls the stream, which is the MVP's
// deliberate no-silent-loss behaviour until MVP-M3-A11 adds drop-oldest (spec D7).
func (s *LogStream) Entries() <-chan *messagingv1.LogEntry { return s.entries }

// Done is closed by the reader goroutine as its final action, after Entries() is closed and
// Status() is final. <-s.Done() returning is the guarantee that no goroutine of this stream
// is still running.
func (s *LogStream) Done() <-chan struct{} { return s.done }

// Err reports why the stream ended, or nil for a clean EOF. Valid only after Done() is
// closed. Close or a ctx cancellation yields ErrStreamClosed, malformed framing yields
// ErrLogFraming, anything else wraps ErrUnavailable.
func (s *LogStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Status returns the StreamStatus this stream ended with, complete and publishable: state
// STREAM_STATE_ENDED with a freshly minted status_id. Valid only after Done() is closed; nil
// before. This package never publishes it — MVP-M2-A07 / MVP-M3-A11 do (spec D3).
func (s *LogStream) Status() *messagingv1.StreamStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Close ends the stream and releases the Docker body. It blocks until the reader goroutine
// has returned, is idempotent, and is safe to call concurrently with any other method.
func (s *LogStream) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		_ = s.body.Close()
	})
	<-s.done
	return s.Err()
}

// run is the one goroutine. Its single defer is the teardown contract: release the body, then
// publish err and status, then close Entries(), then close Done() last of all.
func (s *LogStream) run() {
	var err error
	defer func() {
		s.stopOnCancel()
		s.cancel()
		_ = s.body.Close()
		s.setResult(err)
		close(s.entries)
		close(s.done)
	}()
	r := lineReader{ctx: s.ctx, body: s.body, tty: s.tty, emit: s.emit}
	err = r.read()
}

func (s *LogStream) setResult(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
	s.status = &messagingv1.StreamStatus{
		SchemaVersion:     1,
		StatusId:          stream.NewStatusID(),
		HostId:            s.key.HostID,
		ContainerId:       s.key.ContainerID,
		StreamType:        streamTypeLogs,
		StreamGeneration:  s.key.StreamGeneration,
		TimestampUnixNano: time.Now().UTC().UnixNano(),
		Kind:              &messagingv1.StreamStatus_State{State: messagingv1.StreamState_STREAM_STATE_ENDED},
	}
}

// readFrames is the multiplexed loop: an 8-byte header, then exactly the payload it declares.
// The timestamp prefix lives inside the payload, so the header's size includes it.
func (lr *lineReader) readFrames() error {
	r := bufio.NewReaderSize(lr.body, readBufferBytes)
	var header [frameHeaderLen]byte
	var payload []byte
	for {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return lr.flushPending(false)
			}
			return lr.readError(err, "frame header")
		}
		if header[1] != 0 || header[2] != 0 || header[3] != 0 {
			return fmt.Errorf("%w: frame header bytes 1-3 are %d,%d,%d, want zeros",
				ErrLogFraming, header[1], header[2], header[3])
		}
		std := stdcopy.StdType(header[0])
		if std > stdcopy.Systemerr {
			return fmt.Errorf("%w: unknown frame stream type %d", ErrLogFraming, header[0])
		}
		size := binary.BigEndian.Uint32(header[4:])
		if size > maxFrameBytes {
			return fmt.Errorf("%w: frame declares %d bytes, over the %d-byte cap", ErrLogFraming, size, maxFrameBytes)
		}
		n := int(size) //nolint:gosec // G115: size is bounded by maxFrameBytes just above
		if cap(payload) < n {
			payload = make([]byte, n)
		}
		payload = payload[:n]
		if _, err := io.ReadFull(r, payload); err != nil {
			return lr.readError(err, "frame payload")
		}
		if std == stdcopy.Systemerr {
			// A Systemerr frame is the daemon reporting a failure, never a log line.
			return fmt.Errorf("%w: log stream: %s", ErrUnavailable, strings.TrimSpace(string(payload)))
		}
		ts, rest := splitTimestamp(payload)
		if err := lr.consume(entryStream(std), rest, ts, false); err != nil {
			return err
		}
	}
}

// readRaw is the TTY loop: no headers, one stream, every byte stdout. The timestamp prefix
// sits at the head of each line rather than of each read, so it is stripped at line end. An
// archive read also meets Docker's prefix inside a line, a 16 KiB partial's or a restarted run's,
// and resolves it as it arrives (spec L1-M9-A09 D1); a live read keeps such a prefix as text.
func (lr *lineReader) readRaw() error {
	buf := make([]byte, readBufferBytes)
	for {
		n, err := lr.body.Read(buf)
		if n > 0 {
			if cErr := lr.consume(messagingv1.LogEntry_STREAM_STDOUT, buf[:n], 0, true); cErr != nil {
				return cErr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if lr.archive {
					if hErr := lr.releaseHold(); hErr != nil {
						return hErr
					}
				}
				return lr.flushPending(true)
			}
			return lr.readError(err, "raw stream")
		}
	}
}

// consume appends one fragment to its stream's reassembly buffer and emits an entry for every
// terminator it completes. fragTS is the fragment's own timestamp, used only if the line has
// none yet: a line split over several frames keeps the first fragment's time
// (ARCHITECTURE.md §43), and every later fragment's prefix is still stripped (moby #37681).
func (lr *lineReader) consume(st messagingv1.LogEntry_Stream, fragment []byte, fragTS int64, raw bool) error {
	if lr.archive && raw {
		return lr.consumeArchiveRaw(st, fragment)
	}
	p := &lr.pending[pendingIndex(st)]
	// Archive reads, frame mode: moby stamps every partial of one line with the first
	// partial's time (copier.go partialTS, spec §7 F3), so a fragment stamped differently
	// starts a new line. The pending bytes are an unterminated line, emitted as at EOF; gluing
	// them onto a restarted container's first line would lose that line on resume (spec D6).
	if lr.archive && !raw && len(fragment) > 0 && p.tsKnown && fragTS != p.ts && len(p.buf) > 0 {
		if err := lr.flushLine(st, p, raw); err != nil {
			return err
		}
	}
	for len(fragment) > 0 {
		if !raw && !p.tsKnown {
			p.ts, p.tsKnown = fragTS, true
		}
		i := bytes.IndexByte(fragment, newlineByte)
		if i < 0 {
			return lr.appendBounded(st, p, fragment, raw)
		}
		if err := lr.appendBounded(st, p, fragment[:i], raw); err != nil {
			return err
		}
		ts, line := p.resolve(len(p.buf), raw)
		if err := lr.emit(st, ts, trimCR(line), p.cut); err != nil {
			return err
		}
		p.reset()
		fragment = fragment[i+1:]
	}
	return nil
}

// consumeArchiveRaw is consume for a TTY archive read (spec L1-M9-A09 D1, §6.1). A TTY's output
// is Docker's messages concatenated, each behind its own prefix, so a prefix can sit inside a
// line: a line over the copier's buffer arrives as partials sharing its stamp, and a run started
// after an unterminated fragment opens with a later one. The leftmost eligible prefix decides
// (dockerPrefix); one cut by the read's end is held outside p.buf until it does, so every read
// of the same bytes, however chunked, keys and cuts them alike.
func (lr *lineReader) consumeArchiveRaw(st messagingv1.LogEntry_Stream, fragment []byte) error {
	p := &lr.pending[pendingIndex(st)]
	for len(fragment) > 0 {
		if len(p.hold) > 0 {
			var b [maxDockerPrefixBytes]byte
			h := copy(b[:], p.hold)
			k := copy(b[h:], fragment)
			p.hold = p.hold[:0]
			n, ts, more := dockerPrefixAt(b[:h+k])
			if more {
				p.holdPrefix(b[:h+k])
				fragment = fragment[k:]
				continue
			}
			if n > 0 {
				taken, err := lr.dockerPrefix(st, p, b[:n], ts)
				if err != nil {
					return err
				}
				if taken {
					fragment = fragment[n-h:]
					continue
				}
			}
			// Not Docker's: the held first byte is data and the scan resumes at the next one,
			// so a prefix starting inside the hold is still the leftmost.
			if err := lr.appendBounded(st, p, b[:1], true); err != nil {
				return err
			}
			if err := lr.consumeArchiveRaw(st, b[1:h]); err != nil {
				return err
			}
			continue
		}
		if p.body == bodyPrefix {
			i := bytes.IndexAny(fragment, " \n")
			if i < 0 {
				return lr.appendBounded(st, p, fragment, true)
			}
			if fragment[i] == ' ' {
				if err := lr.appendBounded(st, p, fragment[:i+1], true); err != nil {
					return err
				}
				p.body, fragment = bodyStart, fragment[i+1:]
				continue
			}
			// A terminator before any space: a line with no prefix, which the scan below ends.
		}
		var n int
		var ts int64
		var more bool
		j := 0
	scan:
		for ; j < len(fragment) && fragment[j] != newlineByte; j++ {
			switch c := fragment[j]; {
			case p.body != bodyData:
				p.body = bodyData // a body's first byte is never a prefix (spec D1)
			case c >= '0' && c <= '9':
				if n, ts, more = dockerPrefixAt(fragment[j:]); n > 0 || more {
					break scan
				}
			}
		}
		if err := lr.appendBounded(st, p, fragment[:j], true); err != nil {
			return err
		}
		switch {
		case j == len(fragment):
			return nil
		case more:
			p.holdPrefix(fragment[j:])
			return nil
		case n > 0:
			taken, err := lr.dockerPrefix(st, p, fragment[j:j+n], ts)
			if err != nil {
				return err
			}
			if !taken { // the line's own text: its first byte is data, the scan goes on
				n = 1
				if err := lr.appendBounded(st, p, fragment[j:j+1], true); err != nil {
					return err
				}
			}
			fragment = fragment[j+n:]
		default: // the terminator, exactly as consume handles it
			lts, line := p.resolve(len(p.buf), true)
			if err := lr.emit(st, lts, trimCR(line), p.cut); err != nil {
				return err
			}
			p.reset()
			fragment = fragment[j+1:]
		}
	}
	return nil
}

// dockerPrefix applies spec L1-M9-A09 D1 to an eligible prefix stamped t against the line's stamp
// l, as resolve assigns it, and reports whether the prefix was Docker's:
//   - t == l is a continuation partial (copier.go partialTS): it is dropped and a new body starts;
//   - l < t <= now is the next message after an unterminated fragment: the pending bytes are
//     emitted as at EOF, and the prefix leads the new line as it would a read starting there;
//   - anything else is the line's own text (spec D2 bounds the residue).
func (lr *lineReader) dockerPrefix(st messagingv1.LogEntry_Stream, p *pending, prefix []byte, t int64) (bool, error) {
	l := p.ts
	if !p.tsKnown {
		l, _ = splitTimestamp(p.buf)
	}
	switch {
	case t == l: // dropped: it never reaches p.buf, so it never moves a cut (spec D3)
	case l < t && t <= time.Now().UnixNano():
		if err := lr.flushLine(st, p, true); err != nil {
			return false, err
		}
		if err := lr.appendBounded(st, p, prefix, true); err != nil {
			return false, err
		}
	default:
		return false, nil
	}
	p.body = bodyStart
	return true, nil
}

// holdPrefix keeps b, which may yet complete a Docker prefix, outside p.buf; at most
// maxDockerPrefixBytes-1 bytes (invariant 5).
func (p *pending) holdPrefix(b []byte) {
	if p.hold == nil {
		p.hold = make([]byte, 0, maxDockerPrefixBytes)
	}
	p.hold = append(p.hold[:0], b...)
}

// releaseHold makes a TTY archive read's held bytes data at EOF: a prefix that never completed
// is the line's own text (spec L1-M9-A09 §6.1).
func (lr *lineReader) releaseHold() error {
	p := &lr.pending[pendingIndex(messagingv1.LogEntry_STREAM_STDOUT)]
	held := p.hold
	p.hold = p.hold[:0]
	return lr.appendBounded(messagingv1.LogEntry_STREAM_STDOUT, p, held, true)
}

// dockerPrefixAt matches Docker's message prefix at the start of b (spec L1-M9-A09 §6.1): exactly
// RFC3339NanoFixed, nine fraction digits then Z or ±hh:mm, and one space, stamped after the epoch.
// n > 0 is a whole prefix of n bytes stamped ts (unix ns); more means every byte of b fits one but
// b ends first; otherwise b does not start with one.
func dockerPrefixAt(b []byte) (n int, ts int64, more bool) {
	const (
		zulu   = "0000-00-00T00:00:00.000000000Z "      // dockerPrefixBytes; 0 is any digit
		offset = "0000-00-00T00:00:00.000000000+00:00 " // maxDockerPrefixBytes; + is either sign
		zone   = dockerPrefixBytes - 2                  // the byte after the fraction
	)
	shape := zulu
	if len(b) > zone && (b[zone] == '+' || b[zone] == '-') {
		shape = offset
	}
	for i := range len(shape) {
		if i == len(b) {
			return 0, 0, true
		}
		switch c, want := b[i], shape[i]; {
		case want == '0':
			if c < '0' || c > '9' {
				return 0, 0, false
			}
		case want == '+':
			if c != '+' && c != '-' {
				return 0, 0, false
			}
		case c != want:
			return 0, 0, false
		}
	}
	t, err := time.Parse(time.RFC3339Nano, string(b[:len(shape)-1]))
	if err != nil || !t.After(time.Unix(0, 0)) {
		return 0, 0, false
	}
	return len(shape), t.UnixNano(), false
}

// appendBounded adds b to the reassembly buffer, emitting a forced flush whenever the buffer
// reaches MaxLineBytes. The buffer therefore never grows past the cap (invariant 5) and no
// byte is dropped: one physical line simply becomes more than one entry (spec D8). Archive
// reads cut lazily instead (appendArchive).
func (lr *lineReader) appendBounded(st messagingv1.LogEntry_Stream, p *pending, b []byte, raw bool) error {
	if lr.archive {
		return lr.appendArchive(st, p, b, raw)
	}
	for len(b) > 0 {
		room := MaxLineBytes - len(p.buf)
		if room > len(b) {
			room = len(b)
		}
		p.buf = append(p.buf, b[:room]...)
		b = b[room:]
		if len(p.buf) < MaxLineBytes {
			continue
		}
		ts, data := p.resolve(MaxLineBytes, raw)
		if err := lr.emit(st, ts, data, true); err != nil {
			return err
		}
		p.buf = p.buf[:0] // the physical line continues, so its timestamp stays resolved
	}
	return nil
}

// appendArchive is the archive reads' lazy cut (spec L1-M8-A06 D4): a full buffer becomes a
// piece only once the line provably continues, so a line of exactly n cuts is n pieces and no
// empty remainder follows. A '\r' arriving on a full buffer is held as one extra byte, since
// it may be the terminator's; a byte after it proves the line goes on, and the cut stays at
// MaxArchivePieceBytes from the line's start, so every read cuts a line at the same places.
func (lr *lineReader) appendArchive(st messagingv1.LogEntry_Stream, p *pending, b []byte, raw bool) error {
	for len(b) > 0 {
		switch n := len(p.buf); {
		case n > MaxArchivePieceBytes, n == MaxArchivePieceBytes && b[0] != '\r':
			if err := lr.cutPiece(st, p, raw); err != nil {
				return err
			}
		case n == MaxArchivePieceBytes: // b[0] is '\r': maybe the terminator's, so hold it
			p.buf = append(p.buf, b[0])
			b = b[1:]
			continue
		}
		room := min(MaxArchivePieceBytes-len(p.buf), len(b))
		p.buf = append(p.buf, b[:room]...)
		b = b[room:]
	}
	return nil
}

// cutPiece emits p's first MaxArchivePieceBytes as one split piece of a line that continues and
// keeps the rest (at most the held '\r') as the start of the next piece.
func (lr *lineReader) cutPiece(st messagingv1.LogEntry_Stream, p *pending, raw bool) error {
	ts, data := p.resolve(MaxArchivePieceBytes, raw)
	if err := lr.emit(st, ts, data, true); err != nil {
		return err
	}
	p.buf = p.buf[:copy(p.buf, p.buf[MaxArchivePieceBytes:])] // the line continues: its timestamp stays resolved
	p.cut = true
	return nil
}

// flushLine emits p's buffered bytes as an unterminated line, untrimmed, and resets p. On an
// archive read a held '\r' past the cut is not a terminator here, so it becomes its own piece.
func (lr *lineReader) flushLine(st messagingv1.LogEntry_Stream, p *pending, raw bool) error {
	if lr.archive && len(p.buf) > MaxArchivePieceBytes {
		if err := lr.cutPiece(st, p, raw); err != nil {
			return err
		}
	}
	ts, data := p.resolve(len(p.buf), raw)
	if err := lr.emit(st, ts, data, p.cut); err != nil {
		return err
	}
	p.reset()
	return nil
}

// flushPending emits whatever each buffer still holds at a clean EOF: an unterminated last
// line is data, not loss.
func (lr *lineReader) flushPending(raw bool) error {
	for _, st := range []messagingv1.LogEntry_Stream{
		messagingv1.LogEntry_STREAM_STDOUT,
		messagingv1.LogEntry_STREAM_STDERR,
	} {
		p := &lr.pending[pendingIndex(st)]
		if len(p.buf) == 0 {
			continue
		}
		if err := lr.flushLine(st, p, raw); err != nil {
			return err
		}
	}
	return nil
}

// emit stamps the sequence immediately before the send, on this one goroutine, so sequences
// are contiguous and in emit order. The send blocks on a full channel and is cancellable;
// it never drops (spec D7). host_id is never set: it lives on LogBatch (telemetry.proto:38).
// A live entry carries no split mark, so the reader's is ignored.
func (s *LogStream) emit(st messagingv1.LogEntry_Stream, ts int64, data []byte, _ bool) error {
	entry := &messagingv1.LogEntry{
		Sequence:          s.seq.Next(),
		ContainerId:       s.key.ContainerID,
		TimestampUnixNano: ts,
		Stream:            st,
		Data:              bytes.Clone(data),
	}
	select {
	case s.entries <- entry:
		return nil
	case <-s.ctx.Done():
		return fmt.Errorf("%w: %v", ErrStreamClosed, s.ctx.Err())
	}
}

// readError classifies a read failure. A cancelled ctx — Close or the caller's ctx — is a
// closed stream, not a daemon fault; a short read mid-frame is malformed framing.
func (lr *lineReader) readError(err error, what string) error {
	if lr.ctx.Err() != nil {
		return fmt.Errorf("%w: %s: %v", ErrStreamClosed, what, lr.ctx.Err())
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: %s truncated", ErrLogFraming, what)
	}
	return fmt.Errorf("%w: read log stream: %s: %v", ErrUnavailable, what, err)
}

// splitTimestamp removes Docker's RFC3339NanoFixed prefix and the single space after it. The
// prefix is 30 bytes under Z but 35 under an offset, so it is found by the first space and
// never by index. An absent or unparsable prefix yields 0 and removes nothing
// (telemetry.proto:22 — "0 when none").
func splitTimestamp(b []byte) (int64, []byte) {
	i := bytes.IndexByte(b, ' ')
	if i <= 0 {
		return 0, b
	}
	t, err := time.Parse(time.RFC3339Nano, string(b[:i]))
	if err != nil {
		return 0, b
	}
	if t.IsZero() || t.Before(time.Unix(0, 0)) {
		return 0, b[i+1:]
	}
	return t.UTC().UnixNano(), b[i+1:]
}

// trimCR drops the carriage return a TTY container leaves before its newline. Every other
// byte passes through untouched: data is raw output, never assumed to be UTF-8 (spec D13).
func trimCR(b []byte) []byte {
	if n := len(b); n > 0 && b[n-1] == '\r' {
		return b[:n-1]
	}
	return b
}

// entryStream maps a frame's type byte. Stdin (0) is attributed to stdout, matching stdcopy's
// documented back-compatibility; it is a legal daemon frame, not malformed framing.
func entryStream(std stdcopy.StdType) messagingv1.LogEntry_Stream {
	if std == stdcopy.Stderr {
		return messagingv1.LogEntry_STREAM_STDERR
	}
	return messagingv1.LogEntry_STREAM_STDOUT
}

func pendingIndex(st messagingv1.LogEntry_Stream) int {
	if st == messagingv1.LogEntry_STREAM_STDERR {
		return 1
	}
	return 0
}

// TailOptions configures one bounded, non-following read (spec MVP-M5-A14 §6.3). Zero values
// are rejected except the include flags (both false = both) and Until (0 = no upper bound).
type TailOptions struct {
	ContainerID   string // required; full 64-hex id
	TailLines     int    // required; MinTailLines..MaxTailLines
	Until         int64  // unix nanoseconds, the daemon's until; 0 = none; negative → ErrInvalidLogOptions
	IncludeStdout bool
	IncludeStderr bool
}

// validate rejects the option set before any request reaches the daemon and applies the same
// both-false-means-both normalisation as LogOptions, in one place for Client and Fake.
func (o *TailOptions) validate() error {
	if !o.IncludeStdout && !o.IncludeStderr {
		o.IncludeStdout, o.IncludeStderr = true, true
	}
	if err := validateContainerID(o.ContainerID); err != nil {
		return err
	}
	if o.TailLines < MinTailLines || o.TailLines > MaxTailLines {
		return fmt.Errorf("%w: want %d..%d, got %d", ErrInvalidTailLines, MinTailLines, MaxTailLines, o.TailLines)
	}
	if o.Until < 0 {
		return fmt.Errorf("%w: until is negative", ErrInvalidLogOptions)
	}
	return nil
}

// TailLogs reads at most opts.TailLines of the container's most recent output once, without
// following, and returns it oldest first inside the reply bounds. It serves a stopped
// container exactly as a running one, opens no stream, mints no generation and reads on the
// caller's goroutine; ctx bounds the whole read (inspect, request, body).
func (c *Client) TailLogs(ctx context.Context, opts TailOptions) (*messagingv1.TailLogsResponse, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	res, err := c.sdk.ContainerInspect(ctx, opts.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return nil, tailSDKError(opts.ContainerID, err)
	}
	// The framing mode comes from inspect, exactly as for OpenLogs (D-33).
	tty := res.Container.Config != nil && res.Container.Config.Tty
	body, err := c.sdk.ContainerLogs(ctx, opts.ContainerID, client.ContainerLogsOptions{
		ShowStdout: opts.IncludeStdout,
		ShowStderr: opts.IncludeStderr,
		Follow:     false,
		Timestamps: true, // the reassembler parses the prefix; never varied (spec MVP-M3-A10 D9)
		Tail:       strconv.Itoa(opts.TailLines),
		Until:      eventSince(opts.Until), // "" for 0: the daemon reads to its own now
	})
	if err != nil {
		return nil, tailSDKError(opts.ContainerID, err)
	}
	return readTail(ctx, body, tty, opts.TailLines)
}

// tailSDKError maps an inspect or logs failure: NotFound is the container gone, anything else
// is the daemon (spec MVP-M5-A14 D22).
func tailSDKError(id string, err error) error {
	if cerrdefs.IsNotFound(err) {
		return fmt.Errorf("%w: tail logs %s: %v", ErrContainerNotFound, id, err)
	}
	return fmt.Errorf("%w: tail logs %s: %v", ErrUnavailable, id, err)
}

// readTail runs the shared lineReader over one finite body, collecting inside the reply
// bounds as it reads. It owns body. A read that fails or is cut short by ctx returns no
// entries at all: a partial read is the oldest half, never the tail (spec MVP-M5-A14 D22).
func readTail(ctx context.Context, body io.ReadCloser, tty bool, maxEntries int) (*messagingv1.TailLogsResponse, error) {
	stop := context.AfterFunc(ctx, func() { _ = body.Close() }) // an injected body may not watch ctx
	defer func() {
		stop()
		_ = body.Close()
	}()
	c := tailCollector{max: maxEntries}
	r := lineReader{ctx: ctx, body: body, tty: tty, emit: c.add}
	if err := r.read(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: tail logs: %v", ErrStreamClosed, err)
	}
	return c.response(), nil
}

// tailCollector keeps the newest contiguous suffix of what it is fed, oldest first, within
// max entries and MaxTailReplyBytes of encoded reply. The bounds apply on every add, so memory
// never exceeds one reply however long the body is (invariant 5; spec MVP-M5-A14 D7).
type tailCollector struct {
	max       int
	entries   []*messagingv1.TailEntry // entries[head:] are kept
	costs     []int                    // each entry's exact wire cost inside TailLogsResponse
	head      int
	size      int // sum of costs[head:]
	truncated bool
}

// add is a lineReader emit: it copies data, cut to MaxTailLineBytes at a rune start, then
// drops the oldest entries until both bounds hold. It never fails. The split mark is ignored:
// a TailEntry has none.
func (c *tailCollector) add(st messagingv1.LogEntry_Stream, ts int64, data []byte, _ bool) error {
	e := &messagingv1.TailEntry{TimestampUnixNano: ts, Stream: st}
	k := len(data)
	if k > MaxTailLineBytes {
		k = MaxTailLineBytes
		for k > MaxTailLineBytes-(utf8.UTFMax-1) && !utf8.RuneStart(data[k]) {
			k--
		}
		e.DataTruncated = true
	}
	e.Data = bytes.Clone(data[:k])
	cost := protowire.SizeTag(tailEntriesField) + protowire.SizeBytes(proto.Size(e))
	c.entries = append(c.entries, e)
	c.costs = append(c.costs, cost)
	c.size += cost
	for len(c.entries)-c.head > c.max || c.size > MaxTailReplyBytes-tailReplyReserve {
		c.size -= c.costs[c.head]
		c.entries[c.head] = nil
		c.head++
		c.truncated = true
	}
	if c.head > 0 && c.head >= len(c.entries)/2 { // compact, so the backing arrays stay bounded too
		n := copy(c.entries, c.entries[c.head:])
		clear(c.entries[n:])
		c.entries = c.entries[:n]
		c.costs = c.costs[:copy(c.costs, c.costs[c.head:])]
		c.head = 0
	}
	return nil
}

func (c *tailCollector) response() *messagingv1.TailLogsResponse {
	return &messagingv1.TailLogsResponse{Entries: c.entries[c.head:], Truncated: c.truncated}
}
