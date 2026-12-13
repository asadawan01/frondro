package docker

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// This file holds the archive reads (L1 🔶22; spec L1-M8-A06): one container's whole log, both
// streams, resumed from per-stream cursors with Docker's inclusive since. Each line leaves here
// keyed (stream, timestamp, ordinal); a line the store already holds is dropped and counted, so
// "no line lost or repeated" is decided at the Docker boundary (ARCHITECTURE.md §7 :983).
// Publishing is the collector's (L1-M8-A07): nothing here touches NATS.

// MaxArchivePieceBytes is the archive read's reassembly cut: a longer line becomes consecutive
// split pieces. It keeps one piece plus the ArchiveLogBatch envelope and the Nats-Msg-Id header
// far under NATS max_payload (1,048,576 B, headers counted). Live reads keep MaxLineBytes
// (spec L1-M8-A06 D1).
const MaxArchivePieceBytes = 256 << 10

// ArchiveReadOptions configures one archive read. Only ContainerID is required.
type ArchiveReadOptions struct {
	ContainerID string                           // full 64-hex id
	Stdout      *messagingv1.ArchiveState_Cursor // newest stdout key already archived; nil = none
	Stderr      *messagingv1.ArchiveState_Cursor // newest stderr key already archived; nil = none
	Floor       int64                            // unix ns; 0 = none; bounds only a stream whose cursor is nil (D8)
	Buffer      int                              // emit channel; 0 → DefaultEmitBuffer; 1..MaxEmitBuffer
}

// validate rejects the option set before any request reaches the daemon, in one place for Client
// and Fake. Every failure wraps ErrInvalidLogOptions, except the id's ErrInvalidContainerID.
func (o *ArchiveReadOptions) validate() error {
	if err := validateContainerID(o.ContainerID); err != nil {
		return err
	}
	if o.Floor < 0 {
		return fmt.Errorf("%w: archive floor is negative", ErrInvalidLogOptions)
	}
	if o.Stdout != nil && o.Stdout.GetTimestampUnixNano() < 0 {
		return fmt.Errorf("%w: stdout cursor timestamp is negative", ErrInvalidLogOptions)
	}
	if o.Stderr != nil && o.Stderr.GetTimestampUnixNano() < 0 {
		return fmt.Errorf("%w: stderr cursor timestamp is negative", ErrInvalidLogOptions)
	}
	if o.Buffer < 0 || o.Buffer > MaxEmitBuffer {
		return fmt.Errorf("%w: buffer wants 0..%d, got %d", ErrInvalidLogOptions, MaxEmitBuffer, o.Buffer)
	}
	return nil
}

// since is the daemon's since in unix ns: the smaller of the two streams' effective starts, a
// cursor's timestamp or, for a nil cursor, Floor; 0 = from the first line (spec D8).
func (o *ArchiveReadOptions) since() int64 {
	start := func(c *messagingv1.ArchiveState_Cursor) int64 {
		if c == nil {
			return o.Floor
		}
		return c.GetTimestampUnixNano()
	}
	return min(start(o.Stdout), start(o.Stderr))
}

// ArchiveCounts is a snapshot of one read's drops.
type ArchiveCounts struct {
	// Skipped: at or below the stream's cursor (Docker's inclusive since re-sends them), or below
	// Floor on a nil-cursor stream. Expected on every resume.
	Skipped uint64
	// OutOfOrder: stamped below an earlier line of the same stream in this read (a clock step
	// back); dropped. L1-M8-A07 reports it as archive_out_of_order_total (spec D3).
	OutOfOrder uint64
}

// ArchiveStream is one archive read. Exactly one goroutine reads the Docker body; it is the only
// writer of Entries() and the only closer of Entries() and Done(). Not safe to copy. Close, or
// cancel the ctx the read was opened with: both are idempotent and either one ends it.
type ArchiveStream struct {
	container *messagingv1.ArchiveContainer
	tty       bool
	body      io.ReadCloser
	floor     int64

	ctx     context.Context
	cancel  context.CancelFunc
	entries chan *messagingv1.ArchiveLogEntry
	done    chan struct{}

	stopOnCancel func() bool // deregisters the ctx-cancel body closer
	closeOnce    sync.Once
	mu           sync.Mutex
	err          error

	keys                [2]archiveKeys // per stream, by pendingIndex; the reader goroutine only
	skipped, outOfOrder atomic.Uint64
}

// archiveKeys is one stream's keyer state: its resume cursor, copied at open, and the newest key
// this read has assigned. O(1) per stream (invariant 5).
type archiveKeys struct {
	hasCursor bool
	curTS     int64
	curOrd    uint32

	seen    bool
	lastTS  int64
	lastOrd uint32
}

// newArchiveStream owns body from here on and starts the one reader goroutine. It takes no SDK
// type, so Fake reuses it.
func newArchiveStream(ctx context.Context, body io.ReadCloser, tty bool, meta *messagingv1.ArchiveContainer, opts ArchiveReadOptions) *ArchiveStream {
	buffer := opts.Buffer
	if buffer <= 0 {
		buffer = DefaultEmitBuffer
	}
	streamCtx, cancel := context.WithCancel(ctx)
	s := &ArchiveStream{
		container: meta,
		tty:       tty,
		body:      body,
		floor:     opts.Floor,
		ctx:       streamCtx,
		cancel:    cancel,
		entries:   make(chan *messagingv1.ArchiveLogEntry, buffer),
		done:      make(chan struct{}),
	}
	for i, c := range [2]*messagingv1.ArchiveState_Cursor{opts.Stdout, opts.Stderr} {
		if c != nil {
			s.keys[i] = archiveKeys{hasCursor: true, curTS: c.GetTimestampUnixNano(), curOrd: c.GetOrdinal()}
		}
	}
	// Cancelling ctx must end the read exactly as Close does, whatever the body is.
	s.stopOnCancel = context.AfterFunc(streamCtx, func() { _ = body.Close() })
	go s.run()
	return s
}

// Container is the container's metadata, read from the inspect at open. It is shared and never
// mutated; the caller must not modify it.
func (s *ArchiveStream) Container() *messagingv1.ArchiveContainer { return s.container }

// Entries is the bounded emit channel, in read order. Within each stream keys strictly increase
// and start strictly after that stream's cursor. A full channel blocks the reader; nothing is
// dropped for want of room. It is closed exactly once, after the last entry.
func (s *ArchiveStream) Entries() <-chan *messagingv1.ArchiveLogEntry { return s.entries }

// Done is closed by the reader goroutine as its final action, after Entries() is closed.
func (s *ArchiveStream) Done() <-chan struct{} { return s.done }

// Err reports why the read ended, valid only after Done() is closed: nil at a clean end of the
// log, ErrStreamClosed on Close or ctx, ErrLogFraming on malformed framing, else ErrUnavailable.
func (s *ArchiveStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Counts returns the read's drop counters so far. Safe to call at any time.
func (s *ArchiveStream) Counts() ArchiveCounts {
	return ArchiveCounts{Skipped: s.skipped.Load(), OutOfOrder: s.outOfOrder.Load()}
}

// Close ends the read and releases the Docker body. It blocks until the reader goroutine has
// returned, is idempotent, and is safe to call concurrently with any other method.
func (s *ArchiveStream) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		_ = s.body.Close()
	})
	<-s.done
	return s.Err()
}

// run is the one goroutine. Its single defer is the teardown contract: release the body, then
// publish err, then close Entries(), then close Done() last of all.
func (s *ArchiveStream) run() {
	var err error
	defer func() {
		s.stopOnCancel()
		s.cancel()
		_ = s.body.Close()
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		close(s.entries)
		close(s.done)
	}()
	r := lineReader{ctx: s.ctx, body: s.body, tty: s.tty, archive: true, emit: s.emit}
	err = r.read()
}

// emit is the keyer (spec §6.3). The ordinal counts the stream's lines with this timestamp in
// file order, so a read from any since at or before the timestamp assigns the same one: the
// daemon's since gate is inclusive and one-time, and all partials of a line share a timestamp.
// A backwards step is dropped (proto: keys strictly increase); a key at or below the cursor, or
// below Floor on a nil-cursor stream, is the resume overlap and is dropped as Skipped. The send
// blocks and is cancellable; it never drops.
func (s *ArchiveStream) emit(st messagingv1.LogEntry_Stream, ts int64, data []byte, split bool) error {
	k := &s.keys[pendingIndex(st)]
	if k.seen && (ts < k.lastTS || (ts == k.lastTS && k.lastOrd == math.MaxUint32)) {
		s.outOfOrder.Add(1)
		return nil
	}
	var ord uint32
	if k.seen && ts == k.lastTS {
		ord = k.lastOrd + 1
	}
	k.seen, k.lastTS, k.lastOrd = true, ts, ord
	if k.covers(ts, ord, s.floor) {
		s.skipped.Add(1)
		return nil
	}
	entry := &messagingv1.ArchiveLogEntry{
		TimestampUnixNano: ts,
		Stream:            st,
		Ordinal:           ord,
		Data:              bytes.Clone(data),
		Split:             split,
	}
	select {
	case s.entries <- entry:
		return nil
	case <-s.ctx.Done():
		return fmt.Errorf("%w: %v", ErrStreamClosed, s.ctx.Err())
	}
}

// covers reports whether the key (ts, ord) is already archived: at or below the cursor, or, with
// no cursor, below floor (spec D8).
func (k *archiveKeys) covers(ts int64, ord uint32, floor int64) bool {
	if !k.hasCursor {
		return ts < floor
	}
	return ts < k.curTS || (ts == k.curTS && ord <= k.curOrd)
}

// OpenArchiveLogs starts one follow read of opts.ContainerID's whole log from opts' cursors and
// returns immediately. It costs two round trips — an inspect, for the framing mode and the
// metadata, then the log request — and starts nothing if either fails.
func (c *Client) OpenArchiveLogs(ctx context.Context, opts ArchiveReadOptions) (*ArchiveStream, error) {
	return c.openArchive(ctx, opts, true)
}

// DrainArchiveLogs is OpenArchiveLogs without follow: Entries() closes at the log's current end
// with a nil Err(). It streams, so a stopped container's gigabytes never collect in memory (D9).
func (c *Client) DrainArchiveLogs(ctx context.Context, opts ArchiveReadOptions) (*ArchiveStream, error) {
	return c.openArchive(ctx, opts, false)
}

func (c *Client) openArchive(ctx context.Context, opts ArchiveReadOptions, follow bool) (*ArchiveStream, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	res, err := c.sdk.ContainerInspect(ctx, opts.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return nil, archiveSDKError(opts.ContainerID, err)
	}
	// A nil Config means no TTY, exactly as for OpenLogs (D-33).
	tty := res.Container.Config != nil && res.Container.Config.Tty
	meta := archiveContainerFromSDK(&res.Container)
	body, err := c.sdk.ContainerLogs(ctx, opts.ContainerID, client.ContainerLogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Follow:     follow,
		Timestamps: true,                     // the reader parses the prefix; the key is built on it
		Since:      eventSince(opts.since()), // "" for 0: from the first line. Tail and Until stay unset
	})
	if err != nil {
		return nil, archiveSDKError(opts.ContainerID, err)
	}
	return newArchiveStream(ctx, body, tty, meta, opts), nil
}

// archiveSDKError maps an inspect or logs failure: NotFound is the container gone, anything else
// is the daemon, so the collector can tell a destroyed container from a down daemon (spec D11).
func archiveSDKError(id string, err error) error {
	if cerrdefs.IsNotFound(err) {
		return fmt.Errorf("%w: archive logs %s: %v", ErrContainerNotFound, id, err)
	}
	return fmt.Errorf("%w: archive logs %s: %v", ErrUnavailable, id, err)
}
