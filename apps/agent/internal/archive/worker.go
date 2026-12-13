package archive

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/agent/internal/docker"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
)

// worker is one admitted container's reader: the one goroutine that holds its read, from
// admission until it is drained or forgotten. It drains first when backfilling (a token, the
// rate), then follows while the container runs, reopening after an error with backoff. Its
// results are applied by settle under the collector's mutex, which is where the spec §6.4
// transition table lives for the worker rows.
type worker struct {
	c        *Collector
	id       string
	e        *entry // the entry it was spawned for; state read and written under c.mu
	backfill bool   // the next read is a drain
	counted  docker.ArchiveCounts
}

// readResult is how one read ended.
type readResult struct {
	opened    bool  // a stream was open
	notFound  bool  // the open said ErrContainerNotFound: the container is gone
	cancelled bool  // the worker's ctx ended: a destroy, or Close
	delivered bool  // at least one entry arrived
	clean     bool  // the read ended at a clean EOF with every entry acknowledged
	err       error // an open or read failure, retried with backoff
}

func (w *worker) run(ctx context.Context) {
	defer w.c.wg.Done()
	delay := retryMin
	for {
		res := w.read(ctx)
		if res.delivered || res.clean {
			delay = retryMin
		}
		wait, again := w.c.settle(w, res, delay)
		if !again {
			return
		}
		if res.err != nil {
			delay = grow(delay)
		}
		if wait > 0 && !sleep(ctx, wait) {
			w.c.settle(w, readResult{cancelled: true}, 0)
			return
		}
	}
}

// read is one archive read: a drain behind a token, or a follow, from the entry's cursors.
func (w *worker) read(ctx context.Context) readResult {
	c := w.c
	if w.backfill {
		select {
		case c.tokens <- struct{}{}:
		case <-ctx.Done():
			return readResult{cancelled: true}
		}
		// Released when the read ends, so a backoff holds no token (spec §6.4).
		defer func() { <-c.tokens }()
	}
	c.mu.Lock()
	opts := docker.ArchiveReadOptions{
		ContainerID: w.id, Stdout: w.e.cursors[0].state(), Stderr: w.e.cursors[1].state(), Floor: c.floor(), Buffer: readBuffer,
	}
	c.mu.Unlock()
	open := c.cfg.Engine.OpenArchiveLogs
	if w.backfill {
		open = c.cfg.Engine.DrainArchiveLogs
	}
	s, err := open(ctx, opts)
	if err != nil {
		switch {
		case ctx.Err() != nil:
			return readResult{cancelled: true}
		case errors.Is(err, docker.ErrContainerNotFound):
			return readResult{notFound: true}
		}
		return readResult{err: err}
	}
	c.mu.Lock()
	w.e.reading = true
	c.mu.Unlock()
	w.counted = docker.ArchiveCounts{}
	res := w.consume(ctx, s)
	_ = s.Close() // joins the reader, so its counts are final
	w.counted = c.addReadCounts(s.Counts(), w.counted)
	c.mu.Lock()
	w.e.reading = false
	c.mu.Unlock()
	res.opened = true
	return res
}

// consume batches s's entries and flushes each batch synchronously. While a flush retries,
// nothing reads Entries(), so the bounded channel stops the Docker read: the overflow policy.
func (w *worker) consume(ctx context.Context, s *docker.ArchiveStream) readResult {
	c := w.c
	b := newBatch(c.cfg.HostID, w.id, s.Container())
	var timer *time.Timer
	var due <-chan time.Time
	stopTimer := func() {
		if timer != nil {
			timer.Stop()
			timer, due = nil, nil
		}
	}
	defer stopTimer()
	flush := func() bool {
		stopTimer()
		if !w.flush(ctx, s, &b) {
			return false
		}
		w.counted = c.addReadCounts(s.Counts(), w.counted)
		return true
	}
	delivered := false
	for {
		select {
		case e, ok := <-s.Entries():
			if !ok {
				<-s.Done()
				if ctx.Err() != nil || !flush() {
					return readResult{cancelled: true, delivered: delivered}
				}
				err := s.Err()
				return readResult{delivered: delivered, clean: err == nil, err: err}
			}
			if !delivered {
				delivered = true
				c.mu.Lock()
				w.e.readAny = true
				c.mu.Unlock()
			}
			if w.backfill {
				// Burst = the rate ≥ MaxArchivePieceBytes ≥ any piece, so WaitN fails only on ctx.
				if err := c.limiter.WaitN(ctx, min(len(e.GetData()), c.limiter.Burst())); err != nil {
					return readResult{cancelled: true, delivered: true}
				}
			}
			if !b.fits(e) && !flush() {
				return readResult{cancelled: true, delivered: true}
			}
			b.add(e)
			if timer == nil {
				timer = time.NewTimer(MaxBatchDelay)
				due = timer.C
			}
		case <-due:
			if !flush() {
				return readResult{cancelled: true, delivered: delivered}
			}
		case <-ctx.Done():
			return readResult{cancelled: true, delivered: delivered}
		}
	}
}

// flush publishes b synchronously, retrying the same bytes under the same id at 1 s doubling to
// 30 s until a PubAck, and advances the cursors only then. false: ctx ended first and the batch
// was abandoned (D19).
func (w *worker) flush(ctx context.Context, s *docker.ArchiveStream, b *batch) bool {
	if len(b.entries) == 0 {
		return true
	}
	c := w.c
	out := &messagingv1.ArchiveLogBatch{
		SchemaVersion: schemaVersion, HostId: c.cfg.HostID, ContainerId: w.id,
		Container: s.Container(), Entries: b.entries,
	}
	id := msgID(out)
	delay := retryMin
	attempts := 0
	var pausedAt time.Time
	for {
		err := c.cfg.Transport.Publish(ctx, out, id)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			if attempts > 0 {
				c.addBackpressure(time.Since(pausedAt))
			}
			return false
		}
		attempts++
		if attempts == 1 {
			pausedAt = time.Now()
			// Counts and sizes on their own lines: no log content reaches a log (G2).
			count := len(b.entries)
			size := proto.Size(out)
			c.log.Warn("archive publish paused", logging.ContainerID(w.id),
				slog.Int("entry_count", count), slog.Int("batch_bytes", size), slog.Any("error", err))
		}
		if !sleep(ctx, delay) {
			c.addBackpressure(time.Since(pausedAt))
			return false
		}
		delay = grow(delay)
		c.addRetry()
	}
	if attempts > 0 {
		paused := time.Since(pausedAt)
		c.addBackpressure(paused)
		c.log.Info("archive publish resumed", logging.ContainerID(w.id),
			slog.Int("retries", attempts), slog.Int64("paused_ms", paused.Milliseconds()))
	}
	c.acked(w, b.entries)
	b.reset()
	return true
}

// settle applies how a read ended to the entry (spec §6.4's worker rows) and says whether the
// worker reads again, and after how long. Under the mutex; it does no I/O.
func (c *Collector) settle(w *worker, res readResult, backoff time.Duration) (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := w.e
	if c.closed || c.base.Err() != nil || c.entries[w.id] != e {
		return 0, false // Close: no transition, nothing counted
	}
	defer c.gaugesLocked()
	if res.opened {
		e.lastClean = res.clean
	}
	// A forgotten container's removal marker is queued here, after its last PubAck (A08 D5, D6).
	switch {
	case res.notFound: // treated as destroyed (D8, D9); its later destroy finds no entry
		c.forgetLocked(w.id, e, e.hadState || e.readAny)
		at := e.removedAt
		if at == 0 {
			at = time.Now().UnixNano() // seen gone
		}
		c.markLocked(w.id, e, at)
		c.admitLocked()
		return 0, false
	case e.destroyed:
		c.forgetLocked(w.id, e, !e.lastClean)
		c.markLocked(w.id, e, e.removedAt)
		c.admitLocked()
		return 0, false
	case res.cancelled:
		return 0, false
	case res.err != nil:
		level := slog.LevelDebug // the first failure of a streak is a Warn; its retries are not
		if backoff == retryMin {
			level = slog.LevelWarn
		}
		c.log.Log(c.base, level, "archive read failed", logging.ContainerID(w.id), slog.Bool("backfilling", w.backfill),
			slog.Duration("retry_in", backoff), slog.Any("error", res.err))
		return backoff, true
	}
	// A clean EOF with every entry acknowledged.
	if e.running {
		if e.phase == phaseBackfilling { // caught up: follow from the advanced cursors, no token
			e.phase, w.backfill = phaseFollowing, false
			return 0, true
		}
		return reopenDelay, true // a follow that ended before its die arrived (G5)
	}
	e.phase = phaseDrained
	if e.cancel != nil {
		e.cancel()
		e.cancel = nil
	}
	c.admitLocked()
	return 0, false
}

// acked advances the entry's cursors to the batch's last key per stream and counts the batch,
// once, on its PubAck (spec §6.2).
func (c *Collector) acked(w *worker, entries []*messagingv1.ArchiveLogEntry) {
	var data uint64
	var last [2]*messagingv1.ArchiveLogEntry
	for _, e := range entries {
		data += uint64(len(e.GetData()))
		if e.GetStream() == messagingv1.LogEntry_STREAM_STDERR {
			last[1] = e
		} else {
			last[0] = e
		}
	}
	lines := uint64(len(entries))
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, l := range last {
		if l != nil {
			w.e.cursors[i] = cursor{ts: l.GetTimestampUnixNano(), ord: l.GetOrdinal(), set: true}
		}
	}
	c.totals.LinesPublished += lines
	c.totals.BytesPublished += data
	c.cfg.Metrics.ArchiveLinesPublishedTotal.Add(lines)
	c.cfg.Metrics.ArchiveBytesPublishedTotal.Add(data)
}

// addReadCounts adds the read's drops since prev: out of order is a metric (D4), skipped is the
// expected resume overlap and only logged.
func (c *Collector) addReadCounts(now, prev docker.ArchiveCounts) docker.ArchiveCounts {
	ooo, skipped := now.OutOfOrder-prev.OutOfOrder, now.Skipped-prev.Skipped
	if ooo == 0 && skipped == 0 {
		return now
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.OutOfOrder += ooo
	c.totals.Skipped += skipped
	c.cfg.Metrics.ArchiveOutOfOrderTotal.Add(ooo)
	return now
}

func (c *Collector) addRetry() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totals.PublishRetries++
	c.cfg.Metrics.ArchivePublishRetriesTotal.Inc()
}

// addBackpressure accumulates container-nanoseconds; the counter receives whole-second deltas.
func (c *Collector) addBackpressure(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bpNanos += int64(d)
	whole := uint64(c.bpNanos / int64(time.Second)) //nolint:gosec // G115: a sum of non-negative durations
	if delta := whole - c.totals.BackpressureSeconds; delta > 0 {
		c.totals.BackpressureSeconds = whole
		c.cfg.Metrics.ArchiveBackpressureSecondsTotal.Add(delta)
	}
}
