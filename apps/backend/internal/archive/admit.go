package archive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The archive's reasons of archive_rejected_total, beside admission's identity reasons
// (invalid_subject, host_mismatch, container_mismatch). The backend's Reasons() is unchanged.
const (
	ReasonUndecodable      = "undecodable"
	ReasonMalformedBatch   = "malformed_batch"
	ReasonHostLimit        = "host_limit"
	ReasonRowInvalid       = "row_invalid"
	ReasonUnknownContainer = "unknown_container"
)

// errMalformedBatch is a batch whose shape archive.proto rules out (spec §6.1; A08 D2).
var errMalformedBatch = errors.New("archive: malformed batch")

// maxUnresolvedRanges bounds the skipped-sequence ranges awaiting a verdict (invariant 5); past
// it the oldest is forgotten, uncounted.
const maxUnresolvedRanges = 4096

type seqRange struct{ lo, hi uint64 }

// expiry is spec §6.6's exact count, owned by the dispatch goroutine and the info ticker under
// expMu. A first delivery past the expected next sequence skips some: each skipped sequence is
// either gone from OBS_ARCHIVE (below its FirstSeq: only max_age removes anything) and counted
// expired, or still in flight and redelivered later. The start fence's pending set that never
// came back is counted the same way, bounded by what FirstSeq shows is gone.
type expiry struct {
	next           uint64
	fence          bool
	p0             int
	startDelivered uint64
	startAckFloor  uint64
	seen           map[uint64]struct{}
	fenceMissing   int
	unresolved     []seqRange
}

// handle is the dispatch path (spec §6.1): metadata → expiry → parse → decode → match → shape →
// lane. It runs on the subscription's one dispatch goroutine and never waits on a lane; a
// rejection never reaches a lane or the store.
func (a *Archiver) handle(ctx context.Context, msg natsjs.Msg) {
	md, err := msg.Metadata()
	if err != nil {
		a.log.Error("archive message metadata unreadable", slog.Any("error", err))
		a.term(msg)
		return
	}
	a.onDelivery(ctx, md)
	gen := a.gen.Load()

	src, err := subjects.ParseArchive(msg.Subject())
	if err != nil {
		a.reject(msg, subjects.Telemetry{}, admission.ReasonInvalidSubject, err)
		return
	}
	var b messagingv1.ArchiveLogBatch
	if err := proto.Unmarshal(msg.Data(), &b); err != nil {
		a.reject(msg, src, ReasonUndecodable, fmt.Errorf("archive: %d bytes at stream_seq %d do not decode", len(msg.Data()), md.Sequence.Stream))
		return
	}
	if reason, err := admission.Match(src, b.GetHostId(), b.GetContainerId()); err != nil {
		a.reject(msg, src, reason, err)
		return
	}
	if err := shape(&b); err != nil {
		a.reject(msg, src, ReasonMalformedBatch, fmt.Errorf("%w at stream_seq %d: %v", errMalformedBatch, md.Sequence.Stream, err))
		return
	}
	if ctx.Err() != nil {
		return // abandoned: leave it unsettled; it redelivers
	}
	l := a.laneFor(src.HostID)
	if l == nil {
		a.reject(msg, src, ReasonHostLimit, fmt.Errorf("archive: host %s is beyond the %d-lane bound", src.HostID, a.maxHosts))
		return
	}
	l.push(&item{msg: msg, seq: md.Sequence.Stream, batch: &b, container: src.ContainerID, gen: gen})
}

// shape refuses what archive.proto rules out: entries with a removal time, neither, entries
// without the container, or an entry stream other than stdout and stderr ("never unspecified").
func shape(b *messagingv1.ArchiveLogBatch) error {
	es := b.GetEntries()
	switch {
	case len(es) > 0 && b.GetRemovedUnixNano() != 0:
		return errors.New("entries and a removal time")
	case len(es) == 0 && b.GetRemovedUnixNano() == 0:
		return errors.New("neither entries nor a removal time")
	case len(es) > 0 && b.GetContainer() == nil:
		return errors.New("entries without the container")
	}
	for i, e := range es {
		if s := e.GetStream(); s != messagingv1.LogEntry_STREAM_STDOUT && s != messagingv1.LogEntry_STREAM_STDERR {
			return fmt.Errorf("entry %d has stream %d", i, int32(s))
		}
	}
	return nil
}

func (a *Archiver) reject(msg natsjs.Msg, src subjects.Telemetry, reason admission.Reason, err error) {
	a.rej.Reject(src, reason, err)
	a.term(msg)
}

func (a *Archiver) term(msg natsjs.Msg) {
	if err := msg.Term(); err != nil {
		a.log.Debug("archive term failed", slog.Any("error", err))
	}
}

// laneFor returns the host's lane, creating it on the host's first admitted message; nil beyond
// maxHosts (D3).
func (a *Archiver) laneFor(host string) *lane {
	a.mu.Lock()
	defer a.mu.Unlock()
	if l, ok := a.lanes[host]; ok {
		return l
	}
	if len(a.lanes) >= a.maxHosts || a.runCtx == nil {
		return nil
	}
	l := newLane(a, host)
	a.lanes[host] = l
	a.laneWG.Add(2)
	go l.run(a.runCtx)
	go l.ioLoop(a.runCtx)
	return l
}

// onDelivery is the expiry check on every delivery, rejected ones included: they occupy stream
// sequences too.
func (a *Archiver) onDelivery(ctx context.Context, md *natsjs.MsgMetadata) {
	a.expMu.Lock()
	defer a.expMu.Unlock()
	e := &a.exp
	seq := md.Sequence.Stream
	if md.NumDelivered > 1 {
		if e.fence && seq <= e.startDelivered {
			e.seen[seq] = struct{}{}
		}
		e.forget(seq)
		return
	}
	if e.fence {
		e.fence = false
		e.fenceMissing = max(0, e.p0-len(e.seen))
		e.seen = nil
	}
	resolve := e.fenceMissing > 0
	if seq > e.next {
		e.add(seqRange{e.next, seq - 1})
		resolve = true
	}
	if seq >= e.next {
		e.next = seq + 1
	}
	if resolve {
		a.resolveLocked(ctx)
	}
}

// resolveLocked counts every skipped sequence now below OBS_ARCHIVE's FirstSeq as expired and
// raises the gap generation, so each affected stream's next line follows a gap row (D5). A
// failed STREAM.INFO leaves them for the info ticker.
func (a *Archiver) resolveLocked(ctx context.Context) {
	e := &a.exp
	if len(e.unresolved) == 0 && e.fenceMissing == 0 {
		return
	}
	ictx, cancel := context.WithTimeout(ctx, ioTimeout)
	info, err := a.stream.Info(ictx)
	cancel()
	if err != nil {
		a.log.Debug("stream info for the expiry check failed", slog.Any("error", err))
		return
	}
	first := info.State.FirstSeq
	var expired uint64
	if e.fenceMissing > 0 {
		if first > e.startAckFloor+1 {
			expired += min(uint64(e.fenceMissing), first-1-e.startAckFloor) //nolint:gosec // G115: a count ≥ 0
		}
		e.fenceMissing = 0
	}
	keep := e.unresolved[:0]
	for _, r := range e.unresolved {
		if r.lo < first {
			hi := min(r.hi, first-1)
			expired += hi - r.lo + 1
			if r.hi < first {
				continue
			}
			r.lo = first
		}
		keep = append(keep, r)
	}
	e.unresolved = keep
	if expired > 0 {
		a.m.ExpiredUnarchivedTotal.Add(expired)
		g := a.gen.Add(1)
		a.log.Warn("archive batches expired from OBS_ARCHIVE before they were archived",
			slog.Uint64("batches", expired), slog.Uint64("first_seq", first), slog.Uint64("gap_generation", g))
	}
}

func (e *expiry) add(r seqRange) {
	if n := len(e.unresolved); n > 0 && e.unresolved[n-1].hi+1 == r.lo {
		e.unresolved[n-1].hi = r.hi
		return
	}
	if len(e.unresolved) >= maxUnresolvedRanges {
		e.unresolved = e.unresolved[1:]
	}
	e.unresolved = append(e.unresolved, r)
}

// forget removes a redelivered sequence: it was in flight, not expired.
func (e *expiry) forget(seq uint64) {
	for i, r := range e.unresolved {
		if seq < r.lo || seq > r.hi {
			continue
		}
		switch {
		case r.lo == r.hi:
			e.unresolved = append(e.unresolved[:i], e.unresolved[i+1:]...)
		case seq == r.lo:
			e.unresolved[i].lo++
		case seq == r.hi:
			e.unresolved[i].hi--
		default:
			e.unresolved = append(e.unresolved[:i+1], e.unresolved[i:]...)
			e.unresolved[i] = seqRange{r.lo, seq - 1}
			e.unresolved[i+1] = seqRange{seq + 1, r.hi}
		}
		return
	}
}
