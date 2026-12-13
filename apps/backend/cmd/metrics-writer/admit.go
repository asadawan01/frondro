package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/asadawan01/frondro/apps/backend/internal/admission"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// handle is the dispatch path (D22): metadata → loss accounting → held sequence → parse → decode
// → match → shape → lane. It runs on the consume's one dispatch goroutine and never waits on a
// lane; a rejection is Termed at once and never reaches a lane or the store.
func (w *writer) handle(ctx context.Context, msg natsjs.Msg) {
	md, err := msg.Metadata()
	if err != nil {
		w.log.Error("metrics message metadata unreadable", slog.Any("error", err))
		w.term(msg)
		return
	}
	w.onDelivery(md)
	if ctx.Err() != nil || w.abandoned.Load() {
		return // stopping: leave it unsettled; it redelivers
	}
	seq := md.Sequence.Stream
	if !w.hold(seq) {
		return // a copy of a sequence a lane holds: the held copy settles it (D26)
	}
	src, err := subjects.ParseMetrics(msg.Subject())
	if err != nil {
		w.reject(msg, seq, subjects.Telemetry{}, admission.ReasonInvalidSubject, err)
		return
	}
	var b messagingv1.ContainerMetricsBatch
	if err := proto.Unmarshal(msg.Data(), &b); err != nil {
		w.reject(msg, seq, src, ReasonUndecodable, fmt.Errorf("metrics-writer: %d bytes at stream_seq %d do not decode", len(msg.Data()), seq))
		return
	}
	if reason, err := admission.Match(src, b.GetHostId(), ""); err != nil {
		w.reject(msg, seq, src, reason, err)
		return
	}
	if err := shape(&b); err != nil {
		w.reject(msg, seq, src, ReasonMalformedBatch, fmt.Errorf("metrics-writer: malformed batch at stream_seq %d: %w", seq, err))
		return
	}
	l, stopping := w.laneFor(src.HostID)
	switch {
	case stopping:
		w.release(seq) // a new host's batch during the drain: it redelivers to the next run
		return
	case l == nil:
		w.reject(msg, seq, src, ReasonHostLimit, fmt.Errorf("metrics-writer: host %s is beyond the %d-lane bound", src.HostID, w.t.MaxHosts))
		return
	}
	c := convert(src.HostID, &b)
	if c.invalid > 0 {
		w.m.SamplesDroppedTotal.With(dropInvalid).Add(uint64(c.invalid)) //nolint:gosec // G115: a count ≥ 0
		for _, r := range c.refused {
			l.log.Warn("metrics series refused before import", logging.ContainerID(r.containerID), slog.String("series", r.series),
				slog.Uint64("stream_seq", seq), slog.Any("error", r.err))
		}
	}
	l.push(&item{msg: msg, seq: seq, resolutionMs: b.GetResolutionMs(), conv: c})
}

func (w *writer) reject(msg natsjs.Msg, seq uint64, src subjects.Telemetry, reason admission.Reason, err error) {
	w.release(seq)
	w.rej.Reject(src, reason, err)
	w.term(msg)
}

func (w *writer) term(msg natsjs.Msg) {
	if err := msg.Term(); err != nil {
		w.log.Debug("metrics term failed", slog.Any("error", err))
	}
}

// laneFor returns the host's lane, creating it on the host's first admitted batch; nil beyond
// MaxHosts. Once Stop has begun no lane is created, and stopping is true.
func (w *writer) laneFor(host string) (l *lane, stopping bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if l, ok := w.lanes[host]; ok {
		return l, false
	}
	switch {
	case w.stopped || w.runCtx == nil:
		return nil, true
	case len(w.lanes) >= w.t.MaxHosts:
		return nil, false
	}
	l = newLane(w, host)
	w.lanes[host] = l
	w.laneWG.Add(2)
	go l.run(w.runCtx)
	go l.ioLoop(w.runCtx)
	return l, false
}

// onDelivery runs the loss accountant on every delivery, rejected ones included: they occupy
// stream sequences too.
func (w *writer) onDelivery(md *natsjs.MsgMetadata) {
	w.lossMu.Lock()
	lost := w.loss.delivery(w.now(), md.Sequence.Stream, md.NumDelivered)
	w.lossMu.Unlock()
	w.countLost(lost)
}

// lossTick resolves every range and the start-pending set whose horizon has passed.
func (w *writer) lossTick() {
	w.lossMu.Lock()
	lost := w.loss.tick(w.now())
	w.lossMu.Unlock()
	w.countLost(lost)
}

func (w *writer) countLost(lost []seqRange) {
	for _, r := range lost {
		n := r.hi - r.lo + 1
		if r.startPending {
			n = r.count
		}
		if n == 0 {
			continue
		}
		w.m.BatchesDroppedTotal.Add(n)
		w.log.Warn("metrics batches discarded by OBS_METRICS before they were stored",
			slog.Uint64("batches", n), slog.Uint64("from_seq", r.lo), slog.Uint64("to_seq", r.hi), slog.Bool("start_pending", r.startPending))
	}
}

// seqRange is skipped stream sequences [lo, hi], resolved at deadline; or, with startPending, the
// count of start-pending batches never redelivered.
type seqRange struct {
	lo, hi       uint64
	deadline     time.Time
	startPending bool
	count        uint64
}

// lossAccountant is D4's count from delivery metadata alone (§6.7): a first delivery past the
// expected next sequence opens a range of sequences each either gone from OBS_METRICS or in
// flight, and an in-flight one is redelivered within AckWait; whatever is not redelivered by the
// horizon is counted. The start-pending set (CONSUMER.INFO's NumAckPending at start) is resolved
// the same way: whatever of it is not redelivered by the horizon was removed by the stream.
type lossAccountant struct {
	next, startDelivered uint64
	p0                   int
	seenStart            map[uint64]struct{}
	startDeadline        time.Time
	startDone            bool
	ranges               []seqRange
	horizon              time.Duration
	maxRanges            int
}

func newLossAccountant(delivered uint64, numAckPending int, now time.Time, t tuning) lossAccountant {
	h := t.AckWait + t.LossMargin
	return lossAccountant{next: delivered + 1, startDelivered: delivered, p0: numAckPending, seenStart: map[uint64]struct{}{},
		startDeadline: now.Add(h), horizon: h, maxRanges: t.MaxUnresolvedRanges}
}

// delivery accounts one delivery; it returns any range resolved early at the range bound.
func (a *lossAccountant) delivery(now time.Time, seq, numDelivered uint64) []seqRange {
	if numDelivered > 1 {
		if !a.startDone && seq <= a.startDelivered && now.Before(a.startDeadline) {
			a.seenStart[seq] = struct{}{}
		}
		a.forget(seq)
		return nil
	}
	var lost []seqRange
	if seq > a.next {
		lost = a.add(seqRange{lo: a.next, hi: seq - 1, deadline: now.Add(a.horizon)})
	}
	if seq >= a.next {
		a.next = seq + 1
	}
	return lost
}

// tick resolves every range past its deadline, and the start-pending set once its horizon passes.
func (a *lossAccountant) tick(now time.Time) []seqRange {
	var lost []seqRange
	keep := a.ranges[:0]
	for _, r := range a.ranges {
		if now.Before(r.deadline) {
			keep = append(keep, r)
		} else {
			lost = append(lost, r)
		}
	}
	a.ranges = keep
	if !a.startDone && !now.Before(a.startDeadline) {
		a.startDone = true
		if missing := a.p0 - len(a.seenStart); missing > 0 {
			lost = append(lost, seqRange{startPending: true, count: uint64(missing), hi: a.startDelivered}) //nolint:gosec // G115: > 0
		}
		a.seenStart = nil
	}
	return lost
}

// add appends r, merging it with a contiguous last range (the later deadline wins). At the bound
// the oldest range is resolved now, counted, never forgotten.
func (a *lossAccountant) add(r seqRange) []seqRange {
	if n := len(a.ranges); n > 0 && a.ranges[n-1].hi+1 == r.lo {
		a.ranges[n-1].hi, a.ranges[n-1].deadline = r.hi, r.deadline
		return nil
	}
	var lost []seqRange
	if len(a.ranges) >= a.maxRanges {
		lost = append(lost, a.ranges[0])
		a.ranges = a.ranges[1:]
	}
	a.ranges = append(a.ranges, r)
	return lost
}

// forget removes a redelivered sequence: it was in flight, not lost.
func (a *lossAccountant) forget(seq uint64) {
	for i, r := range a.ranges {
		if seq < r.lo || seq > r.hi {
			continue
		}
		switch {
		case r.lo == r.hi:
			a.ranges = append(a.ranges[:i], a.ranges[i+1:]...)
		case seq == r.lo:
			a.ranges[i].lo++
		case seq == r.hi:
			a.ranges[i].hi--
		default:
			a.ranges = append(a.ranges[:i+1], a.ranges[i:]...)
			a.ranges[i] = seqRange{lo: r.lo, hi: seq - 1, deadline: r.deadline}
			a.ranges[i+1] = seqRange{lo: seq + 1, hi: r.hi, deadline: r.deadline}
		}
		return
	}
}
