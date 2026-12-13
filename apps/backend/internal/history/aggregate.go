package history

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
)

// The histogram and the export cover exactly the members a page would visit (D7). Members are
// time-disjoint (D16), so per-member counts over identical buckets add up without double counting.

// errExportCap is emit's answer to the row after the shared line cap.
var errExportCap = errors.New("history: export reached its line cap")

// window applies the spec §6.6 defaults: from is the earliest first_archived among the members, to
// is max(C0.last_archived + 1 ns, now). An effective from that is not before to is ErrInvalidRange.
func (s *Service) window(ch *chain, from, to *time.Time) (time.Time, time.Time, error) {
	var f, t time.Time
	if from != nil {
		f = *from
	} else {
		earliest := ch.members[0].FirstArchived
		for _, m := range ch.members {
			earliest = min(earliest, m.FirstArchived)
		}
		f = time.Unix(0, max(0, earliest)).UTC()
	}
	if to != nil {
		t = *to
	} else {
		t = time.Unix(0, ch.members[0].LastArchived).UTC()
		if ch.members[0].LastArchived < math.MaxInt64 {
			t = t.Add(time.Nanosecond)
		}
		if now := s.now().UTC(); now.After(t) {
			t = now
		}
	}
	if !f.Before(t) {
		return time.Time{}, time.Time{}, ErrInvalidRange
	}
	return f, t, nil
}

// outside reports a member whose [first, last] misses [from, to). The path container is never
// skipped: its record lags the store (R1).
func outside(i int, m Record, from, to time.Time) bool {
	return i > 0 && (m.LastArchived < from.UnixNano() || m.FirstArchived >= to.UnixNano())
}

// Histogram counts the chain newest member first, one Reader.Histogram each over the same from, to
// and buckets, under the D12 rule. A cut before member j sets ScannedTo to Cj's last line + 1 ns; a
// member's own ScannedTo ends the walk with that value.
func (s *Service) Histogram(ctx context.Context, u auth.User, req HistogramRequest) (Histogram, error) {
	ch, err := s.resolve(ctx, u, req.Query)
	if err != nil {
		return Histogram{}, err
	}
	from, to, err := s.window(ch, req.From, req.To)
	if err != nil {
		return Histogram{}, err
	}
	w := s.walker(ctx, u, req.Query, ch)
	h := Histogram{From: from, To: to}
	for i, m := range ch.members {
		if outside(i, m, from, to) {
			continue
		}
		if !w.may() {
			t := time.Unix(0, m.LastArchived).Add(time.Nanosecond).UTC()
			h.ScannedTo = &t
			break
		}
		w.calls++
		r, err := s.reader.Histogram(ctx, logstore.HistogramRequest{Caller: w.caller, Scope: w.scope(i), Filter: w.filter,
			From: from, To: to, Buckets: req.Buckets})
		if err != nil {
			return Histogram{}, err
		}
		if h.Buckets == nil {
			h.Step, h.Buckets = r.Step, append([]logstore.Bucket{}, r.Buckets...)
		} else {
			for j := range min(len(h.Buckets), len(r.Buckets)) {
				h.Buckets[j].Stdout += r.Buckets[j].Stdout
				h.Buckets[j].Stderr += r.Buckets[j].Stderr
			}
		}
		h.Total += r.Total
		if r.ScannedTo != nil {
			h.ScannedTo = scannedAt(r.ScannedTo)
			break
		}
	}
	return h, nil
}

// PreparedExport is an export whose chain and range are resolved, so the caller can name the file
// and answer HEAD before the first Reader call (spec §6.6).
type PreparedExport struct {
	s           *Service
	w           *walker
	From, To    time.Time
	ContainerID string // the path container
}

// PrepareExport reads the state and resolves the chain and the range; it makes no Reader call.
func (s *Service) PrepareExport(ctx context.Context, u auth.User, req ExportRequest) (*PreparedExport, error) {
	ch, err := s.resolve(ctx, u, req.Query)
	if err != nil {
		return nil, err
	}
	from, to, err := s.window(ch, req.From, req.To)
	if err != nil {
		return nil, err
	}
	return &PreparedExport{s: s, w: s.walker(ctx, u, req.Query, ch), From: from, To: to, ContainerID: ch.members[0].ID}, nil
}

// Run streams the chain's rows oldest member first through emit, one Reader.Export each, under one
// line cap and the time cap (D12). Reaching either ends the export with Truncated "lines" or
// "time" and a nil error; any other failure, emit's included, is returned with the lines so far.
func (e *PreparedExport) Run(ctx context.Context, emit func(Line) error) (ExportResult, error) {
	ectx, cancel := context.WithTimeoutCause(ctx, e.s.exportTime, errExportTime)
	defer cancel()
	n, ch := 0, e.w.ch
	timeUp := func() bool { return ctx.Err() == nil && errors.Is(context.Cause(ectx), errExportTime) }
	for i := ch.last(); i >= 0; i-- {
		m := ch.members[i]
		if outside(i, m, e.From, e.To) {
			continue
		}
		if timeUp() {
			return ExportResult{Lines: n, Truncated: "time"}, nil
		}
		_, truncated, err := e.s.reader.Export(ectx, logstore.ExportRequest{Caller: e.w.caller, Scope: e.w.scope(i), Filter: e.w.filter,
			From: e.From, To: e.To}, func(en logstore.Entry) error {
			if n >= e.s.exportMax {
				return errExportCap
			}
			if err := emit(Line{ContainerID: m.ID, Entry: en}); err != nil {
				return err
			}
			n++
			return nil
		})
		switch {
		case errors.Is(err, errExportCap), err == nil && truncated:
			return ExportResult{Lines: n, Truncated: "lines"}, nil
		case err != nil && timeUp():
			return ExportResult{Lines: n, Truncated: "time"}, nil
		case err != nil:
			return ExportResult{Lines: n}, err
		}
	}
	return ExportResult{Lines: n}, nil
}
