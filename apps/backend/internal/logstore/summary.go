package logstore

import (
	"context"
	"fmt"
	"strconv"

	"github.com/asadawan01/frondro/packages/subjects"
)

// maxSummaryHosts bounds the store-wide summary (invariant 5): the archiver's own host cap
// (packages/metrics catalogue, "verified subject hosts, at most 1024").
const maxSummaryHosts = 1024

// HostSummary is one host's rows in the store (spec L1-M9-W21 D7, D8).
type HostSummary struct {
	HostID      string // passes subjects.ValidateHostID
	First       int64  // min(_time), Unix ns
	Rows        uint64
	RowsLast24h uint64
}

// Summarizer reads the store-wide per-host totals. It holds one read slot and one
// LOGSTORE_QUERY_TIMEOUT deadline, as every Reader call does (D8, D16 of B24).
type Summarizer interface {
	Summary(ctx context.Context, caller string) ([]HostSummary, error)
}

var _ Summarizer = (*reader)(nil)

// SummarizerOf returns r's Summarizer, sharing its read pool; r must come from NewReader
// (anything else is ErrInvalidConfig). It is not part of Reader, so no other Reader
// implementation has to grow it (spec L1-M9-W21 D19).
func SummarizerOf(r Reader) (Summarizer, error) {
	rr, ok := r.(*reader)
	if !ok || rr == nil {
		return nil, fmt.Errorf("%w: the summarizer needs a Reader from NewReader", ErrInvalidConfig)
	}
	return rr, nil
}

// beginStoreWide is begin for a read that names no container: the caller's slot, at once or not
// at all, and the call's one deadline.
func (r *reader) beginStoreWide(ctx context.Context, caller string) (*request, func(), error) {
	return r.begin(ctx, caller, Scope{}, Filter{})
}

// Summary runs summaryQuery once. An empty store is an empty slice (spec §7 F6); a row that does
// not hold what the query asked for, or more than maxSummaryHosts rows, is ErrUnavailable.
func (r *reader) Summary(ctx context.Context, caller string) ([]HostSummary, error) {
	if caller == "" {
		return nil, invalid("no caller")
	}
	q, done, err := r.beginStoreWide(ctx, caller)
	if err != nil {
		return nil, err
	}
	defer done()
	out := []HostSummary{}
	err = q.query(summaryQuery(), func(m map[string]string) error {
		if len(out) >= maxSummaryHosts {
			return fmt.Errorf("%w: query: more than %d hosts in the summary", ErrUnavailable, maxSummaryHosts)
		}
		first, errT := parseTime(m["first"])
		rows, errR := strconv.ParseUint(m["rows"], 10, 64)
		r24, errD := strconv.ParseUint(m["rows_24h"], 10, 64)
		if subjects.ValidateHostID(m["host_id"]) != nil || errT != nil || errR != nil || errD != nil {
			return malformed("summary row")
		}
		out = append(out, HostSummary{HostID: m["host_id"], First: first, Rows: rows, RowsLast24h: r24})
		return nil
	})
	if err != nil {
		return nil, q.fail(err)
	}
	return out, nil
}
