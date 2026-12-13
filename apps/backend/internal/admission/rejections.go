package admission

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/metrics"
	"github.com/asadawan01/frondro/packages/subjects"
)

// maxRejectionHosts bounds the per-host state (invariant 5, D9). It is not configuration: the
// NATS grants confine a host key to a credentialed host, so it trips only on misconfiguration.
const maxRejectionHosts = 1024

// rejectLogInterval is the per-host log limiter's window: "once per host per minute, with
// counts" (L1_DESIGN.md §6.6, D11). It is not a §5.1 key.
const rejectLogInterval = time.Minute

// RejectionsConfig configures NewRejections. Every field is optional.
type RejectionsConfig struct {
	Logger *slog.Logger        // nil → discard
	Now    func() time.Time    // nil → time.Now (the limiter's test seam)
	Total  *metrics.CounterVec // telemetry_rejected_total{host_id, reason}; nil → not exported (L1-M2-X06 D8)
}

// Rejection is one (host, reason) pair's lifetime count, as Snapshot returns it.
type Rejection struct {
	HostID string // Unattributed for D4/D9
	Reason Reason
	Count  uint64
}

// hostState is one host's counters and its limiter state (D11).
type hostState struct {
	counts   map[Reason]uint64 // lifetime, never evicted
	sinceLog uint64            // rejections since this host's previous line, inclusive
	lastLog  time.Time         // zero until the first line
}

// Rejections is the process's one rejection counter and per-host log limiter, shared by all
// three consumers (H1). It starts no goroutine and has no Stop (D11).
//
// Invariant 9: the limiter state is per host, so one host's flood never silences another's
// line, and the one shared lock covers only O(1) map work — the log write happens after it
// is released (R4).
type Rejections struct {
	log      *slog.Logger
	now      func() time.Time
	total    *metrics.CounterVec // nil → not exported
	maxHosts int

	mu    sync.Mutex
	hosts map[string]*hostState
	named int // non-Unattributed keys in hosts
}

// NewRejections builds the process's one counter. It performs no I/O and starts nothing.
func NewRejections(cfg RejectionsConfig) *Rejections {
	return newRejections(cfg, maxRejectionHosts)
}

func newRejections(cfg RejectionsConfig, maxHosts int) *Rejections {
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Rejections{log: log, now: now, total: cfg.Total, maxHosts: maxHosts, hosts: map[string]*hostState{}}
}

// Reject counts one rejection under (src.HostID, reason) and logs it at most once per host
// per rejectLogInterval (D11). Safe for concurrent use by all three consumers. The exported
// series under the final key moves after the lock is released, so the vector's own lock never
// nests inside this one (spec L1-M2-X06 D8).
//
// A host beyond the bound is counted under Unattributed, with the host named in the logged
// error; no count is ever evicted (D9). The line carries ids, ints and err only — never a
// payload byte (no-log-content-in-logs).
func (r *Rejections) Reject(src subjects.Telemetry, reason Reason, err error) {
	if err == nil {
		err = errors.New(string(reason))
	}
	now := r.now()
	key := src.HostID

	r.mu.Lock()
	st, known := r.hosts[key]
	if !known && key != Unattributed && r.named >= r.maxHosts {
		err = fmt.Errorf("%w (host %s beyond the %d-host bound)", err, key, r.maxHosts)
		key = Unattributed
		st, known = r.hosts[key]
	}
	if !known {
		st = &hostState{counts: map[Reason]uint64{}}
		r.hosts[key] = st
		if key != Unattributed {
			r.named++
		}
	}
	st.counts[reason]++
	st.sinceLog++
	emit := st.lastLog.IsZero() || now.Sub(st.lastLog) >= rejectLogInterval
	var n, total uint64
	if emit {
		n = st.sinceLog
		for _, c := range st.counts {
			total += c
		}
		st.sinceLog = 0
		st.lastLog = now
	}
	r.mu.Unlock()

	if r.total != nil {
		r.total.With(key, string(reason)).Inc()
	}
	if emit {
		r.log.Warn("telemetry rejected",
			logging.HostID(key), slog.String("kind", string(src.Kind)), slog.String("reason", string(reason)),
			slog.Uint64("rejected", n), slog.Uint64("rejected_total", total), slog.Any("error", err))
	}
}

// Count is the lifetime count for (hostID, reason).
func (r *Rejections) Count(hostID string, reason Reason) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if st, ok := r.hosts[hostID]; ok {
		return st.counts[reason]
	}
	return 0
}

// Snapshot returns every non-zero (host, reason) pair, sorted by host then reason. The
// exported telemetry_rejected_total{host_id, reason} carries the same counts, row for row
// (spec L1-M2-X06 D8).
func (r *Rejections) Snapshot() []Rejection {
	r.mu.Lock()
	out := make([]Rejection, 0, len(r.hosts))
	for host, st := range r.hosts {
		for reason, c := range st.counts {
			if c > 0 {
				out = append(out, Rejection{HostID: host, Reason: reason, Count: c})
			}
		}
	}
	r.mu.Unlock()
	slices.SortFunc(out, func(a, b Rejection) int {
		return cmp.Or(cmp.Compare(a.HostID, b.HostID), cmp.Compare(a.Reason, b.Reason))
	})
	return out
}
