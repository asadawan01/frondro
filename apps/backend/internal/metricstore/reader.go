package metricstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// reader.go is the two-tier Reader (L2_SCOPE.md §3.4.9; spec L2-M2-B05 §6.4–§6.5): one chart's
// columns from the raw and rollup tiers, joined at the host's rollup watermark into uniform arrays,
// so a chart is continuous across the seam and only zoom detail older than the raw retention is
// coarser. It reads the host's OBS_METRICS_STATE document through StateSource and the stores through
// Querier, and builds every query with the typed builder.

// StateSource reads one host's OBS_METRICS_STATE document (D-184). A host with none is an empty
// document naming it, never an error. natsstate.New is the binary's; metricstorefake.State the tests'.
type StateSource interface {
	MetricsState(ctx context.Context, hostID string) (*messagingv1.MetricsState, error)
}

// The reader's errors, beside the client's.
var (
	ErrStateUnavailable = errors.New("metricstore: metrics state unavailable") // the direct get failed, did not decode, or named another host
	ErrNotRecorded      = errors.New("metricstore: container not recorded")    // no document, no record, or a record with no sample (D9)
)

// The REST and MCP bounds (D10); validation rejects, never clamps.
const (
	MinPoints     = 10
	MaxPoints     = 1000
	DefaultPoints = 300
	MaxRange      = 366 * 24 * time.Hour
	rawEdgeGuard  = time.Hour // B03 D20's RollupRetentionGuard (D22)
	heldWindow    = 366 * 24 * time.Hour
	heldStep      = 24 * time.Hour
	// SettleLag is how far the settled edge trails now: E = min(to, now − SettleLag). It is also the
	// latency_offset the reader pins, which equals the store's default -search.latencyOffset, so no
	// query_range point the reader asks for is one VictoriaMetrics overwrites (spec L2-M2-B08 D1, D9).
	SettleLag = 30 * time.Second
)

// ReaderConfig is the writer's settings the tier rule needs (HistoryConfig's).
type ReaderConfig struct {
	RawRetention     time.Duration    // HistoryConfig.RawRetention
	RollupResolution time.Duration    // HistoryConfig.RollupResolution
	Now              func() time.Time // nil → time.Now
}

// Reader is the process's one two-tier reader: it holds no lock and no cache, and its store calls
// take the Querier's per-tier slots (D24).
type Reader struct {
	q   Querier
	st  StateSource
	cfg ReaderConfig
}

// NewReader: nil q or st, or a config outside HistoryFromEnv's ranges, is ErrInvalidConfig.
func NewReader(q Querier, st StateSource, cfg ReaderConfig) (*Reader, error) {
	switch {
	case q == nil || st == nil:
		return nil, fmt.Errorf("%w: the reader needs a querier and a state source", ErrInvalidConfig)
	case !validRawRetention(cfg.RawRetention):
		return nil, fmt.Errorf("%w: %s must be from 1d to 100y", ErrInvalidConfig, EnvRawRetention)
	case !validRollupResolution(cfg.RollupResolution):
		return nil, fmt.Errorf("%w: %s must be a whole number of minutes from 1m to 60m", ErrInvalidConfig, EnvRollupResolution)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Reader{q: q, st: st, cfg: cfg}, nil
}

// Value is one chart value; OK false is a gap (JSON null).
type Value struct {
	V  float64
	OK bool
}

// Segment is one tier's contiguous run of points, (From, To].
type Segment struct {
	From, To time.Time
	Tier     Tier
	Err      error // nil: rendered; else the tier's error, and every point of the segment is null
}

// History is one chart: n uniform points, all columns of length n.
type History struct {
	Step                           time.Duration
	Settled                        time.Time   // E = min(to, now − SettleLag), UTC: a point after it was not read and is null (B08 D1)
	Times                          []time.Time // window ends, the step multiples in (from, to] (D23; B08 D2)
	Segments                       []Segment   // 1 or 2 per tier run; more when a chain member's tier could not be read (spec L2-M4-B10 D7); rollup first; contiguous
	CPUPercentAvg, CPUPercentMax   []Value     // percent of one CPU
	MemoryBytesAvg, MemoryBytesMax []Value
	MemoryLimitBytes               []Value
	NetworkRxBytesPerSecond        []Value
	NetworkTxBytesPerSecond        []Value
	OnlineCPUs                     []Value
}

// ContainerRecord is the metrics document's record of one container.
type ContainerRecord struct{ LastSeenUnixNano, RemovedUnixNano int64 }

// ---- the columns (§6.4): the writer's names (convert.go, rollup.go; D-209)

type column int

const (
	colCPUAvg column = iota
	colCPUMax
	colMemAvg
	colMemMax
	colLimit
	colRx
	colTx
	colCPUs
	numColumns
)

const (
	seriesCPU     = "container_cpu_usage_seconds_total"
	seriesCPUPeak = "container_cpu_usage_peak_percent"
	seriesMem     = "container_memory_working_set_bytes"
	seriesMemPeak = "container_memory_working_set_peak_bytes"
	seriesMemAvg  = "container_memory_working_set_bytes:avg"
	seriesMemMax  = "container_memory_working_set_bytes:max"
	seriesLimit   = "container_spec_memory_limit_bytes"
	seriesRx      = "container_network_receive_bytes_total"
	seriesTx      = "container_network_transmit_bytes_total"
	seriesCPUs    = "container_online_cpus"
)

// columnQuery is one typed query and the column its values land in; a max column's queries are
// candidates (D2).
type columnQuery struct {
	fn    Func
	name  string
	col   column
	scale float64
}

// The queries in order, one at a time per tier (D24): 10 raw, 8 rollup.
var (
	rawQueries = []columnQuery{
		{Rate, seriesCPU, colCPUAvg, 100},
		{RateMax, seriesCPU, colCPUMax, 100},
		{MaxOverTime, seriesCPUPeak, colCPUMax, 1},
		{AvgOverTime, seriesMem, colMemAvg, 1},
		{MaxOverTime, seriesMem, colMemMax, 1},
		{MaxOverTime, seriesMemPeak, colMemMax, 1},
		{LastOverTime, seriesLimit, colLimit, 1},
		{Rate, seriesRx, colRx, 1},
		{Rate, seriesTx, colTx, 1},
		{LastOverTime, seriesCPUs, colCPUs, 1},
	}
	rollupQueries = []columnQuery{
		{Rate, seriesCPU, colCPUAvg, 100},
		{MaxOverTime, seriesCPUPeak, colCPUMax, 1},
		{AvgOverTime, seriesMemAvg, colMemAvg, 1},
		{MaxOverTime, seriesMemMax, colMemMax, 1},
		{LastOverTime, seriesLimit, colLimit, 1},
		{Rate, seriesRx, colRx, 1},
		{Rate, seriesTx, colTx, 1},
		{LastOverTime, seriesCPUs, colCPUs, 1},
	}
)

// ---- the plan (D21–D23): a pure function, tested inside the package (T1)

// planInput is what the plan reads: the request, the host's document and the configuration.
type planInput struct {
	from, to         time.Time
	points           int
	resolution       time.Duration // the host's newest resolution_ms
	watermark        int64         // rollup_watermark_unix_nano; 0 = none rolled yet
	now              time.Time
	rawRetention     time.Duration
	rollupResolution time.Duration
}

// rangePlan is the step, the first point (Unix seconds), the point count and the number of leading
// rollup points (0: raw only; n: rollup only).
type rangePlan struct {
	step  time.Duration
	first int64
	n, k  int
}

// ladder is D21's clean steps; past a day, whole days.
var ladder = []time.Duration{time.Second, 2 * time.Second, 5 * time.Second, 10 * time.Second, 15 * time.Second, 30 * time.Second,
	time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute, 30 * time.Minute,
	time.Hour, 2 * time.Hour, 3 * time.Hour, 6 * time.Hour, 12 * time.Hour, 24 * time.Hour}

// atLeast is the smallest ladder value ≥ d.
func atLeast(d time.Duration) time.Duration {
	for _, s := range ladder {
		if s >= d {
			return s
		}
	}
	const day = 24 * time.Hour
	return (d + day - 1) / day * day // d ≤ ~50 d here: no overflow
}

// next is the ladder value after s.
func next(s time.Duration) time.Duration {
	for _, l := range ladder {
		if l > s {
			return l
		}
	}
	return s + 24*time.Hour
}

// ceilDiv is ⌈a/b⌉ for a ≥ 0, b > 0, without a + b − 1 (to may be near MaxInt64 ns).
func ceilDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 {
		q++
	}
	return q
}

// pick is D21 with B08 D2's floor grid: the smallest ladder step ≥ max(span ÷ points, floor) whose
// window ends, the step multiples in (from, to], fit in points; stepping up until they do. n may be
// 0 when the span is shorter than one step (B08 D4). first is in Unix seconds.
func pick(fromNs, toNs int64, points int, floor time.Duration) (s time.Duration, first int64, n int) {
	for s = atLeast(max(time.Duration((toNs-fromNs)/int64(points)), floor)); ; s = next(s) {
		q0, q1 := fromNs/int64(s), toNs/int64(s) // floor: no window end after to (B08 D2; was ⌈to⌉)
		if q1-q0 <= int64(points) {
			sec := int64(s / time.Second)
			return s, (q0 + 1) * sec, int(q1 - q0)
		}
	}
}

// plan is D21 then D22: the step at the host's floor, then the tier rule, which may raise the
// floor to the rollup resolution and pick again so the arrays stay uniform.
func plan(in planInput) rangePlan {
	fromNs, toNs := in.from.UnixNano(), in.to.UnixNano()
	floor := max(2*time.Second, 2*in.resolution) // B08 D5: a window spans about two samples; was max(1s, resolution)
	s, first, n := pick(fromNs, toNs, in.points, floor)
	p := rangePlan{step: s, first: first, n: n}
	if in.watermark <= 0 {
		return p
	}
	w := in.watermark / int64(time.Second) // a point t (whole seconds) is ≤ W iff t ≤ ⌊W⌋
	edge := in.now.Add(-in.rawRetention + rawEdgeGuard)
	if first > w || (s < in.rollupResolution && !in.from.Before(edge)) {
		return p
	}
	if s < in.rollupResolution {
		s, first, n = pick(fromNs, toNs, in.points, max(floor, in.rollupResolution))
		p = rangePlan{step: s, first: first, n: n}
	}
	if first <= w {
		p.k = int(min(int64(n), (w-first)/int64(s/time.Second)+1))
	}
	return p
}

// ---- Range and RangeChain

// Range is one chart: one state read, then each tier's queries (D24). Errors: ErrInvalidRequest
// (bounds, scope, caller; before any I/O), ErrStateUnavailable, ErrNotRecorded, ErrBusy, errors.Join
// of every segment's error when all failed, or the context's own error. Points after the settled
// edge E = min(to, now − SettleLag) are not read and are null; History.Settled reports E. A range
// shorter than one step has zero points (B08 D1, D4, D6). It is RangeChain of one member (spec
// L2-M4-B10 D2).
func (r *Reader) Range(ctx context.Context, caller string, scope Scope, from, to time.Time, points int) (History, error) {
	return r.RangeChain(ctx, caller, []Member{{Scope: scope}}, from, to, points)
}

// MaxMembers is the most chain members one RangeChain reads (spec L2-M4-B10 D5); equal to
// history's maxChainMembers.
const MaxMembers = 32

// Member is one container of a chain read (spec L2-M4-B10 D3).
type Member struct {
	Scope Scope
	// Since is the container's start (creation, else first archived): a newer member's Since bounds
	// this one's points from above; the oldest member's Since is not used.
	Since time.Time
}

// RangeChain is Range over a chain, newest member first (spec L2-M4-B10 D2–D9): one state read, one
// now, one plan; grid point t belongs to the newest member whose Since is before t, the oldest
// taking the rest; each member's owned, settled points are read by its own tier queries, every one
// pinned to that member's Scope; members are read one after another, newest first, each member's
// tier parts concurrently. A member with no record or no sample is not queried and its points are
// null; none recorded is ErrNotRecorded. A failed member-tier read is its own Segment with Err; the
// call fails only when every attempted read failed, or when a read was busy and no member other
// than a busy one was read (so a chain of one is Range exactly).
func (r *Reader) RangeChain(ctx context.Context, caller string, members []Member, from, to time.Time, points int) (History, error) {
	if len(members) == 0 || len(members) > MaxMembers {
		return History{}, invalid("chain members")
	}
	if err := validateRange(caller, members[0].Scope, from, to, points); err != nil {
		return History{}, err
	}
	if err := validateMembers(members); err != nil {
		return History{}, err
	}
	doc, err := r.state(ctx, members[0].Scope.HostID)
	if err != nil {
		return History{}, err
	}
	recorded := make([]bool, len(members))
	anyRecorded := false
	for i, m := range members {
		rec := record(doc, m.Scope.ContainerID)
		recorded[i] = rec != nil && rec.GetLastSeenUnixNano() != 0
		anyRecorded = anyRecorded || recorded[i]
	}
	if !anyRecorded {
		return History{}, ErrNotRecorded
	}
	now := r.cfg.Now() // once: the tier rule and the settled edge read the same now (B08 D1)
	p := plan(planInput{from: from, to: to, points: points, resolution: time.Duration(doc.GetResolutionMs()) * time.Millisecond,
		watermark: doc.GetRollupWatermarkUnixNano(), now: now, rawRetention: r.cfg.RawRetention,
		rollupResolution: r.cfg.RollupResolution})
	edge := to
	if c := now.Add(-SettleLag); c.Before(edge) {
		edge = c
	}
	sec := int64(p.step / time.Second)
	settled := 0                        // the grid points ≤ edge: a prefix (B08 D6)
	if e := edge.Unix(); e >= p.first { // Unix floors: edge is after the epoch
		settled = int(min(int64(p.n), (e-p.first)/sec+1))
	}
	point := func(j int) time.Time { return time.Unix(p.first+int64(j)*sec, 0) }

	// Owner ranges [lo_i, hi_i) over the grid (D3): contiguous, the oldest member leftmost.
	lo, hi := make([]int, len(members)), make([]int, len(members))
	for j := range p.n {
		t := point(j).UnixNano()
		i := 0
		for i < len(members)-1 && t <= members[i].Since.UnixNano() {
			i++
		}
		if hi[i] == 0 {
			lo[i] = j
		}
		hi[i] = j + 1
	}

	type part struct {
		tier    Tier
		off, n  int
		queries []columnQuery
	}
	var parts []part
	if p.k > 0 {
		parts = append(parts, part{tier: Rollup, off: 0, n: p.k, queries: rollupQueries})
	}
	if p.k < p.n {
		parts = append(parts, part{tier: Raw, off: p.k, n: p.n - p.k, queries: rawQueries})
	}
	// piece is one member's run of one part: [start, end) grid indices, its read's columns and error.
	type piece struct {
		tier       Tier
		start, end int
		read       bool
		cols       [numColumns][]Value
		err        error
	}
	pieces := make([][]*piece, len(members)) // per member, per part (nil: the member owns none of it)
	for i := range members {
		pieces[i] = make([]*piece, len(parts))
		for k, pt := range parts {
			s, e := max(lo[i], pt.off), min(hi[i], pt.off+pt.n)
			if s >= e {
				continue
			}
			pieces[i][k] = &piece{tier: pt.tier, start: s, end: e}
		}
	}

	readOK := make([]bool, len(members))
	for i, m := range members { // newest first, one member at a time (D5)
		var wg sync.WaitGroup
		for k, pc := range pieces[i] {
			if pc == nil || !recorded[i] {
				continue // an unrecorded member: no query, its points null, its piece ok (D9)
			}
			rs := min(pc.end, settled) - pc.start // the piece's settled points
			if rs <= 0 {
				continue // no goroutine, no query, no error: all null (B08 D6, D7)
			}
			pc.read = true
			wg.Add(1)
			go func() {
				defer wg.Done()
				start := point(pc.start)
				pc.cols, pc.err = r.segment(ctx, caller, parts[k].tier, parts[k].queries, RangeQuery{Scope: m.Scope, Window: p.step, Step: p.step,
					Start: start, End: start.Add(time.Duration(rs-1) * p.step), PinLatencyOffset: true}, pc.end-pc.start, rs)
			}()
		}
		wg.Wait()
		if err := ctx.Err(); err != nil { // D8: the request's own deadline
			earlier := slices.Contains(readOK[:i], true)
			if errors.Is(err, context.Canceled) || !earlier {
				return History{}, err
			}
			for _, rest := range pieces[i:] {
				for _, pc := range rest {
					if pc != nil {
						pc.read, pc.err = true, context.DeadlineExceeded
					}
				}
			}
			break
		}
		for _, pc := range pieces[i] {
			readOK[i] = readOK[i] || (pc != nil && pc.read && pc.err == nil)
		}
	}

	h := History{Step: p.step, Settled: edge.UTC(), Times: make([]time.Time, p.n)}
	for i := range h.Times {
		h.Times[i] = point(i).UTC()
	}
	var all [numColumns][]Value
	for c := range all {
		all[c] = make([]Value, p.n)
	}
	var errs []error
	attempted, busyOnly := 0, true // busyOnly: every member read ok is also a member with a busy read
	var busy error
	for i := range members {
		memberBusy := false
		for _, pc := range pieces[i] {
			if pc == nil || !pc.read {
				continue
			}
			attempted++
			if pc.err != nil {
				errs = append(errs, pc.err)
				if errors.Is(pc.err, ErrBusy) {
					memberBusy = true
					if busy == nil {
						busy = pc.err
					}
				}
				continue
			}
			for c := range all {
				copy(all[c][pc.start:], pc.cols[c])
			}
		}
		if readOK[i] && !memberBusy {
			busyOnly = false
		}
	}
	switch {
	case busy != nil && busyOnly: // no member but a busy one was read: today's whole-call busy (D8)
		return History{}, busy
	case attempted > 0 && len(errs) == attempted: // zero attempted reads is a zero-point success (B08 D4, D6)
		return History{}, errors.Join(errs...)
	}
	// Segments (D7): each part cut at member boundaries, oldest first; adjacent ok pieces of one tier merge.
	for k := range parts {
		for i := len(members) - 1; i >= 0; i-- {
			pc := pieces[i][k]
			if pc == nil {
				continue
			}
			seg := Segment{From: point(pc.start).UTC().Add(-p.step), To: point(pc.end - 1).UTC(), Tier: pc.tier, Err: pc.err}
			if n := len(h.Segments); n > 0 && seg.Err == nil && h.Segments[n-1].Err == nil && h.Segments[n-1].Tier == seg.Tier {
				h.Segments[n-1].To = seg.To
				continue
			}
			h.Segments = append(h.Segments, seg)
		}
	}
	// D2: a max is never below its avg, and null only when every candidate is.
	for _, mx := range [][2]column{{colCPUMax, colCPUAvg}, {colMemMax, colMemAvg}} {
		for i, avg := range all[mx[1]] {
			if m := all[mx[0]][i]; avg.OK && (!m.OK || m.V < avg.V) {
				all[mx[0]][i] = avg
			}
		}
	}
	h.CPUPercentAvg, h.CPUPercentMax = all[colCPUAvg], all[colCPUMax]
	h.MemoryBytesAvg, h.MemoryBytesMax = all[colMemAvg], all[colMemMax]
	h.MemoryLimitBytes, h.NetworkRxBytesPerSecond, h.NetworkTxBytesPerSecond, h.OnlineCPUs = all[colLimit], all[colRx], all[colTx], all[colCPUs]
	return h, nil
}

// validateMembers is RangeChain's member check (no I/O): one host, valid and distinct scopes, and
// every Since but the oldest's after the epoch and strictly decreasing (spec L2-M4-B10 §6.2).
func validateMembers(members []Member) error {
	seen := make(map[string]bool, len(members))
	for i, m := range members {
		if err := m.Scope.Validate(); err != nil {
			return err
		}
		switch {
		case m.Scope.HostID != members[0].Scope.HostID || seen[m.Scope.ContainerID]:
			return invalid("chain members")
		case i <= len(members)-2 && !m.Since.After(time.Unix(0, 0)):
			return invalid("chain members")
		case i >= 1 && i <= len(members)-2 && !m.Since.Before(members[i-1].Since):
			return invalid("chain members")
		}
		seen[m.Scope.ContainerID] = true
	}
	return nil
}

// segment runs one tier's queries sequentially, stopping at the first error (D24), and places the
// values on the segment's grid (D26): its first settled points only, so a store that answers past
// base.End still leaves the unsettled points null (B08 D6).
func (r *Reader) segment(ctx context.Context, caller string, tier Tier, queries []columnQuery, base RangeQuery, n, settled int) ([numColumns][]Value, error) {
	var cols [numColumns][]Value
	for c := range cols {
		cols[c] = make([]Value, n)
	}
	firstMs, stepMs := base.Start.UnixMilli(), base.Step.Milliseconds()
	for _, cq := range queries {
		q := base
		q.Func, q.Name = cq.fn, cq.name
		series, err := r.q.QueryRange(ctx, caller, tier, q)
		if err != nil {
			return cols, err
		}
		var samples []Sample
		for _, s := range series { // a renamed container has two label sets (B03 H1)
			for _, p := range s.Samples {
				if !math.IsNaN(p.Value) && !math.IsInf(p.Value, 0) { // encoding/json refuses NaN and ±Inf
					samples = append(samples, p)
				}
			}
		}
		for _, p := range MergeSamples(samples) {
			d := p.UnixMilli - firstMs
			if d < 0 || d%stepMs != 0 || d/stepMs >= int64(settled) {
				continue // off the settled grid
			}
			i, v := d/stepMs, p.Value*cq.scale
			if cur := cols[cq.col][i]; !cur.OK || v > cur.V {
				cols[cq.col][i] = Value{V: v, OK: true}
			}
		}
	}
	return cols, nil
}

// validateRange is Range's step 1: no I/O.
func validateRange(caller string, scope Scope, from, to time.Time, points int) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	switch {
	case caller == "":
		return invalid("caller")
	case points < MinPoints || points > MaxPoints:
		return invalid("points must be a whole number from 10 to 1000")
	case from.Before(time.Unix(0, 0)) || to.After(time.Unix(0, math.MaxInt64)):
		return invalid("range must lie within [epoch, MaxInt64 ns]")
	case !from.Before(to) || to.Sub(from) > MaxRange:
		return invalid("from must be before to, at most 366d apart")
	}
	return nil
}

// find reads the host's document and scope's record (nil when absent). A failed read is
// ErrStateUnavailable; the caller's own cancel or deadline is returned as is.
func (r *Reader) find(ctx context.Context, scope Scope) (*messagingv1.MetricsState, *messagingv1.MetricsState_ContainerRecord, error) {
	doc, err := r.state(ctx, scope.HostID)
	if err != nil {
		return nil, nil, err
	}
	return doc, record(doc, scope.ContainerID), nil
}

// state reads hostID's document (invariant 8: one naming another host is ErrStateUnavailable).
func (r *Reader) state(ctx context.Context, hostID string) (*messagingv1.MetricsState, error) {
	doc, err := r.st.MetricsState(ctx, hostID)
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case err != nil && errors.Is(err, ErrStateUnavailable):
		return nil, err
	case err != nil:
		return nil, fmt.Errorf("%w: %w", ErrStateUnavailable, err)
	case doc == nil || doc.GetHostId() != hostID: // invariant 8
		return nil, fmt.Errorf("%w: the document names another host", ErrStateUnavailable)
	}
	return doc, nil
}

// record is the document's record of containerID, nil when absent.
func record(doc *messagingv1.MetricsState, containerID string) *messagingv1.MetricsState_ContainerRecord {
	for _, rec := range doc.GetContainers() {
		if rec.GetContainerId() == containerID {
			return rec
		}
	}
	return nil
}

// Record reads the state and finds scope's record; found false means not recorded. No store read.
func (r *Reader) Record(ctx context.Context, scope Scope) (rec ContainerRecord, found bool, err error) {
	if err := scope.Validate(); err != nil {
		return ContainerRecord{}, false, err
	}
	_, c, err := r.find(ctx, scope)
	if err != nil || c == nil {
		return ContainerRecord{}, false, err
	}
	return ContainerRecord{LastSeenUnixNano: c.GetLastSeenUnixNano(), RemovedUnixNano: c.GetRemovedUnixNano()}, true, nil
}

// Held reports whether either tier still holds any series of scope (D5): no record or
// LastSeenUnixNano 0 → false with no query; else one query per tier, sequentially (§6.5), whose
// 366-day lookbehind ending at ⌈last_seen⌉₁d contains last_seen.
func (r *Reader) Held(ctx context.Context, caller string, scope Scope) (bool, error) {
	if caller == "" {
		return false, invalid("caller")
	}
	rec, found, err := r.Record(ctx, scope)
	if err != nil || !found || rec.LastSeenUnixNano <= 0 {
		return false, err
	}
	at := time.Unix(ceilDiv(rec.LastSeenUnixNano, int64(heldStep))*int64(heldStep/time.Second), 0)
	q := RangeQuery{Func: LastOverTime, Name: seriesCPU, Scope: scope, Window: heldWindow, Start: at, End: at, Step: heldStep}
	held := false
	for _, tier := range []Tier{Raw, Rollup} {
		series, err := r.q.QueryRange(ctx, caller, tier, q)
		if err != nil {
			return false, err
		}
		for _, s := range series {
			held = held || len(s.Samples) > 0
		}
	}
	return held, nil
}
