package mcp

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
)

// get_container_stats_history (L2_SCOPE.md §3.4.9; spec L2-M2-B06): a container's recorded CPU,
// memory and network history over any range up to 366 days, read through the process's one
// two-tier metricstore.Reader as the token's owner, on the metric stores' per-caller pool and never
// MCP's per-host agent slots (D13; invariant 9). Rates are the stores' (ARCHITECTURE.md §21): the
// tool derives none (D9).

type statsHistoryIn struct {
	Container string `json:"container" jsonschema:"a container name, full id, or id prefix of at least 12 hex characters"`
	Host      string `json:"host,omitempty" jsonschema:"a host id from list_hosts; omit to search every host you may view"`
	Since     string `json:"since" jsonschema:"an RFC 3339 time; the start of the range"`
	Until     string `json:"until,omitempty" jsonschema:"an RFC 3339 time; the end of the range, at most 366 days after since; default now"`
	Points    int    `json:"points,omitempty" jsonschema:"the most points to return, 10 to 60; default 30; fewer may come back"`
	Chain     *bool  `json:"chain,omitempty" jsonschema:"also read the earlier containers of the same service or name; default true"`
}

const (
	defaultHistoryPoints = 30 // scope §3.4.9 :208 (spec L2-M2-B06 D1)
	maxHistoryPoints     = 60 // the floor is metricstore.MinPoints, which Range refuses below

	segmentOK          = "ok"
	segmentUnavailable = "unavailable"
)

// historySegment is one tier's contiguous run, (from, to] (spec L2-M2-B05 D23; REST's segmentView).
type historySegment struct {
	From        string `json:"from"`
	To          string `json:"to"`
	StepSeconds int64  `json:"stepSeconds"`
	Tier        string `json:"tier"`   // "raw" | "rollup" (metricstore.Tier.String)
	Status      string `json:"status"` // "ok" | "unavailable"
}

// historyPoint is one window (time − step, time]; null is no data.
type historyPoint struct {
	Time                    string   `json:"time"`          // the window's end, UTC RFC 3339
	CPUPercent              *float64 `json:"cpuPercent"`    // avg, percent of one CPU
	CPUPercentMax           *float64 `json:"cpuPercentMax"` // the window's peak
	MemoryBytes             *float64 `json:"memoryBytes"`
	MemoryBytesMax          *float64 `json:"memoryBytesMax"`
	NetworkRxBytesPerSecond *float64 `json:"networkRxBytesPerSecond"`
	NetworkTxBytesPerSecond *float64 `json:"networkTxBytesPerSecond"`
}

// statsHistoryOut is get_container_stats_history's result. At most 60 fixed-width points keep it far
// under maxReplyBytes by construction (spec L2-M2-B06 §6.9).
type statsHistoryOut struct {
	HostID                  string           `json:"hostId"`
	ContainerID             string           `json:"containerId"`
	ContainerName           string           `json:"containerName,omitempty"` // absent in the direct form (D3)
	From                    string           `json:"from"`                    // the covered interval (times[0] − step, times[n−1]]
	To                      string           `json:"to"`
	StepSeconds             int64            `json:"stepSeconds"`
	Coverage                float64          `json:"coverage"`   // share of points with any data, 3 decimals
	Segments                []historySegment `json:"segments"`   // 1 or 2 per tier run, rollup first; more when a chain member could not be read
	CPUPercent              *metricSummary   `json:"cpuPercent"` // null when no point has the metric
	MemoryBytes             *metricSummary   `json:"memoryBytes"`
	NetworkRxBytesPerSecond *metricSummary   `json:"networkRxBytesPerSecond"`
	NetworkTxBytesPerSecond *metricSummary   `json:"networkTxBytesPerSecond"`
	MemoryLimitBytes        *float64         `json:"memoryLimitBytes"` // the newest point's that has one
	OnlineCpus              *float64         `json:"onlineCpus"`
	Points                  []historyPoint   `json:"points"`     // oldest first, ≤ points
	Unsearched              []unsearchedHost `json:"unsearched"` // [] never null
	// Present only when the chain was resolved (spec L2-M4-B10 D11, D13): newest first, the path first.
	Containers  []chainMemberOut `json:"containers,omitempty"`
	StartReason string           `json:"startReason,omitempty"` // only when the chain stops inside the range (D6)
	Candidates  []archivedView   `json:"candidates,omitempty"`  // only with ambiguous-predecessor
}

// chainMemberOut is one container of the chain and its span, unclipped (spec L2-M4-B10 D4; REST's
// chainMemberView).
type chainMemberOut struct {
	ContainerID string  `json:"containerId"`
	Name        string  `json:"name"`
	From        *string `json:"from"` // the member's start, creation else first archived; null when unknown
	To          *string `json:"to"`   // the next newer member's start; null for the requested container
}

// historyTrailNote is the fixed answer when no point of the range has settled. The reply cannot say
// which cause applies, so it names both (spec L2-M2-B08 D14; notSampledNote's precedent).
const historyTrailNote = "history trails real time by about 30 seconds, so this range has no settled point " +
	"yet; use get_container_stats for the current values and the last 5 minutes. A range shorter than one " +
	"step (at least 2 seconds, and twice the host's sample interval) has no point either: widen it."

// statsHistoryNoteOut is get_container_stats_history's reply when no point has settled: a note, not
// an empty table (spec L2-M2-B08 D14).
type statsHistoryNoteOut struct {
	HostID        string           `json:"hostId"`
	ContainerID   string           `json:"containerId"`
	ContainerName string           `json:"containerName,omitempty"` // absent in the direct form (D3)
	StepSeconds   int64            `json:"stepSeconds"`
	Note          string           `json:"note"`
	Unsearched    []unsearchedHost `json:"unsearched"` // [] never null
}

// parseHistoryArgs validates every argument with no I/O, first failure wins, in REST's order
// (spec L2-M2-B06 D8): container, since, until (default now, D16), points (D1), then the range
// (D12). Every bound Range would refuse is refused here, so that none surfaces as
// metrics_unavailable (§7 gotcha 2).
func parseHistoryArgs(in statsHistoryIn, now time.Time) (since, until time.Time, points int, err error) {
	if len(in.Container) < 1 || len(in.Container) > maxContainerArg {
		return time.Time{}, time.Time{}, 0, errInvalidName
	}
	if in.Since == "" { // required: the SDK refuses only its absence
		return time.Time{}, time.Time{}, 0, errInvalidSince
	}
	if since, err = parseSince(in.Since); err != nil {
		return time.Time{}, time.Time{}, 0, err
	}
	if until, err = parseUntil(in.Until); err != nil {
		return time.Time{}, time.Time{}, 0, err
	}
	if until.IsZero() {
		until = now
	}
	switch points = in.Points; {
	case points == 0:
		points = defaultHistoryPoints
	case points < metricstore.MinPoints || points > maxHistoryPoints:
		return time.Time{}, time.Time{}, 0, errInvalidPoints
	}
	if !since.Before(until) || until.Sub(since) > metricstore.MaxRange {
		return time.Time{}, time.Time{}, 0, errInvalidMetricsRange
	}
	return since, until, points, nil
}

// historyTarget is the resolved container: its host, full id, name ("" in the direct form) and the
// hosts a host-less lookup could not search.
type historyTarget struct {
	hostID, id, name string
	unsearched       []unsearchedHost
}

// resolveHistoryTarget resolves in.Container in one of two forms chosen by the arguments alone,
// never by agent liveness (spec L2-M2-B06 D3). The direct form, host plus a full id in any case,
// asks no agent, so an offline host's or a removed container's history is reachable; it has no
// name. Anything else is get_container_stats' lookup. Both run CanViewHost and then
// CanViewContainer before any state, store or agent read (D20; invariant 11).
func (s *server) resolveHistoryTarget(ctx context.Context, user auth.User, rec *callRecord, in statsHistoryIn) (historyTarget, error) {
	if id := strings.ToLower(in.Container); in.Host != "" && isFullID(id) {
		host, err := s.resolveHost(ctx, user, rec, in.Host)
		if err != nil {
			return historyTarget{}, err
		}
		allowed, err := s.authorizer.CanViewContainer(ctx, user, host.ID, id)
		switch {
		case err != nil:
			return historyTarget{}, errInternal
		case !allowed:
			return historyTarget{}, &toolError{codeContainerNotFound, msgNoMatch}
		}
		rec.containerID = id
		return historyTarget{hostID: host.ID, id: id, unsearched: []unsearchedHost{}}, nil
	}
	m, unsearched, err := s.resolveContainer(ctx, user, rec, in.Container, in.Host, false)
	if err != nil {
		return historyTarget{}, err
	}
	// m.c is never nil without includeRemoved.
	return historyTarget{hostID: m.host.ID, id: m.c.GetContainerId(), name: m.c.GetName(), unsearched: unsearched}, nil
}

// getContainerStatsHistory runs §6.3's order (D20): the arguments, the reader, the target with its
// authorization, the chain (spec L2-M4-B10 D10, D13: archive off, not archived or unreadable reads
// the target alone; an authorization error is internal_error), then one RangeChain retried once on
// busy (D11), then the shaping. A failed tier is a
// success with an unavailable segment, logged as outcome partial and nothing more (D5). A range with
// no settled point is a success with historyTrailNote, decided after Range (spec L2-M2-B08 D14).
func (s *server) getContainerStatsHistory(ctx context.Context, user auth.User, rec *callRecord, in statsHistoryIn) (any, bool, error) {
	since, until, points, err := parseHistoryArgs(in, s.now())
	if err != nil {
		return nil, false, err
	}
	if s.metrics == nil || user.Username == "" { // a wiring defect: cmd/server always builds the reader (D10)
		return nil, false, errInternal
	}
	tg, err := s.resolveHistoryTarget(ctx, user, rec, in)
	if err != nil {
		return nil, false, err
	}
	members := []metricstore.Member{{Scope: metricstore.Scope{HostID: tg.hostID, ContainerID: tg.id}}}
	var lin *history.Lineage
	if chainOn(in.Chain) && s.history != nil {
		l, err := s.history.ResolveChain(ctx, user, tg.hostID, tg.id, since)
		switch {
		case err == nil:
			lin, members = &l, make([]metricstore.Member, len(l.Members))
			for i, m := range l.Members {
				members[i] = metricstore.Member{Scope: metricstore.Scope{HostID: tg.hostID, ContainerID: m.ID}, Since: time.Unix(0, m.Start())}
			}
		case ctx.Err() != nil: // the call's own end, as RangeChain would report it
			return nil, false, metricsFailure(ctx.Err())
		case errors.Is(err, history.ErrAuthz):
			return nil, false, errInternal
		}
	}
	h, err := retryStore(ctx, s.retryDelay, metricstore.ErrBusy, func() (metricstore.History, error) {
		return s.metrics.RangeChain(ctx, user.Username, members, since, until, points)
	})
	if err != nil {
		return nil, false, metricsFailure(err)
	}
	if settledPoints(h) == 0 {
		return statsHistoryNoteOut{HostID: tg.hostID, ContainerID: tg.id, ContainerName: tg.name, StepSeconds: int64(h.Step / time.Second),
			Note: historyTrailNote, Unsearched: tg.unsearched}, len(tg.unsearched) > 0, nil
	}
	out, degraded := newStatsHistoryOut(h)
	out.HostID, out.ContainerID, out.ContainerName, out.Unsearched = tg.hostID, tg.id, tg.name, tg.unsearched
	if lin != nil {
		for i, m := range lin.Members {
			v := chainMemberOut{ContainerID: m.ID, Name: m.Container.GetName(), From: timeView(m.Start())}
			if i > 0 {
				v.To = timeView(lin.Members[i-1].Start())
			}
			out.Containers = append(out.Containers, v)
		}
		out.StartReason = string(lin.StartReason)
		if lin.StartReason == history.ReasonAmbiguous {
			out.Candidates = archivedViews(lin.Candidates)
		}
	}
	return out, degraded || len(tg.unsearched) > 0, nil
}

// settledPoints is the length of h.Times' prefix at or before h.Settled: the points Range read
// (spec L2-M2-B08 D13).
func settledPoints(h metricstore.History) int {
	n := 0
	for n < len(h.Times) && !h.Times[n].After(h.Settled) {
		n++
	}
	return n
}

// newStatsHistoryOut shapes a History's settled points (spec L2-M2-B06 D9; L2-M2-B08 D13) and
// reports whether a kept segment failed. A point after h.Settled is left out: from, to, coverage, the
// summaries, memoryLimitBytes and onlineCpus count only the points returned, and the segments are
// clipped to them.
func newStatsHistoryOut(h metricstore.History) (statsHistoryOut, bool) {
	step, n := int64(h.Step/time.Second), settledPoints(h)
	out := statsHistoryOut{StepSeconds: step, Segments: make([]historySegment, 0, len(h.Segments)), Points: make([]historyPoint, 0, n)}
	if n == 0 {
		return out, false
	}
	last := h.Times[n-1]
	out.From, out.To = utcString(h.Times[0].Add(-h.Step)), utcString(last)
	degraded := false
	for _, sg := range h.Segments {
		if !sg.From.Before(last) { // wholly after the last settled point
			continue
		}
		status := segmentOK
		if sg.Err != nil {
			status, degraded = segmentUnavailable, true
		}
		to := sg.To
		if to.After(last) {
			to = last
		}
		out.Segments = append(out.Segments, historySegment{From: utcString(sg.From), To: utcString(to), StepSeconds: step,
			Tier: sg.Tier.String(), Status: status})
	}
	cpuAvg, cpuMax, memAvg, memMax := head(h.CPUPercentAvg, n), head(h.CPUPercentMax, n), head(h.MemoryBytesAvg, n), head(h.MemoryBytesMax, n)
	rx, tx, limit, cpus := head(h.NetworkRxBytesPerSecond, n), head(h.NetworkTxBytesPerSecond, n), head(h.MemoryLimitBytes, n), head(h.OnlineCPUs, n)
	all := [][]metricstore.Value{cpuAvg, cpuMax, memAvg, memMax, limit, rx, tx, cpus}
	covered := 0
	for i, t := range h.Times[:n] {
		out.Points = append(out.Points, historyPoint{Time: utcString(t), CPUPercent: val(cpuAvg, i), CPUPercentMax: val(cpuMax, i),
			MemoryBytes: val(memAvg, i), MemoryBytesMax: val(memMax, i), NetworkRxBytesPerSecond: val(rx, i), NetworkTxBytesPerSecond: val(tx, i)})
		for _, col := range all {
			if val(col, i) != nil {
				covered++
				break
			}
		}
	}
	out.Coverage = math.Round(1000*float64(covered)/float64(n)) / 1000
	out.CPUPercent = summaryOf(cpuAvg, cpuMax)
	out.MemoryBytes = summaryOf(memAvg, memMax)
	out.NetworkRxBytesPerSecond = summaryOf(rx, nil)
	out.NetworkTxBytesPerSecond = summaryOf(tx, nil)
	out.MemoryLimitBytes, out.OnlineCpus = newestOf(limit), newestOf(cpus)
	return out, degraded
}

// head is col's first n values, or all of a shorter col.
func head(col []metricstore.Value, n int) []metricstore.Value { return col[:min(n, len(col))] }

// summaryOf is D9's summary: min, avg and latest over avg's values in time order, and max the
// highest of them and of peak's (the window peaks, never below the avg by B05 D2); nil with no value.
func summaryOf(avg, peak []metricstore.Value) *metricSummary {
	var a, p metric
	for i := range avg {
		a.add(val(avg, i))
	}
	for i := range peak {
		p.add(val(peak, i))
	}
	sum := a.summary()
	if sum != nil && p.n > 0 {
		sum.Max = max(sum.Max, p.hi)
	}
	return sum
}

// newestOf is col's last value, else nil.
func newestOf(col []metricstore.Value) *float64 {
	for i := len(col) - 1; i >= 0; i-- {
		if v := val(col, i); v != nil {
			return v
		}
	}
	return nil
}

// val is a copy of col[i]'s value, or nil for a gap; it never aliases the column.
func val(col []metricstore.Value, i int) *float64 {
	if i >= len(col) || !col[i].OK {
		return nil
	}
	v := col[i].V
	return &v
}

// utcString is t as UTC RFC3339Nano, formatted from the time itself: a window end, at or before
// until (spec L2-M2-B08 D2).
func utcString(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
