package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/logging"
)

// statshistory.go serves a container's durable metrics history (L2_SCOPE.md §3.4.9, §3.2.1; spec
// L2-M2-B05 §6.10) over the process's one metricstore.Reader: CPU, memory and network across the
// raw and rollup tiers, joined at the host's rollup watermark into uniform arrays with a segment
// per tier. It reads the metric stores and the metrics state only, never an agent, so an offline
// host's and a removed container's history is served (invariant 3). No raw query is accepted:
// unknown query keys are ignored, and the reader builds every query from typed inputs.
//
//	GET /api/v1/hosts/{hostId}/containers/{containerId}/stats/history?from&to&points
//
// Statuses — the documentation of record (spec §6.10). First match wins; every body is no-store.
//
//	no or bad session                                          401 unauthenticated          (session middleware)
//	bad hostId / containerId syntax                            400 invalid_host_id / invalid_container_id (guard)
//	authz false / error on the path container                  403 forbidden / 500 internal_error (guard)
//	containerId not 64 lowercase hex                           400 invalid_container_id
//	from absent, not RFC 3339, or outside [epoch, MaxInt64 ns] 400 invalid_from
//	to present and invalid                                     400 invalid_to
//	points present and not a whole number 10–1000              400 invalid_points
//	from not before to (after to's default), or over 366 d     400 invalid_range
//	nil Metrics or Hosts; no session user                      500 internal_error
//	unregistered host                                          404 host_not_found
//	metrics state read failed, undecodable, or host_id ≠ key   503 metrics_unavailable + Warn
//	not recorded (no document / no record / no sample)         404 metrics_disabled
//	range shorter than one step at the host's step (no window end)  400 invalid_range (after the state read; B08 D4)
//	a tier's pool or the caller's share full                   503 busy
//	every segment failed                                       503 metrics_unavailable + Warn (ErrAuth / ErrInvalidRequest: Error)
//	client cancelled                                           nothing written
//	some segment failed                                        200, that segment "unavailable", one Warn (or Error) per failed segment
//	success                                                    200
//	anything else                                              500 internal_error + Error

// The route's log lines and the key naming a segment's tier (spec §6.10).
const (
	msgMetricsHistoryUnavailable = "metrics history unavailable"
	msgMetricsAuthRefused        = "metric store refused the backend's credentials"
	msgMetricsSegmentUnavailable = "metrics history segment unavailable"
	msgMetricsHistoryFailed      = "metrics history request failed"
	keyMetricsTier               = "tier"

	segmentOK          = "ok"
	segmentUnavailable = "unavailable"
)

// metricsHistoryHandlers serves the stats-history row of protectedRoutes. The guard has validated
// the path ids and authorized the path container.
type metricsHistoryHandlers struct {
	log    *slog.Logger
	hosts  *hosts.Registry
	reader *metricstore.Reader // nil → 500
	now    func() time.Time
}

// parseStatsHistoryQuery validates from, to, points, then the range, in that order (D10): the
// first failing key's code, rejected and never clamped; code is "" when valid. to defaults to now.
func parseStatsHistoryQuery(v url.Values, now time.Time) (from, to time.Time, points int, code string) {
	f, ok := parseInstant(v.Get("from"))
	if !v.Has("from") || !ok {
		return from, to, 0, codeInvalidFrom
	}
	from, to, points = *f, now, metricstore.DefaultPoints
	if v.Has("to") {
		t, ok := parseInstant(v.Get("to"))
		if !ok {
			return from, to, 0, codeInvalidTo
		}
		to = *t
	}
	if v.Has("points") {
		if points, ok = parseBounded(v.Get("points"), metricstore.MinPoints, metricstore.MaxPoints); !ok {
			return from, to, 0, codeInvalidPoints
		}
	}
	if !from.Before(to) || to.Sub(from) > metricstore.MaxRange {
		return from, to, 0, codeInvalidRange
	}
	return from, to, points, ""
}

// history is the route: the checks in the status table's order, then one Range under historyBudget.
func (h *metricsHistoryHandlers) history(w http.ResponseWriter, r *http.Request) {
	scope := metricstore.Scope{HostID: r.PathValue("hostId"), ContainerID: r.PathValue("containerId")}
	if !fullContainerID(scope.ContainerID) {
		writeError(w, http.StatusBadRequest, codeInvalidContainerID)
		return
	}
	now := time.Now
	if h.now != nil {
		now = h.now
	}
	from, to, points, code := parseStatsHistoryQuery(r.URL.Query(), now())
	if code != "" {
		writeError(w, http.StatusBadRequest, code)
		return
	}
	user, ok := auth.UserFromContext(r.Context())
	if h.reader == nil || h.hosts == nil || !ok || user.Username == "" {
		writeError(w, http.StatusInternalServerError, codeInternal)
		return
	}
	if _, err := h.hosts.Get(r.Context(), scope.HostID); err != nil {
		h.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), historyBudget)
	defer cancel()
	hist, err := h.reader.Range(ctx, user.Username, scope, from, to, points)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	if len(hist.Times) == 0 { // the range is shorter than one step at the host's step (spec L2-M2-B08 D4)
		writeError(w, http.StatusBadRequest, codeInvalidRange)
		return
	}
	for _, s := range hist.Segments {
		if s.Err != nil {
			h.logFailure(r, metricsErrLevel(s.Err), msgMetricsSegmentUnavailable, s.Err, slog.String(keyMetricsTier, s.Tier.String()))
		}
	}
	writeJSON(w, http.StatusOK, newStatsHistoryBody(hist))
}

// metricsErrLevel is D25's: Error when the store refused the credentials or the request, else Warn.
func metricsErrLevel(err error) slog.Level {
	if errors.Is(err, metricstore.ErrAuth) || errors.Is(err, metricstore.ErrInvalidRequest) {
		return slog.LevelError
	}
	return slog.LevelWarn
}

// fail renders err per the status table; only the 500s and the metrics_unavailable 503s log.
func (h *metricsHistoryHandlers) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled): // the client went away: write nothing
		return
	case errors.Is(err, hosts.ErrHostNotFound):
		writeError(w, http.StatusNotFound, codeHostNotFound)
	case errors.Is(err, metricstore.ErrNotRecorded):
		writeError(w, http.StatusNotFound, codeMetricsDisabled)
	case errors.Is(err, metricstore.ErrBusy):
		writeError(w, http.StatusServiceUnavailable, codeBusy)
	case errors.Is(err, metricstore.ErrAuth):
		h.logFailure(r, slog.LevelError, msgMetricsAuthRefused, err)
		writeError(w, http.StatusServiceUnavailable, codeMetricsUnavailable)
	case errors.Is(err, metricstore.ErrStateUnavailable), errors.Is(err, metricstore.ErrUnavailable),
		errors.Is(err, metricstore.ErrQueryTimeout), errors.Is(err, metricstore.ErrInvalidRequest), errors.Is(err, context.DeadlineExceeded):
		h.logFailure(r, metricsErrLevel(err), msgMetricsHistoryUnavailable, err)
		writeError(w, http.StatusServiceUnavailable, codeMetricsUnavailable)
	default:
		h.logFailure(r, slog.LevelError, msgMetricsHistoryFailed, err)
		writeError(w, http.StatusInternalServerError, codeInternal)
	}
}

func (h *metricsHistoryHandlers) logFailure(r *http.Request, level slog.Level, msg string, err error, extra ...slog.Attr) {
	ctx := r.Context()
	attrs := append([]slog.Attr{logging.RequestID(RequestIDFromContext(ctx)), logging.HostID(r.PathValue("hostId")),
		logging.ContainerID(r.PathValue("containerId"))}, extra...)
	h.log.LogAttrs(ctx, level, msg, append(attrs, slog.Any("error", err))...)
}

// ---- the 200 body (spec §6.10): camelCase, UTC RFC 3339 times, null for a gap

type segmentView struct {
	From        string `json:"from"`
	To          string `json:"to"`
	StepSeconds int64  `json:"stepSeconds"`
	Tier        string `json:"tier"`   // "raw" | "rollup"
	Status      string `json:"status"` // "ok" | "unavailable"
}

type avgMaxView struct {
	Avg []*float64 `json:"avg"`
	Max []*float64 `json:"max"`
}

type statsHistoryBody struct {
	Version                 int           `json:"version"`
	From                    string        `json:"from"` // the covered interval (times[0] − step, times[n−1]] (D23)
	To                      string        `json:"to"`
	StepSeconds             int64         `json:"stepSeconds"`
	Segments                []segmentView `json:"segments"`
	Times                   []string      `json:"times"` // window ends
	CPUPercent              avgMaxView    `json:"cpuPercent"`
	MemoryBytes             avgMaxView    `json:"memoryBytes"`
	MemoryLimitBytes        []*float64    `json:"memoryLimitBytes"`
	NetworkRxBytesPerSecond []*float64    `json:"networkRxBytesPerSecond"`
	NetworkTxBytesPerSecond []*float64    `json:"networkTxBytesPerSecond"`
	OnlineCpus              []*float64    `json:"onlineCpus"`
}

func utc(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// values is one column; never null as a whole.
func values(vs []metricstore.Value) []*float64 {
	out := make([]*float64, len(vs))
	for i, v := range vs {
		if v.OK {
			out[i] = &v.V
		}
	}
	return out
}

func newStatsHistoryBody(h metricstore.History) statsHistoryBody {
	step := int64(h.Step / time.Second)
	b := statsHistoryBody{Version: ResponseVersion, StepSeconds: step, Segments: []segmentView{}, Times: make([]string, 0, len(h.Times)),
		CPUPercent:       avgMaxView{Avg: values(h.CPUPercentAvg), Max: values(h.CPUPercentMax)},
		MemoryBytes:      avgMaxView{Avg: values(h.MemoryBytesAvg), Max: values(h.MemoryBytesMax)},
		MemoryLimitBytes: values(h.MemoryLimitBytes), NetworkRxBytesPerSecond: values(h.NetworkRxBytesPerSecond),
		NetworkTxBytesPerSecond: values(h.NetworkTxBytesPerSecond), OnlineCpus: values(h.OnlineCPUs)}
	for _, t := range h.Times {
		b.Times = append(b.Times, utc(t))
	}
	if n := len(h.Times); n > 0 {
		b.From, b.To = utc(h.Times[0].Add(-h.Step)), utc(h.Times[n-1])
	}
	for _, s := range h.Segments {
		status := segmentOK
		if s.Err != nil {
			status = segmentUnavailable
		}
		b.Segments = append(b.Segments, segmentView{From: utc(s.From), To: utc(s.To), StepSeconds: step, Tier: s.Tier.String(), Status: status})
	}
	return b
}
