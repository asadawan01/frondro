package api

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/logging"
)

// metricsstatus.go serves GET /api/v1/admin/metrics/status, the admin Metrics status card's one
// read (L2_SCOPE.md §3.5.8; spec L2-M2-B05 §6.11, D7). Both tiers' /metrics, the writer's /metrics,
// OBS_METRICS' stream info and every registered host's metrics state run concurrently inside one
// budget, each source under its own deadline, at most 16 state reads in flight (invariant 9). The
// publishers' state comes from the in-memory heartbeat records. Every source fails on its own: its
// section or host row says so and the reply stays 200. Lag, ages, the budget and the warnings are
// derived here, never in the browser. It reaches no agent (invariant 3).
//
// Statuses — the documentation of record (spec §6.11). First match wins.
//
//	no session / bad cookie                                       401 unauthenticated        (withSession)
//	role is not admin (CanAdminister false) / authz error         403 forbidden / 500        (adminGuard; no source is read)
//	nil MetricsStatus or a nil field, Hosts or AgentRecords;
//	no session user                                               500 internal_error + one Error line
//	Hosts.List fails                                              500 internal_error + one Error line
//	client cancelled                                              nothing written
//	otherwise                                                     200; every source's failure is a section/row status

// Per-source bounds (invariant 5); each state read bounds itself at 3 s (natsstate).
const (
	metricsSourceTimeout = 5 * time.Second
	maxMetricsStateReads = 16
)

// Publisher states (§6.11) and the five warnings, a closed set in this order.
const (
	publisherOn          = "on"
	publisherOff         = "off"
	publisherNotReported = "not_reported"
	publisherNoHeartbeat = "no_heartbeat"
	hostStateNone        = "none"

	warnReadOnly       = "read_only"
	warnNearFloor      = "near_floor"
	warnOverBudget     = "over_budget"
	warnBudgetExceeded = "budget_exceeded"
	warnRollupGaps     = "rollup_gaps"
)

// The failure line and its source key, as the archive card's (archivestatus.go).
const (
	msgMetricsSourceUnavailable = "metrics status source unavailable"
	sourceRaw                   = "raw"
	sourceRollup                = "rollup"
	sourceWriter                = "writer"
)

var errNoMetricsStatus = errors.New("api: metrics status sources not configured")

// MetricsStatusSources feed GET /api/v1/admin/metrics/status (spec L2-M2-B05 D7). main sets all.
type MetricsStatusSources struct {
	Usage         metricstore.UsageReader                                 // both tiers' /metrics (the Client)
	State         metricstore.StateSource                                 // natsstate.New(client.Conn())
	Stream        func(context.Context) (jetstream.StreamFill, error)     // prober.MetricsFill
	Writer        func(context.Context) (metricstore.WriterStatus, error) // WriterProbe.Status
	AuthRetries   func() (read, delete uint64)                            // D12
	RollupMaxDisk uint64                                                  // HistoryConfig.RollupMaxDisk; 0 = none
}

// metricsStatusHandlers serves the admin metrics status row of protectedRoutes, behind withSession
// and adminGuard.
type metricsStatusHandlers struct {
	log    *slog.Logger
	hosts  *hosts.Registry
	agents AgentRecords
	src    *MetricsStatusSources
	now    func() time.Time
}

// ---- the 200 body (spec §6.11): camelCase, closed, null only where marked

type metricsStatusBody struct {
	Version     int              `json:"version"`
	GeneratedAt string           `json:"generatedAt"`
	Tiers       metricsTiers     `json:"tiers"`
	Budget      metricsBudget    `json:"budget"`
	Writer      metricsWriter    `json:"writer"`
	Transport   archiveTransport `json:"transport"` // the archive card's shape: status, bytes, messages, maxBytes, maxAgeSeconds
	Client      metricsClient    `json:"client"`
	Hosts       []metricsHostRow `json:"hosts"`    // never null; registered hosts, sorted by hostId
	Warnings    []string         `json:"warnings"` // never null; the closed set's order
}

type metricsTiers struct {
	Raw    metricsTier `json:"raw"`
	Rollup metricsTier `json:"rollup"`
}

// metricsTier: when Status is not "ok", every number is 0 and every string null.
type metricsTier struct {
	Status     string  `json:"status"`
	DataBytes  uint64  `json:"dataBytes"`
	FreeBytes  uint64  `json:"freeBytes"`
	FloorBytes uint64  `json:"floorBytes"`
	ReadOnly   bool    `json:"readOnly"`
	Retention  *string `json:"retention"`
	StartedAt  *string `json:"startedAt"`
}

type metricsBudget struct {
	LimitBytes uint64  `json:"limitBytes"` // 0 = none
	UsedBytes  *uint64 `json:"usedBytes"`  // null when the rollup tier is unavailable
	OverBudget *bool   `json:"overBudget"`
}

type metricsWriter struct {
	Status               string `json:"status"`
	RollupBudgetExceeded bool   `json:"rollupBudgetExceeded"`
}

type metricsClient struct {
	AuthRetries       uint64 `json:"authRetries"`
	DeleteAuthRetries uint64 `json:"deleteAuthRetries"`
}

type metricsHostRow struct {
	HostID                 string              `json:"hostId"`
	Name                   string              `json:"name"`
	State                  string              `json:"state"` // ok | none | unavailable
	ResolutionMs           *uint32             `json:"resolutionMs"`
	NewestSampleAt         *string             `json:"newestSampleAt"`
	NewestSampleAgeSeconds *int64              `json:"newestSampleAgeSeconds"`
	RollupWatermark        *string             `json:"rollupWatermark"`
	RollupLagSeconds       *int64              `json:"rollupLagSeconds"`
	Containers             int                 `json:"containers"`
	GapWindows             *uint64             `json:"gapWindows"` // null when the writer is unavailable
	Publisher              metricsPublisherRow `json:"publisher"`
}

type metricsPublisherRow struct {
	Status           string  `json:"status"`
	ReportedAt       *string `json:"reportedAt"`
	ResolutionMs     uint32  `json:"resolutionMs"`
	BatchesPublished uint64  `json:"batchesPublished"`
	BatchesDropped   uint64  `json:"batchesDropped"`
	BufferedBytes    uint64  `json:"bufferedBytes"`
}

// ---- the handler

type metricsStateResult struct {
	ok                         bool
	updated, newest, watermark int64
	resolutionMs               uint32
	containers                 int
	err                        error
}

// status is GET /api/v1/admin/metrics/status.
func (h *metricsStatusHandlers) status(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	user, ok := auth.UserFromContext(ctx)
	src := h.src
	if src == nil || src.Usage == nil || src.State == nil || src.Stream == nil || src.Writer == nil || src.AuthRetries == nil ||
		h.hosts == nil || h.agents == nil || !ok || user.Username == "" {
		h.internal(r, errNoMetricsStatus)
		writeError(w, http.StatusInternalServerError, codeInternal)
		return
	}
	bctx, cancel := context.WithTimeout(ctx, historyBudget)
	defer cancel()
	registered, err := h.hosts.List(bctx)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		h.internal(r, err)
		writeError(w, http.StatusInternalServerError, codeInternal)
		return
	}

	var (
		wg         sync.WaitGroup
		usage      [2]metricstore.Usage
		usageErr   [2]error
		fill       jetstream.StreamFill
		fErr, wErr error
		writer     metricstore.WriterStatus
		states     = make([]metricsStateResult, len(registered))
		sem        = make(chan struct{}, maxMetricsStateReads)
		bounded    = func(f func(context.Context)) {
			defer wg.Done()
			sctx, c := context.WithTimeout(bctx, metricsSourceTimeout)
			defer c()
			f(sctx)
		}
	)
	wg.Add(4)
	go bounded(func(c context.Context) { usage[0], usageErr[0] = src.Usage.Usage(c, metricstore.Raw) })
	go bounded(func(c context.Context) { usage[1], usageErr[1] = src.Usage.Usage(c, metricstore.Rollup) })
	go bounded(func(c context.Context) { fill, fErr = src.Stream(c) })
	go bounded(func(c context.Context) { writer, wErr = src.Writer(c) })
	for i, host := range registered {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-bctx.Done():
				states[i] = metricsStateResult{err: bctx.Err()}
				return
			}
			states[i] = readMetricsState(bctx, src.State, host.ID)
		}()
	}
	wg.Wait()
	if ctx.Err() != nil { // the client went away: write nothing, log nothing
		return
	}

	now := h.now()
	body := metricsStatusBody{Version: ResponseVersion, GeneratedAt: now.UTC().Format(time.RFC3339Nano), Hosts: []metricsHostRow{}, Warnings: []string{}}
	tiers := [2]*metricsTier{&body.Tiers.Raw, &body.Tiers.Rollup}
	for i, source := range []string{sourceRaw, sourceRollup} {
		*tiers[i] = metricsTier{Status: statusUnavailable}
		if usageErr[i] != nil {
			h.unavailable(r, source, "", usageErr[i])
			continue
		}
		u := usage[i]
		*tiers[i] = metricsTier{Status: statusOK, DataBytes: u.DataBytes, FreeBytes: u.FreeBytes, FloorBytes: u.FloorBytes, ReadOnly: u.ReadOnly}
		if u.Retention != "" {
			tiers[i].Retention = &u.Retention
		}
		if u.StartUnix > 0 {
			tiers[i].StartedAt = ptrTo(time.Unix(u.StartUnix, 0).UTC().Format(time.RFC3339Nano))
		}
	}
	body.Budget = metricsBudget{LimitBytes: src.RollupMaxDisk}
	if usageErr[1] == nil {
		used := usage[1].DataBytes
		over := src.RollupMaxDisk > 0 && used > src.RollupMaxDisk // D-213's comparison
		body.Budget.UsedBytes, body.Budget.OverBudget = &used, &over
	}
	body.Writer = metricsWriter{Status: statusUnavailable}
	if wErr != nil {
		h.unavailable(r, sourceWriter, "", wErr)
	} else {
		body.Writer = metricsWriter{Status: statusOK, RollupBudgetExceeded: writer.BudgetExceeded}
	}
	body.Transport = archiveTransport{Status: statusUnavailable}
	if fErr != nil {
		h.unavailable(r, sourceTransport, "", fErr)
	} else {
		body.Transport = archiveTransport{Status: statusOK, Bytes: fill.Bytes, Messages: fill.Msgs, MaxBytes: fill.MaxBytes,
			MaxAgeSeconds: int64(fill.MaxAge / time.Second)}
	}
	read, del := src.AuthRetries()
	body.Client = metricsClient{AuthRetries: read, DeleteAuthRetries: del}

	gaps := false
	for i, host := range registered {
		row := metricsHostRow{HostID: host.ID, Name: host.Name, State: statusUnavailable, Publisher: h.publisher(host.ID)}
		switch st := states[i]; {
		case !st.ok:
			h.unavailable(r, sourceState, host.ID, st.err)
		case st.updated == 0: // the empty document of a "404"
			row.State = hostStateNone
		default:
			row.State, row.Containers, row.ResolutionMs = statusOK, st.containers, &st.resolutionMs
			if st.newest != 0 {
				row.NewestSampleAt = instant(st.newest)
				row.NewestSampleAgeSeconds = ptrTo(floorSeconds(now.Sub(time.Unix(0, st.newest))))
			}
			if st.watermark != 0 {
				row.RollupWatermark = instant(st.watermark)
				row.RollupLagSeconds = ptrTo(floorSeconds(now.Sub(time.Unix(0, st.watermark))))
			}
		}
		if wErr == nil {
			n := writer.GapWindows[host.ID]
			row.GapWindows, gaps = &n, gaps || n > 0
		}
		body.Hosts = append(body.Hosts, row)
	}
	slices.SortFunc(body.Hosts, func(a, b metricsHostRow) int { return cmp.Compare(a.HostID, b.HostID) })

	ro, near := false, false
	for _, t := range tiers {
		if t.Status != statusOK {
			continue
		}
		ro = ro || t.ReadOnly
		near = near || (!t.ReadOnly && t.FreeBytes < 2*t.FloorBytes)
	}
	for _, c := range []struct {
		on   bool
		warn string
	}{{ro, warnReadOnly}, {near, warnNearFloor}, {body.Budget.OverBudget != nil && *body.Budget.OverBudget, warnOverBudget},
		{wErr == nil && writer.BudgetExceeded, warnBudgetExceeded}, {wErr == nil && gaps, warnRollupGaps}} {
		if c.on {
			body.Warnings = append(body.Warnings, c.warn)
		}
	}
	writeJSON(w, http.StatusOK, body)
}

// readMetricsState reads one host's document; any error is unavailable.
func readMetricsState(ctx context.Context, src metricstore.StateSource, hostID string) metricsStateResult {
	doc, err := src.MetricsState(ctx, hostID)
	if err != nil {
		return metricsStateResult{err: err}
	}
	return metricsStateResult{ok: true, updated: doc.GetUpdatedUnixNano(), newest: doc.GetNewestSampleUnixNano(),
		watermark: doc.GetRollupWatermarkUnixNano(), resolutionMs: doc.GetResolutionMs(), containers: len(doc.GetContainers())}
}

// publisher is a registered host's heartbeat view of its metrics publisher (field 15).
func (h *metricsStatusHandlers) publisher(hostID string) metricsPublisherRow {
	rec, ok := h.agents.Get(hostID)
	switch {
	case !ok:
		return metricsPublisherRow{Status: publisherNoHeartbeat}
	case !rec.Metrics.Reported:
		return metricsPublisherRow{Status: publisherNotReported}
	}
	m := rec.Metrics
	row := metricsPublisherRow{Status: publisherOn, ReportedAt: ptrTo(rec.ReceivedAt.UTC().Format(time.RFC3339Nano)), ResolutionMs: m.ResolutionMs,
		BatchesPublished: m.BatchesPublishedTotal, BatchesDropped: m.BatchesDroppedTotal, BufferedBytes: m.BufferedBytes}
	if m.ResolutionMs == 0 {
		row.Status = publisherOff
	}
	return row
}

// unavailable is one line per failed source: Error for refused credentials, else Warn.
func (h *metricsStatusHandlers) unavailable(r *http.Request, source, hostID string, err error) {
	ctx := r.Context()
	level := slog.LevelWarn
	if errors.Is(err, metricstore.ErrAuth) {
		level = slog.LevelError
	}
	attrs := []slog.Attr{logging.RequestID(RequestIDFromContext(ctx)), slog.String(keyArchiveSource, source)}
	if hostID != "" {
		attrs = append(attrs, logging.HostID(hostID))
	}
	h.log.LogAttrs(ctx, level, msgMetricsSourceUnavailable, append(attrs, slog.Any("error", err))...)
}

func (h *metricsStatusHandlers) internal(r *http.Request, err error) {
	ctx := r.Context()
	h.log.LogAttrs(ctx, slog.LevelError, "metrics status request failed",
		logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
}

func ptrTo[T any](v T) *T { return &v }

// floorSeconds is ⌊d / 1 s⌋: an age under host clock skew is negative and shown as is.
func floorSeconds(d time.Duration) int64 {
	s := int64(d / time.Second)
	if d < 0 && d%time.Second != 0 {
		s--
	}
	return s
}
