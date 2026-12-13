package api

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/jetstream"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/packages/logging"
)

// archivestatus.go serves GET /api/v1/admin/archive/status, the admin Archive status card's one
// read (L1_SCOPE.md §3.4.18, §3.5.11; L1 🔶22 choice 3a; spec L1-M9-W21). Four source groups run
// concurrently, each under its own deadline inside one budget (D12): the store's /metrics (D5),
// one store-wide stats query on the shared read pool (D7, D19), every registered host's archive
// state, at most 16 reads in flight (D9; invariant 9), and OBS_ARCHIVE's stream info (D3). The
// collector's gauges come from the in-memory heartbeat records (D1). Every source fails on its
// own: its section or host row says so and the reply stays 200 (D11). The store's room, the
// projection and the warnings are derived here, never in the browser (D6, D10).
//
// Statuses — the documentation of record (spec §6.2). First match wins.
//
//	no session / bad cookie                                      401 unauthenticated        (withSession)
//	role is not admin (CanAdminister false) / authz error        403 forbidden / 500        (adminGuard; no source is read)
//	nil ArchiveStatus, Hosts or AgentRecords; no session user    500 internal_error + one Error line
//	Hosts.List fails                                             500 internal_error + one Error line
//	client cancelled                                             nothing written
//	otherwise                                                    200; every source's failure is a section/row status (D11)

// archiveStatusBudget is the route's whole deadline, the history routes' budget (D12).
const archiveStatusBudget = historyBudget

// Per-source bounds (D12; invariant 5). Each state read bounds itself at 3 s (history/state.go).
const (
	archiveUsageTimeout  = 5 * time.Second
	archiveStreamTimeout = 5 * time.Second
	maxArchiveStateReads = 16
	nearLimitRatio       = 0.9 // Meter's crit tone (ui/charts.tsx), so the warning and the red meter agree (D10)
)

// Section and row statuses (spec §6.2).
const (
	statusOK          = "ok"
	statusUnavailable = "unavailable"
	statusBusy        = "busy"
	statusNotRead     = "not_read"

	collectorReported    = "reported"
	collectorNotReported = "not_reported"
	collectorNoHeartbeat = "no_heartbeat"

	limitBytes   = "bytes"
	limitPercent = "percent"
	limitNone    = "none"
)

// The four warnings, a closed set in this order (D10).
const (
	warnFilesystemFull = "filesystem_full"
	warnFilesystemLow  = "filesystem_low"
	warnNearLimit      = "near_limit"
	warnBelowTwoDays   = "below_two_days"
)

// The failure line and its source key (D22). No packages/logging key is added: "source" names
// nothing outside this file.
const (
	msgArchiveSourceUnavailable = "archive status source unavailable"
	keyArchiveSource            = "source"

	sourceStore     = "store"
	sourceContents  = "contents"
	sourceTransport = "transport"
	sourceState     = "state"
)

// retentionDaysGrammar is hostctl's LOGSTORE_RETENTION grammar (scripts/hostctl/logstore.go); any
// other retentionPeriod is shown but not projected (spec §6.6, R13).
var retentionDaysGrammar = regexp.MustCompile(`^([0-9]{1,7})([dwy])$`)

var errNoArchiveStatus = errors.New("api: archive status sources not configured")

// ArchiveStatusSources feed GET /api/v1/admin/archive/status (spec L1-M9-W21). main sets all four.
type ArchiveStatusSources struct {
	Usage   logstore.UsageReader                                // the store's /metrics (D5)
	Summary logstore.Summarizer                                 // the one Reader's pool (D7, D19)
	State   history.StateSource                                 // history.NewNATSState(client.Conn())
	Stream  func(context.Context) (jetstream.StreamFill, error) // prober.ArchiveFill (D3)
}

// archiveStatusHandlers serves the admin archive status row of protectedRoutes, behind
// withSession and adminGuard. budget zero is archiveStatusBudget; tests shorten it.
type archiveStatusHandlers struct {
	log    *slog.Logger
	hosts  *hosts.Registry
	agents AgentRecords
	src    *ArchiveStatusSources
	now    func() time.Time
	budget time.Duration
}

// ---- the 200 body (spec §6.2): camelCase, closed, null only where marked

type archiveStatusBody struct {
	Version     int                `json:"version"`
	GeneratedAt string             `json:"generatedAt"`
	Store       archiveStore       `json:"store"`
	Contents    archiveContents    `json:"contents"`
	Transport   archiveTransport   `json:"transport"`
	Projection  *archiveProjection `json:"projection"`
	Hosts       []archiveHostRow   `json:"hosts"`    // never null; sorted by hostId
	Warnings    []string           `json:"warnings"` // never null; D10's order
}

// archiveStore: when Status is not "ok", every other field is its zero value.
type archiveStore struct {
	Status     string            `json:"status"`
	SizeBytes  uint64            `json:"sizeBytes"`
	Limit      archiveLimit      `json:"limit"`
	Filesystem archiveFilesystem `json:"filesystem"`
	Settings   archiveSettings   `json:"settings"`
}

type archiveLimit struct {
	Mode    string `json:"mode"`
	Percent int    `json:"percent"`
	Bytes   uint64 `json:"bytes"`
}

type archiveFilesystem struct {
	TotalBytes uint64 `json:"totalBytes"`
	FreeBytes  uint64 `json:"freeBytes"`
	ReadOnly   bool   `json:"readOnly"`
}

type archiveSettings struct {
	Retention          string `json:"retention"`
	MemoryPercent      int    `json:"memoryPercent"`
	MemoryAllowedBytes uint64 `json:"memoryAllowedBytes"`
	MemoryLimitBytes   uint64 `json:"memoryLimitBytes"`
}

type archiveContents struct {
	Status      string  `json:"status"`
	OldestLine  *string `json:"oldestLine"`
	Rows        uint64  `json:"rows"`
	RowsLast24h uint64  `json:"rowsLast24h"`
}

type archiveTransport struct {
	Status        string `json:"status"`
	Bytes         uint64 `json:"bytes"`
	Messages      uint64 `json:"messages"`
	MaxBytes      int64  `json:"maxBytes"`
	MaxAgeSeconds int64  `json:"maxAgeSeconds"`
}

type archiveProjection struct {
	BytesPerDay   float64  `json:"bytesPerDay"`
	DiskDays      *float64 `json:"diskDays"`
	RetentionDays *float64 `json:"retentionDays"`
	ReachDays     float64  `json:"reachDays"`
	LimitedBy     string   `json:"limitedBy"`
	BelowTwoDays  bool     `json:"belowTwoDays"`
}

type archiveHostRow struct {
	HostID            string              `json:"hostId"`
	Name              string              `json:"name"`
	Registered        bool                `json:"registered"`
	StateStatus       string              `json:"stateStatus"`
	Containers        int                 `json:"containers"`
	Horizon           *string             `json:"horizon"`
	OldestLine        *string             `json:"oldestLine"`
	RowsLast24h       uint64              `json:"rowsLast24h"`
	StoredBytesPerDay *float64            `json:"storedBytesPerDay"`
	Collector         archiveCollectorRow `json:"collector"`
}

type archiveCollectorRow struct {
	Status        string  `json:"status"`
	ReportedAt    *string `json:"reportedAt"`
	MaxContainers uint32  `json:"maxContainers"`
	Following     uint32  `json:"following"`
	Backfilling   uint32  `json:"backfilling"`
	Drained       uint32  `json:"drained"`
	OverCap       uint32  `json:"overCap"`
}

// ---- the handler

// stateResult is one registered host's state read.
type stateResult struct {
	ok         bool
	containers int
	horizon    int64
	err        error
}

// status is GET /api/v1/admin/archive/status.
func (h *archiveStatusHandlers) status(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	user, ok := auth.UserFromContext(ctx)
	src := h.src
	if src == nil || src.Usage == nil || src.Summary == nil || src.State == nil || src.Stream == nil ||
		h.hosts == nil || h.agents == nil || !ok || user.Username == "" {
		h.internal(r, errNoArchiveStatus)
		writeError(w, http.StatusInternalServerError, codeInternal)
		return
	}
	budget := h.budget
	if budget <= 0 {
		budget = archiveStatusBudget
	}
	bctx, cancel := context.WithTimeout(ctx, budget)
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
		wg                     sync.WaitGroup
		usage                  logstore.Usage
		usageErr, sumErr, fErr error
		summary                []logstore.HostSummary
		fill                   jetstream.StreamFill
		states                 = make([]stateResult, len(registered))
		sem                    = make(chan struct{}, maxArchiveStateReads)
	)
	wg.Add(3)
	go func() {
		defer wg.Done()
		uctx, c := context.WithTimeout(bctx, archiveUsageTimeout)
		defer c()
		usage, usageErr = src.Usage.Usage(uctx)
	}()
	go func() {
		defer wg.Done()
		summary, sumErr = src.Summary.Summary(bctx, user.Username)
	}()
	go func() {
		defer wg.Done()
		sctx, c := context.WithTimeout(bctx, archiveStreamTimeout)
		defer c()
		fill, fErr = src.Stream(sctx)
	}()
	for i, host := range registered {
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-bctx.Done():
				states[i] = stateResult{err: bctx.Err()}
				return
			}
			states[i] = readState(bctx, src.State, host.ID)
		}()
	}
	wg.Wait()
	if ctx.Err() != nil { // the client went away: write nothing, log nothing
		return
	}

	body := archiveStatusBody{Version: ResponseVersion, Hosts: []archiveHostRow{}}
	if usageErr != nil {
		h.unavailable(r, sourceStore, "", usageErr)
	}
	contents := statusOK
	switch {
	case errors.Is(sumErr, logstore.ErrBusy):
		contents = statusBusy
	case sumErr != nil:
		contents = statusUnavailable
		h.unavailable(r, sourceContents, "", sumErr)
	}
	d := deriveArchiveStatus(usage, usageErr == nil, summary, contents == statusOK)
	body.Store = archiveStore{Status: statusUnavailable}
	if usageErr == nil {
		body.Store = archiveStore{Status: statusOK, SizeBytes: usage.DataBytes, Limit: d.limit,
			Filesystem: archiveFilesystem{TotalBytes: usage.TotalBytes, FreeBytes: usage.FreeBytes, ReadOnly: usage.ReadOnly},
			Settings: archiveSettings{Retention: usage.Retention, MemoryPercent: usage.MemoryPercent,
				MemoryAllowedBytes: usage.AllowedMemory, MemoryLimitBytes: usage.MemoryLimit}}
	}
	body.Contents = archiveContents{Status: contents}
	bySummary := map[string]logstore.HostSummary{}
	if contents == statusOK {
		var oldest int64
		for _, s := range summary {
			bySummary[s.HostID] = s
			body.Contents.Rows += s.Rows
			body.Contents.RowsLast24h += s.RowsLast24h
			if body.Contents.OldestLine == nil || s.First < oldest {
				oldest, body.Contents.OldestLine = s.First, instant(s.First)
			}
		}
	}
	body.Transport = archiveTransport{Status: statusUnavailable}
	if fErr != nil {
		h.unavailable(r, sourceTransport, "", fErr)
	} else {
		body.Transport = archiveTransport{Status: statusOK, Bytes: fill.Bytes, Messages: fill.Msgs,
			MaxBytes: fill.MaxBytes, MaxAgeSeconds: int64(fill.MaxAge / time.Second)}
	}
	body.Projection, body.Warnings = d.projection, d.warnings

	seen := map[string]bool{}
	for i, host := range registered {
		seen[host.ID] = true
		row := archiveHostRow{HostID: host.ID, Name: host.Name, Registered: true, StateStatus: statusUnavailable,
			Collector: h.collector(host.ID)}
		if st := states[i]; st.ok {
			row.StateStatus, row.Containers, row.Horizon = statusOK, st.containers, instant(st.horizon)
		} else {
			h.unavailable(r, sourceState, host.ID, st.err)
		}
		d.storeFigures(&row, bySummary)
		body.Hosts = append(body.Hosts, row)
	}
	for _, s := range summary {
		if contents != statusOK || seen[s.HostID] {
			continue
		}
		seen[s.HostID] = true
		row := archiveHostRow{HostID: s.HostID, StateStatus: statusNotRead, Collector: archiveCollectorRow{Status: collectorNoHeartbeat}}
		d.storeFigures(&row, bySummary)
		body.Hosts = append(body.Hosts, row)
	}
	slices.SortFunc(body.Hosts, func(a, b archiveHostRow) int { return cmp.Compare(a.HostID, b.HostID) })
	body.GeneratedAt = h.now().UTC().Format(time.RFC3339Nano)
	writeJSON(w, http.StatusOK, body)
}

// readState reads one host's document: a missing one is empty and ok; any error is unavailable.
// The horizon is B26's archiveHorizon: the newest last_archived over the host's records.
func readState(ctx context.Context, src history.StateSource, hostID string) stateResult {
	doc, err := src.State(ctx, hostID)
	if err != nil {
		return stateResult{err: err}
	}
	res := stateResult{ok: true, containers: len(doc.GetContainers())}
	for _, rec := range doc.GetContainers() {
		res.horizon = max(res.horizon, rec.GetLastArchivedUnixNano())
	}
	return res
}

// collector is a registered host's heartbeat view of its archive collector (D1).
func (h *archiveStatusHandlers) collector(hostID string) archiveCollectorRow {
	rec, ok := h.agents.Get(hostID)
	switch {
	case !ok:
		return archiveCollectorRow{Status: collectorNoHeartbeat}
	case !rec.Archive.Reported:
		return archiveCollectorRow{Status: collectorNotReported}
	}
	at := rec.ReceivedAt.UTC().Format(time.RFC3339Nano)
	a := rec.Archive
	return archiveCollectorRow{Status: collectorReported, ReportedAt: &at, MaxContainers: a.MaxContainers,
		Following: a.Following, Backfilling: a.Backfilling, Drained: a.Drained, OverCap: a.OverCap}
}

// unavailable writes D22's one line for a failed source: Error for refused credentials, else
// Warn. err never carries a store body (logstore.go) or a flag value (§6.3).
func (h *archiveStatusHandlers) unavailable(r *http.Request, source, hostID string, err error) {
	ctx := r.Context()
	level := slog.LevelWarn
	if errors.Is(err, logstore.ErrAuth) {
		level = slog.LevelError
	}
	attrs := []slog.Attr{logging.RequestID(RequestIDFromContext(ctx)), slog.String(keyArchiveSource, source)}
	if hostID != "" {
		attrs = append(attrs, logging.HostID(hostID))
	}
	h.log.LogAttrs(ctx, level, msgArchiveSourceUnavailable, append(attrs, slog.Any("error", err))...)
}

func (h *archiveStatusHandlers) internal(r *http.Request, err error) {
	ctx := r.Context()
	h.log.LogAttrs(ctx, slog.LevelError, "archive status request failed",
		logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
}

// ---- derivations (spec §6.6): a pure function of the store and summary readings

type archiveDerived struct {
	limit       archiveLimit
	bytesPerRow float64 // defined only when perRow
	perRow      bool
	projection  *archiveProjection
	warnings    []string
}

// storeFigures fills a host row from its summary row, if the store holds one.
func (d archiveDerived) storeFigures(row *archiveHostRow, bySummary map[string]logstore.HostSummary) {
	s, ok := bySummary[row.HostID]
	if !ok {
		return
	}
	row.OldestLine, row.RowsLast24h = instant(s.First), s.RowsLast24h
	if d.perRow {
		v := float64(s.RowsLast24h) * d.bytesPerRow
		row.StoredBytesPerDay = &v
	}
}

// deriveArchiveStatus is spec §6.6: the store's room by mode (D6), the projection from the last
// 24 h's rows at the archive's average stored bytes per row (D7), and the four warnings (D10).
// Store-based figures need storeOK; the per-row basis needs contentsOK too.
func deriveArchiveStatus(u logstore.Usage, storeOK bool, sum []logstore.HostSummary, contentsOK bool) archiveDerived {
	d := archiveDerived{warnings: []string{}}
	if !storeOK {
		return d
	}
	size := u.DataBytes
	switch {
	case u.MaxDiskPercent > 0:
		other := subFloor(subFloor(u.TotalBytes, u.FreeBytes), size)
		d.limit = archiveLimit{Mode: limitPercent, Percent: u.MaxDiskPercent, Bytes: subFloor(u.MaxDiskBytes, other)}
	case u.MaxDiskBytes == 0:
		d.limit = archiveLimit{Mode: limitNone}
	default:
		d.limit = archiveLimit{Mode: limitBytes, Bytes: u.MaxDiskBytes}
	}

	var rows, r24 uint64
	for _, s := range sum {
		rows += s.Rows
		r24 += s.RowsLast24h
	}
	if contentsOK && rows > 0 && size > 0 {
		d.bytesPerRow, d.perRow = float64(size)/float64(rows), true
	}
	if d.perRow && r24 > 0 {
		d.projection = project(d.limit, float64(r24)*d.bytesPerRow, u.Retention)
	}

	if u.ReadOnly {
		d.warnings = append(d.warnings, warnFilesystemFull)
	}
	if d.limit.Mode != limitNone {
		if u.FreeBytes+size < d.limit.Bytes+u.TotalBytes/5 {
			d.warnings = append(d.warnings, warnFilesystemLow)
		}
		if d.limit.Bytes == 0 || float64(size) >= nearLimitRatio*float64(d.limit.Bytes) {
			d.warnings = append(d.warnings, warnNearLimit)
		}
	}
	if d.projection != nil && d.projection.BelowTwoDays {
		d.warnings = append(d.warnings, warnBelowTwoDays)
	}
	return d
}

// project is the reach at bytesPerDay: the disk's days (null in none mode) and retention's days
// (null when not in hostctl's grammar), the smaller deciding; null when neither is known.
func project(limit archiveLimit, bytesPerDay float64, retention string) *archiveProjection {
	p := &archiveProjection{BytesPerDay: bytesPerDay, LimitedBy: "disk"}
	if limit.Mode != limitNone {
		v := float64(limit.Bytes) / bytesPerDay
		p.DiskDays = &v
		p.BelowTwoDays = v < 2
	}
	if m := retentionDaysGrammar.FindStringSubmatch(retention); m != nil {
		n, _ := strconv.ParseFloat(m[1], 64) // 1–7 digits: always parses
		v := n * map[string]float64{"d": 1, "w": 7, "y": 365}[m[2]]
		p.RetentionDays = &v
	}
	switch {
	case p.DiskDays == nil && p.RetentionDays == nil:
		return nil
	case p.RetentionDays != nil && (p.DiskDays == nil || *p.RetentionDays < *p.DiskDays):
		p.ReachDays, p.LimitedBy = *p.RetentionDays, "retention"
	default:
		p.ReachDays = *p.DiskDays
	}
	if math.IsInf(p.ReachDays, 0) || math.IsNaN(p.ReachDays) {
		return nil
	}
	return p
}

// subFloor is a − b, floored at 0.
func subFloor(a, b uint64) uint64 {
	if b >= a {
		return 0
	}
	return a - b
}
