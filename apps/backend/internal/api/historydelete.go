package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/history"
	"github.com/asadawan01/frondro/apps/backend/internal/logstore"
	"github.com/asadawan01/frondro/apps/backend/internal/metricstore"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// historydelete.go serves the admin history-delete resource (L1 🔶22 choice 9a; L1_SCOPE.md
// §3.4.18; spec L1-M9-B28), over both stores since L2-M2-B05 (L2_SCOPE.md §3.4.9; spec L2-M2-B05
// D4–D6): DELETE starts the log store's own asynchronous delete task for one removed container's
// stream and deletes its series on both metric tiers, and GET reports whether a log task is still
// queued or running and whether either metric tier still holds a series. The admin scope's guard
// refuses a non-admin before any handler runs (D1). The backend keeps no state: "active" is the log
// store's /delete/active_tasks listing the stream (D2), "present" a one-point probe per tier. It
// reaches the stores and the two state documents, never an agent (invariant 3), and writes neither
// document: both records stay (D3; D-202).
//
//	DELETE /api/v1/admin/hosts/{hostId}/containers/{containerId}/logs   delete both stores' history   → 202
//	GET    /api/v1/admin/hosts/{hostId}/containers/{containerId}/logs   what either store still holds → 200
//
// Statuses — the documentation of record (spec L1-M9-B28 §6.1; L2-M2-B05 §6.12). First match wins;
// every body is no-store.
//
//	no or bad session                                       401 unauthenticated            (withSession)        both
//	nil authorizer / not admin / admin check error          403 / 403 / 500 + Error        (adminGuard)         both
//	hostId fails subjects.ValidateHostID                    400 invalid_host_id                                 both
//	containerId not 64 lowercase hex                        400 invalid_container_id                            both
//	nil history, hosts, deleter, metrics or metricsDelete;
//	no session user                                         500 internal_error                                  both
//	unregistered host                                       404 host_not_found             (D7)                 both
//	archive state read failed (not ErrNotArchived)          503 archive_unavailable + Warn                      DELETE
//	metrics state read failed                               503 metrics_unavailable + Warn                      both
//	either record live                                      409 container_not_removed                           DELETE
//	neither state records the container                     404 archive_disabled                                DELETE
//	log store: ErrAuth / other                              503 archive_unavailable + Error / + Warn            both
//	metric tier: ErrBusy                                    503 busy                                            both
//	metric tier: ErrAuth / other                            503 metrics_unavailable + Error / + Warn            both
//	client cancelled                                        nothing written                                     both
//	success  DELETE 202 {"version":1,"state":"active"|"none","logs":"started"|"not_recorded","metrics":"deleted"} + one Info line (D28)
//	         GET    200 {"version":1,"state":"active"|"none","logs":"active"|"none","metrics":"present"|"none"}
//	anything else                                           500 internal_error + Error                          both

// adminDeleteBudget is each handler's whole deadline: the two state reads (≤ 3 s each, together),
// then the store calls (together), below the relays' REQUEST_TIMEOUT_MS of 10 s (L1-M9-B28 D14;
// L2-M2-B05 D6; invariant 5).
const (
	adminDeleteBudget     = 8 * time.Second
	adminStateReadTimeout = 3 * time.Second
)

// The change line's message, its keys and its one action (L2-M2-B05 D28), as mcptokens.go's are.
// Host and container go through packages/logging.
const (
	msgHistoryDeleteStarted = "history delete started"
	keyHistoryDeleteAction  = "action"
	keyHistoryDeleteLogs    = "logs"
	historyDeleteAction     = "delete"
)

// The values the resource reports (L1-M9-B28 D2; L2-M2-B05 D5). state keeps B28's meaning: a log
// delete task is queued or running.
const (
	deletionActive      = "active"
	deletionNone        = "none"
	deletionStarted     = "started"
	deletionNotRecorded = "not_recorded"
	deletionDeleted     = "deleted"
	deletionPresent     = "present"
)

// errNotRemoved is a live record: Docker still has the container, or the archiver or the writer
// has not yet seen its removal (D6; L2-M2-B05 D4).
var errNotRemoved = errors.New("api: the container is not removed")

// deletionBody is the resource's one reply shape (D2; L2-M2-B05 D5).
type deletionBody struct {
	Version int    `json:"version"` // ResponseVersion (1)
	State   string `json:"state"`   // "active" or "none": a log delete task
	Logs    string `json:"logs"`    // DELETE "started" | "not_recorded"; GET "active" | "none"
	Metrics string `json:"metrics"` // DELETE "deleted"; GET "present" | "none"
}

// historyDeleteHandlers serves the admin history-delete resource (spec L1-M9-B28; L2-M2-B05). It
// reaches the log store's /delete/* API, the metric tiers' delete and query, and both state
// documents, never an agent (invariant 3).
type historyDeleteHandlers struct {
	h             *historyHandlers    // the same hosts and history.Service; its fail and logFailure
	deleter       logstore.Deleter    // nil → 500 at request time
	metrics       *metricstore.Reader // nil → 500 at request time
	metricsDelete metricstore.Deleter // nil → 500 at request time
}

// remove is DELETE: both states read together, the removal gate (D4), then every store call
// together, all-or-503 (D6).
func (d *historyDeleteHandlers) remove(w http.ResponseWriter, r *http.Request) {
	scope, user, ok := d.begin(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), adminDeleteBudget)
	defer cancel()
	ms := metricstore.Scope(scope)
	var (
		wg       sync.WaitGroup
		recs     []history.Record
		archErr  error
		mrec     metricstore.ContainerRecord
		mfound   bool
		mErr     error
		withRead = func(f func(context.Context)) {
			defer wg.Done()
			sctx, c := context.WithTimeout(ctx, adminStateReadTimeout)
			defer c()
			f(sctx)
		}
	)
	wg.Add(2)
	go withRead(func(c context.Context) { recs, archErr = d.h.history.Archived(c, user, scope.HostID) })
	go withRead(func(c context.Context) { mrec, mfound, mErr = d.metrics.Record(c, ms) })
	wg.Wait()

	archived := false
	if archErr == nil {
		archErr = removedRecord(recs, scope.ContainerID)
	}
	switch {
	case archErr == nil:
		archived = true
	case errors.Is(archErr, history.ErrNotArchived):
		archErr = nil
	}
	switch {
	case archErr != nil && !errors.Is(archErr, errNotRemoved):
		d.fail(w, r, archErr)
		return
	case mErr != nil:
		d.failMetrics(w, r, mErr)
		return
	case archErr != nil || (mfound && mrec.RemovedUnixNano == 0):
		writeError(w, http.StatusConflict, codeContainerNotRemoved)
		return
	case !archived && !mfound:
		writeError(w, http.StatusNotFound, codeArchiveDisabled)
		return
	}

	// The log task only for an archived, removed container; the metric series on both tiers always,
	// which also reaches series an evicted record left behind (D4).
	var logErr error
	tierErr := make([]error, 2)
	for i, tier := range []metricstore.Tier{metricstore.Raw, metricstore.Rollup} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tierErr[i] = d.metricsDelete.Delete(ctx, tier, ms)
		}()
	}
	if archived {
		wg.Add(1)
		go func() {
			defer wg.Done()
			logErr = d.deleter.Delete(ctx, scope)
		}()
	}
	wg.Wait()
	if logErr != nil {
		d.fail(w, r, logErr)
		return
	}
	if err := errors.Join(tierErr...); err != nil {
		d.failMetrics(w, r, err)
		return
	}
	body := deletionBody{Version: ResponseVersion, State: deletionNone, Logs: deletionNotRecorded, Metrics: deletionDeleted}
	if archived {
		body.State, body.Logs = deletionActive, deletionStarted
	}
	d.h.log.LogAttrs(ctx, slog.LevelInfo, msgHistoryDeleteStarted, slog.String(keyHistoryDeleteAction, historyDeleteAction),
		logging.HostID(scope.HostID), logging.ContainerID(scope.ContainerID), slog.String(keyHistoryDeleteLogs, body.Logs))
	writeJSON(w, http.StatusAccepted, body)
}

// status is GET: the log store's active tasks and the metric tiers' probe, together; it reads no
// archive record (D2, D6; L2-M2-B05 D5). A failure on the log side wins.
func (d *historyDeleteHandlers) status(w http.ResponseWriter, r *http.Request) {
	scope, user, ok := d.begin(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), adminDeleteBudget)
	defer cancel()
	var (
		wg             sync.WaitGroup
		active, held   bool
		logErr, metErr error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		active, logErr = d.deleter.Deleting(ctx, scope)
	}()
	go func() {
		defer wg.Done()
		held, metErr = d.metrics.Held(ctx, user.Username, metricstore.Scope(scope))
	}()
	wg.Wait()
	switch {
	case logErr != nil:
		d.fail(w, r, logErr)
		return
	case metErr != nil:
		d.failMetrics(w, r, metErr)
		return
	}
	body := deletionBody{Version: ResponseVersion, State: deletionNone, Logs: deletionNone, Metrics: deletionNone}
	if active {
		body.State, body.Logs = deletionActive, deletionActive
	}
	if held {
		body.Metrics = deletionPresent
	}
	writeJSON(w, http.StatusOK, body)
}

// begin runs rows 3–6 in order: both ids (adminGuard reads no path value), the collaborators and
// the session user, then the registry, so nothing reaches a state or a store before them.
func (d *historyDeleteHandlers) begin(w http.ResponseWriter, r *http.Request) (logstore.Scope, auth.User, bool) {
	scope := logstore.Scope{HostID: r.PathValue("hostId"), ContainerID: r.PathValue("containerId")}
	if subjects.ValidateHostID(scope.HostID) != nil {
		writeError(w, http.StatusBadRequest, codeInvalidHostID)
		return scope, auth.User{}, false
	}
	if !fullContainerID(scope.ContainerID) {
		writeError(w, http.StatusBadRequest, codeInvalidContainerID)
		return scope, auth.User{}, false
	}
	user, ok := auth.UserFromContext(r.Context())
	if d.h == nil || d.h.history == nil || d.h.hosts == nil || d.deleter == nil || d.metrics == nil || d.metricsDelete == nil ||
		!ok || user.Username == "" {
		writeError(w, http.StatusInternalServerError, codeInternal)
		return scope, auth.User{}, false
	}
	if _, err := d.h.hosts.Get(r.Context(), scope.HostID); err != nil {
		d.fail(w, r, err)
		return scope, auth.User{}, false
	}
	return scope, user, true
}

// removedRecord finds id among the host's records: absent is ErrNotArchived, present but live is
// errNotRemoved (409).
func removedRecord(recs []history.Record, id string) error {
	for _, rec := range recs {
		if rec.ID == id {
			if rec.Removed == 0 {
				return errNotRemoved
			}
			return nil
		}
	}
	return history.ErrNotArchived
}

// fail maps the log side's errors: this resource's own two cases, then the history routes' map
// (D8). A store ErrInvalidRequest cannot follow rows 3–4, and is mapped so a future caller cannot
// make it a 500.
func (d *historyDeleteHandlers) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, errNotRemoved):
		writeError(w, http.StatusConflict, codeContainerNotRemoved)
	case errors.Is(err, logstore.ErrInvalidRequest):
		d.h.logFailure(r, slog.LevelWarn, "log history unavailable", err)
		writeError(w, http.StatusServiceUnavailable, codeArchiveUnavailable)
	default:
		d.h.fail(w, r, err)
	}
}

// failMetrics maps the metric side's errors (L2-M2-B05 §6.12): busy without a line, refused
// credentials at Error, every other state or tier failure at Warn, all 503 metrics_unavailable.
func (d *historyDeleteHandlers) failMetrics(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, metricstore.ErrBusy):
		writeError(w, http.StatusServiceUnavailable, codeBusy)
	case errors.Is(err, metricstore.ErrAuth):
		d.h.logFailure(r, slog.LevelError, msgMetricsAuthRefused, err)
		writeError(w, http.StatusServiceUnavailable, codeMetricsUnavailable)
	default:
		d.h.logFailure(r, slog.LevelWarn, msgMetricsHistoryUnavailable, err)
		writeError(w, http.StatusServiceUnavailable, codeMetricsUnavailable)
	}
}
