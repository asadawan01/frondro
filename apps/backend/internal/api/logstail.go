package api

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// logstail.go serves GET /api/v1/hosts/{hostId}/containers/{containerId}/logs/tail (spec
// MVP-M5-B14): one bounded Core NATS request to the agent's rpc.logs.tail, relayed as JSON. It
// publishes nothing, starts no goroutine and logs no line content (invariants 2, 5, 6).
//
// Query: lines is 1..5000, and the browser sends the viewer's Initial tail choice (🔶10,
// MVP-M6-W14); omitted sends 0, the agent's DEFAULT_TAIL_LINES fallback (D9). until is RFC 3339
// in (epoch, 2262-04-11T23:47:16.854775807Z] and is passed through unclamped; omitted sends
// until_unix_nano = 0, so the host's daemon cuts at its own now (L1-M2-B12 D1). Docker applies
// tail before until, so a past until can return fewer lines or none (R3) — the browser omits it.
// The echoed until bounds every entry's stamp: the until sent, else the newest entry's Docker
// stamp, else the backend's now (L1-M2-B12 D2).
//
// Statuses — the documentation of record (spec §6.4, D3). First match wins; every body is no-store.
//
//	success, including truncated                                   200 tailBody
//	no or bad session                                              401 unauthenticated
//	bad hostId / containerId                                       400 invalid_host_id / invalid_container_id
//	bad lines / until                                              400 invalid_lines / invalid_until
//	authz false / error                                            403 forbidden / 500 internal_error
//	unregistered host                                              404 host_not_found
//	LIMIT_EXCEEDED (every agent tail slot busy; transient)         503 busy
//	host offline: refused unasked, or asked and unanswered (B07)   503 host_unavailable + hostId + hostStatus "offline"
//	timeout, no responder, not connected, DOCKER_UNAVAILABLE       503 host_unavailable + hostId + hostStatus "degraded"
//	CONTAINER_NOT_FOUND                                            404 container_not_found
//	INVALID_REQUEST                                                400 invalid_container_id
//	undecodable reply, unknown code, CONTAINER_NOT_RUNNING         502 bad_gateway
//	client cancelled                                               nothing written
//	anything else                                                  500 internal_error + one Error line

// maxTailLines mirrors the agent's bound (apps/agent/internal/docker/logs.go, not importable).
const maxTailLines = 5000

// tailQuery is a validated query. A zero until means it was omitted.
type tailQuery struct {
	lines uint32
	until time.Time
}

// parseTailQuery validates lines, then until, reading only each key's first value; it rejects,
// never clamps, a bad lines (D9). code is "" when the query is valid.
func parseTailQuery(q url.Values) (tailQuery, string) {
	var tq tailQuery
	if q.Has("lines") {
		n, err := strconv.ParseUint(q.Get("lines"), 10, 32)
		if err != nil || n < 1 || n > maxTailLines {
			return tailQuery{}, codeInvalidLines
		}
		tq.lines = uint32(n)
	}
	if q.Has("until") {
		// Compare before any UnixNano: it is undefined outside roughly 1678–2262 (spec §7 F3).
		// Rejected, never clamped or saturated (L1-M2-B12 D3); the epoch is not "omitted" (D4).
		u, err := time.Parse(time.RFC3339Nano, q.Get("until"))
		if err != nil || !natsclient.UntilInRange(u) {
			return tailQuery{}, codeInvalidUntil
		}
		tq.until = u
	}
	return tq, ""
}

// tailEntryView is one line, rendered exactly as the live log_batch entry (D10).
type tailEntryView struct {
	Timestamp     string `json:"timestamp"`     // UTC RFC3339Nano; the epoch when Docker gave none
	Stream        string `json:"stream"`        // "stdout" | "stderr"
	Message       string `json:"message"`       // byte-identical to the live entry
	DataTruncated bool   `json:"dataTruncated"` // a rune-aligned prefix of the line (A14 D6)
}

// tailBody is the 200 body. It never carries a subject, request_id, requester_id or error_message.
type tailBody struct {
	Version   int             `json:"version"`
	Entries   []tailEntryView `json:"entries"`   // reply order (oldest first); [] never null
	Truncated bool            `json:"truncated"` // the agent dropped older lines to fit its bound
	Until     string          `json:"until"`     // an upper bound on every entry's stamp (L1-M2-B12 D2), UTC RFC3339Nano
}

// tailCut is the 200 body's until (L1-M2-B12 D2): sent if non-zero; else the largest
// timestamp_unix_nano > 0 among resp's entries (not the last: stdout and stderr interleave), on
// the host's clock; else now. Nil-safe on resp.
func tailCut(resp *messagingv1.TailLogsResponse, sent, now time.Time) time.Time {
	if !sent.IsZero() {
		return sent
	}
	var newest int64
	for _, e := range resp.GetEntries() {
		newest = max(newest, e.GetTimestampUnixNano())
	}
	if newest > 0 {
		return time.Unix(0, newest)
	}
	return now
}

// newTailBody keeps the agent's order (D14); nil-safe getters render a nil resp as [].
func newTailBody(resp *messagingv1.TailLogsResponse, cut time.Time) tailBody {
	entries := make([]tailEntryView, 0, len(resp.GetEntries()))
	for _, e := range resp.GetEntries() {
		ts, stream, message := centrifugo.RenderLogLine(e.GetTimestampUnixNano(), e.GetStream(), e.GetData())
		entries = append(entries, tailEntryView{Timestamp: ts, Stream: stream, Message: message, DataTruncated: e.GetDataTruncated()})
	}
	return tailBody{
		Version:   ResponseVersion,
		Entries:   entries,
		Truncated: resp.GetTruncated(),
		Until:     time.Unix(0, cut.UnixNano()).UTC().Format(time.RFC3339Nano),
	}
}

// tailLogs validates the query before the registry (so a 400 reads nothing), sends the client's
// until as given — zero when omitted, so no backend instant goes on the wire (L1-M2-B12 D1) — and
// maps LIMIT_EXCEEDED to a transient 503 busy, as does only the other pooled read, the stats
// window (D2; L1-M5-B15 D3); every other failure renders as on the other resource rows.
func (h *resources) tailLogs(w http.ResponseWriter, r *http.Request) {
	q, code := parseTailQuery(r.URL.Query())
	if code != "" {
		writeError(w, http.StatusBadRequest, code)
		return
	}
	hostID, containerID := r.PathValue("hostId"), r.PathValue("containerId")
	if _, ok := h.resolve(w, r, hostID, containerID); !ok {
		return
	}
	resp, err := h.requests.TailLogs(r.Context(), hostID, containerID, q.lines, q.until)
	switch {
	case errors.Is(err, natsclient.ErrStreamLimitExceeded):
		writeError(w, http.StatusServiceUnavailable, codeBusy)
	case err != nil:
		h.writeFailure(w, r, hostID, containerID, err)
	default:
		writeJSON(w, http.StatusOK, newTailBody(resp, tailCut(resp, q.until, time.Now())))
	}
}
