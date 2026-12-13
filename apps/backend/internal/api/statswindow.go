package api

import (
	"errors"
	"net/http"

	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
)

// statswindow.go serves GET /api/v1/hosts/{hostId}/containers/{containerId}/stats/window (spec
// L1-M5-B15; 🔶19 (a)): one bounded Core NATS request to the agent's rpc.stats.window, relayed as
// JSON. The backend keeps no copy of the window: no cache, no map, no goroutine (D12). No query
// parameter is read (D10).
//
// Each sample is exactly the live stats envelope, centrifugo.StatsEnvelope, per-sample version and
// type included, with UTC RFC3339Nano timestamps (D1, D5; scoped exceptions to D-30). Samples keep
// the agent's order, oldest first, and are never sorted (D11). An unsampled, aged-out, nonexistent
// or beyond-the-cap container is 200 with samples [] (D4).
//
// Statuses — the documentation of record (spec §6.4). First match wins; every body is no-store.
//
//	success, including empty and truncated                                  200 statsWindowBody
//	no or bad session                                                       401 unauthenticated
//	bad hostId / containerId                                                400 invalid_host_id / invalid_container_id
//	authz false / error                                                     403 forbidden / 500 internal_error
//	unregistered host                                                       404 host_not_found
//	LIMIT_EXCEEDED (every agent window slot busy; transient)                503 busy (D3)
//	host offline: refused unasked, or asked and unanswered (B07)            503 host_unavailable + hostId + hostStatus "offline"
//	timeout, no responder, not connected, DOCKER_UNAVAILABLE                503 host_unavailable + hostId + hostStatus "degraded"
//	CONTAINER_NOT_FOUND (the agent never sends it, D-129; kept for safety)  404 container_not_found
//	INVALID_REQUEST (a well-formed backend id that is not 64-hex)           400 invalid_container_id (D4)
//	a sample whose host_id or container_id disagrees (invariant 8)          502 bad_gateway (D2)
//	undecodable reply, unknown code, CONTAINER_NOT_RUNNING                  502 bad_gateway
//	client cancelled                                                        nothing written
//	anything else                                                           500 internal_error + one Error line

// statsWindowBody is the 200 body. It never carries a subject, request_id, requester_id or error_message.
type statsWindowBody struct {
	Version   int                `json:"version"`
	Samples   []centrifugo.Stats `json:"samples"`   // reply order (oldest first); [] never null (D11)
	Truncated bool               `json:"truncated"` // the agent dropped the oldest samples to fit its bound
}

// newStatsWindowBody converts each sample through the live converter (D1); nil-safe getters
// render a nil resp as [].
func newStatsWindowBody(resp *messagingv1.GetStatsWindowResponse) statsWindowBody {
	samples := make([]centrifugo.Stats, 0, len(resp.GetSamples()))
	for _, s := range resp.GetSamples() {
		samples = append(samples, centrifugo.StatsEnvelope(s))
	}
	return statsWindowBody{Version: ResponseVersion, Samples: samples, Truncated: resp.GetTruncated()}
}

// statsWindow resolves the host, makes exactly one agent request and maps LIMIT_EXCEEDED to a
// transient 503 busy, as the tail does (D3); every other failure renders as on the other
// resource rows.
func (h *resources) statsWindow(w http.ResponseWriter, r *http.Request) {
	hostID, containerID := r.PathValue("hostId"), r.PathValue("containerId")
	if _, ok := h.resolve(w, r, hostID, containerID); !ok {
		return
	}
	resp, err := h.requests.StatsWindow(r.Context(), hostID, containerID)
	switch {
	case errors.Is(err, natsclient.ErrStreamLimitExceeded):
		writeError(w, http.StatusServiceUnavailable, codeBusy)
	case err != nil:
		h.writeFailure(w, r, hostID, containerID, err)
	default:
		writeJSON(w, http.StatusOK, newStatsWindowBody(resp))
	}
}
