package api

import (
	"net/http"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
)

// ResponseVersion is carried by every browser-visible JSON body (MVP_SCOPE.md Q24; spec
// MVP-M1-B03 D14).
const ResponseVersion = 1

// Error codes: the only values an error body carries, never error text (spec MVP-M1-B03 §6.1;
// MVP-M1-B04 D6).
const (
	codeBadRequest           = "bad_request"
	codeInvalidCredentials   = "invalid_credentials" //nolint:gosec // G101: an error code, not a credential
	codeUnsupportedMediaType = "unsupported_media_type"
	codeBusy                 = "busy"
	codeInternal             = "internal_error"
	codeUnauthenticated      = "unauthenticated"
	codeForbidden            = "forbidden"
	codeInvalidHostID        = "invalid_host_id"
	codeInvalidContainerID   = "invalid_container_id"
	codeHostNotFound         = "host_not_found"
	codeContainerNotFound    = "container_not_found"
	codeHostUnavailable      = "host_unavailable"
	codeBadGateway           = "bad_gateway"
	codeInvalidLines         = "invalid_lines" // the log tail's lines query (spec MVP-M5-B14 D9)
	codeInvalidUntil         = "invalid_until" // the log tail's until query (spec MVP-M5-B14 D4)
	// The admin MCP-token API's store refusals (spec L1-M7-B22 D6).
	codeInvalidLabel  = "invalid_label"
	codeInvalidExpiry = "invalid_expiry"
	codeTokenNotFound = "token_not_found"
	codeTooManyTokens = "too_many_tokens"
	// The history routes (spec L1-M9-B26 §6.7): the archive's two states, then each query key's refusal.
	codeArchiveUnavailable = "archive_unavailable"
	codeArchiveDisabled    = "archive_disabled"
	codeInvalidCursor      = "invalid_cursor"
	codeInvalidMode        = "invalid_mode"
	codeInvalidAt          = "invalid_at"
	codeInvalidLimit       = "invalid_limit"
	codeInvalidQ           = "invalid_q"
	codeInvalidCase        = "invalid_case"
	codeInvalidStream      = "invalid_stream"
	codeInvalidLevel       = "invalid_level"
	codeInvalidChain       = "invalid_chain"
	codeInvalidFrom        = "invalid_from"
	codeInvalidTo          = "invalid_to"
	codeInvalidRange       = "invalid_range"
	codeInvalidBuckets     = "invalid_buckets"
	codeInvalidFormat      = "invalid_format"
	// The cross-container search's selector keys (spec L1-M9-W22 D5).
	codeInvalidHosts      = "invalid_hosts"
	codeInvalidContainers = "invalid_containers"
	codeInvalidNames      = "invalid_names"
	codeInvalidServices   = "invalid_services"
	// The admin history delete (spec L1-M9-B28 D6).
	codeContainerNotRemoved = "container_not_removed"
	// The metrics history (spec L2-M2-B05 D32): not recorded, a state or store outage, the points key.
	codeMetricsDisabled    = "metrics_disabled"
	codeMetricsUnavailable = "metrics_unavailable"
	codeInvalidPoints      = "invalid_points"
)

// The two hostStatus values a host_unavailable 503 carries (spec L1-M2-B07 D7). degraded is a
// per-request outcome: the host was asked and gave no usable answer, Docker-down included (spec
// MVP-M1-B04 D6, D12). offline is the derived status: the host was refused unasked, or asked and
// not answered, while its heartbeats have expired (L1-M2-B07 D5).
const (
	hostStatusDegraded = "degraded"
	hostStatusOffline  = string(agents.StatusOffline)
)

// errorBody is every error response. HostID and HostStatus appear only on the host_unavailable
// 503, so every other body stays {"version":1,"error":"<code>"} (spec MVP-M1-B04 G1).
type errorBody struct {
	Version    int    `json:"version"`
	Error      string `json:"error"`
	HostID     string `json:"hostId,omitempty"`
	HostStatus string `json:"hostStatus,omitempty"`
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, errorBody{Version: ResponseVersion, Error: code})
}

// writeHostUnavailable is the one host_unavailable 503, naming hostID and hostStatus (D6;
// spec L1-M2-B07 D7).
func writeHostUnavailable(w http.ResponseWriter, hostID, hostStatus string) {
	writeJSON(w, http.StatusServiceUnavailable, errorBody{
		Version: ResponseVersion, Error: codeHostUnavailable, HostID: hostID, HostStatus: hostStatus,
	})
}
