package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/authz"
	"github.com/asadawan01/frondro/apps/backend/internal/centrifugo"
	"github.com/asadawan01/frondro/apps/backend/internal/containers"
	"github.com/asadawan01/frondro/apps/backend/internal/hosts"
	"github.com/asadawan01/frondro/apps/backend/internal/natsclient"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	messagingv1 "github.com/asadawan01/frondro/packages/generated-proto/observability/messaging/v1"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// AgentRequests is the consumer-side view of *natsclient.Requests (spec MVP-M1-B02 H1): each call
// is bounded and single-attempt, and every error comes with a nil payload (D-28).
type AgentRequests interface {
	GetHostInfo(ctx context.Context, hostID string) (*messagingv1.HostInfo, error)
	ListContainers(ctx context.Context, hostID string) ([]*messagingv1.ContainerSummary, error)
	GetContainer(ctx context.Context, hostID, containerID string) (*messagingv1.ContainerDetail, error)
	TailLogs(ctx context.Context, hostID, containerID string, lines uint32, until time.Time) (*messagingv1.TailLogsResponse, error) // a zero until is no bound (L1-M2-B12 D4)
	StatsWindow(ctx context.Context, hostID, containerID string) (*messagingv1.GetStatsWindowResponse, error)                       // every sample already matched to hostID/containerID (L1-M5-B15 D2)
}

// HostStatusSource is the consumer-side view of *agents.Tracker: a host's derived status, read in
// memory with no I/O (spec L1-M2-B06 §6.3).
type HostStatusSource interface {
	Status(hostID string) agents.State
}

// AgentRecords is the consumer-side view of *agents.Registry: a host's newest heartbeat record,
// false when none has been accepted since the backend started.
type AgentRecords interface {
	Get(hostID string) (agents.Liveness, bool)
}

// resources serves the read-only resource rows of protectedRoutes (spec MVP-M1-B04 §6.1; the log
// tail, MVP-M5-B14; the stats window, L1-M5-B15).
// The guard has already validated the path ids and authorized the scope. A host-scoped handler
// resolves the host in the registry before its one agent request, on r.Context(), with no
// goroutine (D3, D16).
type resources struct {
	log        *slog.Logger
	hosts      *hosts.Registry
	requests   AgentRequests
	authorizer authz.Authorizer
	status     HostStatusSource        // L1-M2-B06: nil -> both host routes 500 (D13)
	records    AgentRecords            // L1-M2-B06: nil -> both host routes 500 (D13)
	users      persistence.UserCounter // L2-M4-W17: nil -> GET /api/v1/users/count 500 (D4)
	// centralVersion is the binary's build version, never "" (spec L2-M4-W19 D3).
	centralVersion string
}

// unstampedVersion is the build version of a binary built without -X main.version (spec L2-M4-W19
// D3; D-371).
const unstampedVersion = "dev"

// hostView is one host on both host routes. L1-M2-B06 adds the six status fields, additively and
// after description, through the struct the host_status envelope embeds, so REST and the
// envelope render them one way (D5). version stays 1.
type hostView struct {
	HostID      string `json:"hostId"`
	Name        string `json:"name"`
	Description string `json:"description"`
	centrifugo.HostStatusFields
}

// dockerView is the agent's HostInfo; engineVersion avoids colliding with the envelope's version.
type dockerView struct {
	EngineVersion     string `json:"engineVersion"`
	OS                string `json:"os"`
	Architecture      string `json:"architecture"`
	ContainersTotal   uint32 `json:"containersTotal"`
	ContainersRunning uint32 `json:"containersRunning"`
	ContainersPaused  uint32 `json:"containersPaused"`
	ContainersStopped uint32 `json:"containersStopped"`
}

type hostDetailView struct {
	hostView
	Docker dockerView `json:"docker"`
}

// Envelopes carry version at the top level only; items are versioned by them (D5).
type (
	meBody struct {
		Version        int    `json:"version"`
		User           meUser `json:"user"`
		CentralVersion string `json:"centralVersion"` // spec L2-M4-W19 D1, D2: additive, after user
	}
	// meUser is /me's user; the login reply keeps loginUser, without the role (spec L1-M7-B20 D5).
	meUser struct {
		Username string `json:"username"`
		Role     string `json:"role"`
	}
	// userCountBody is GET /api/v1/users/count's reply (spec L2-M4-W17 D4).
	userCountBody struct {
		Version int `json:"version"`
		People  int `json:"people"`
	}
	hostsBody struct {
		Version int        `json:"version"`
		Hosts   []hostView `json:"hosts"`
	}
	hostBody struct {
		Version int            `json:"version"`
		Host    hostDetailView `json:"host"`
	}
	containersBody struct {
		Version    int                  `json:"version"`
		Containers []containers.Summary `json:"containers"`
	}
	containerBody struct {
		Version   int               `json:"version"`
		Container containers.Detail `json:"container"`
	}
)

func viewOf(h hosts.Host, f centrifugo.HostStatusFields) hostView {
	return hostView{HostID: h.ID, Name: h.Name, Description: h.Description, HostStatusFields: f}
}

// statusFields reads hostID's derived status and newest record, both in memory, and renders the
// six fields. The two reads are separate, so a host can briefly show unknown beside a record
// (spec L1-M2-B06 R2); the next read corrects it.
func (h *resources) statusFields(hostID string) centrifugo.HostStatusFields {
	st := h.status.Status(hostID)
	rec, seen := h.records.Get(hostID)
	return centrifugo.HostStatusFieldsOf(st, rec, seen)
}

// me returns the session user and its role, as the store holds it (D8; spec L1-M7-B20 D1, D5),
// and the central stack's build version, verbatim, for every role (spec L2-M4-W19 D1, D4, D5).
func (h *resources) me(w http.ResponseWriter, r *http.Request) {
	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, codeUnauthenticated)
		return
	}
	writeJSON(w, http.StatusOK, meBody{Version: ResponseVersion,
		User: meUser{Username: user.Username, Role: user.Role}, CentralVersion: h.centralVersion})
}

// sreAgentUsername is the SRE agent's service identity (L2 scope §3.4.10; operator runbook §11),
// the one registry user the people count leaves out (spec L2-M4-W17 D2).
const sreAgentUsername = "sre-agent"

// userCount answers how many people share this install: every user record except the SRE agent's
// service identity (spec L2-M4-W17 D2, D4). Any signed-in role may read it; the web's SRE routes
// read it for the ChatGPT plan's single-user rule. It reads the user store only, on every request.
func (h *resources) userCount(w http.ResponseWriter, r *http.Request) {
	if h.users == nil {
		writeError(w, http.StatusInternalServerError, codeInternal)
		return
	}
	n, err := h.users.CountUsersExcept(r.Context(), sreAgentUsername)
	if err != nil {
		h.logError(r, "user count failed", "", "", err)
		writeError(w, http.StatusInternalServerError, codeInternal)
		return
	}
	writeJSON(w, http.StatusOK, userCountBody{Version: ResponseVersion, People: n})
}

// listHosts returns the registered hosts the user may view, in file order, with no NATS call. An
// authz error fails the whole response (D2). Status is read only for a host the user may view,
// from memory (spec L1-M2-B06 §6.3).
func (h *resources) listHosts(w http.ResponseWriter, r *http.Request) {
	if h.authorizer == nil {
		writeError(w, http.StatusForbidden, codeForbidden)
		return
	}
	if h.hosts == nil || h.status == nil || h.records == nil {
		writeError(w, http.StatusInternalServerError, codeInternal)
		return
	}
	ctx := r.Context()
	registered, err := h.hosts.List(ctx)
	if err != nil {
		h.writeFailure(w, r, "", "", err)
		return
	}
	user, _ := auth.UserFromContext(ctx)
	views := make([]hostView, 0, len(registered))
	for _, host := range registered {
		allowed, err := h.authorizer.CanViewHost(ctx, user, host.ID)
		if err != nil {
			h.authzFailed(w, r, host.ID, "", err)
			return
		}
		if allowed {
			views = append(views, viewOf(host, h.statusFields(host.ID)))
		}
	}
	writeJSON(w, http.StatusOK, hostsBody{Version: ResponseVersion, Hosts: views})
}

// getHost returns the registry record plus the agent's live Docker summary (D1). L1-M2-B06 keeps
// the order and the failure path (D9): a nil status source fails before any agent call (D13), and
// the six fields are read after a successful reply. Offline fail-fast sits in front of h.requests:
// the binary passes an *OfflineGate, and its ErrHostOffline renders through writeFailure (spec
// L1-M2-B07 D1).
func (h *resources) getHost(w http.ResponseWriter, r *http.Request) {
	hostID := r.PathValue("hostId")
	if h.status == nil || h.records == nil {
		writeError(w, http.StatusInternalServerError, codeInternal)
		return
	}
	host, ok := h.resolve(w, r, hostID, "")
	if !ok {
		return
	}
	info, err := h.requests.GetHostInfo(r.Context(), hostID)
	if err != nil {
		h.writeFailure(w, r, hostID, "", err)
		return
	}
	view := viewOf(host, h.statusFields(hostID))
	writeJSON(w, http.StatusOK, hostBody{Version: ResponseVersion, Host: hostDetailView{hostView: view, Docker: dockerView{
		EngineVersion:     info.GetDockerVersion(),
		OS:                info.GetOs(),
		Architecture:      info.GetArchitecture(),
		ContainersTotal:   info.GetContainersTotal(),
		ContainersRunning: info.GetContainersRunning(),
		ContainersPaused:  info.GetContainersPaused(),
		ContainersStopped: info.GetContainersStopped(),
	}}})
}

// listContainers returns the host's containers the user may view, in agent order (D2).
func (h *resources) listContainers(w http.ResponseWriter, r *http.Request) {
	hostID := r.PathValue("hostId")
	if h.authorizer == nil { // unreachable behind the guard; fail closed without a panic
		writeError(w, http.StatusForbidden, codeForbidden)
		return
	}
	if _, ok := h.resolve(w, r, hostID, ""); !ok {
		return
	}
	ctx := r.Context()
	list, err := h.requests.ListContainers(ctx, hostID)
	if err != nil {
		h.writeFailure(w, r, hostID, "", err)
		return
	}
	user, _ := auth.UserFromContext(ctx)
	items := make([]containers.Summary, 0, len(list)) // [] for none (G2)
	for _, c := range list {
		allowed, err := h.authorizer.CanViewContainer(ctx, user, hostID, c.GetContainerId())
		if err != nil {
			h.authzFailed(w, r, hostID, c.GetContainerId(), err)
			return
		}
		if allowed {
			items = append(items, containers.FromSummary(c))
		}
	}
	writeJSON(w, http.StatusOK, containersBody{Version: ResponseVersion, Containers: items})
}

// getContainer returns one container; a reply without a container is the agent's fault (502).
func (h *resources) getContainer(w http.ResponseWriter, r *http.Request) {
	hostID, containerID := r.PathValue("hostId"), r.PathValue("containerId")
	if _, ok := h.resolve(w, r, hostID, containerID); !ok {
		return
	}
	detail, err := h.requests.GetContainer(r.Context(), hostID, containerID)
	if err != nil {
		h.writeFailure(w, r, hostID, containerID, err)
		return
	}
	view, ok := containers.FromDetail(detail)
	if !ok {
		writeError(w, http.StatusBadGateway, codeBadGateway)
		return
	}
	writeJSON(w, http.StatusOK, containerBody{Version: ResponseVersion, Container: view})
}

// resolve fails closed on a nil collaborator (500, D15), then reads hostID from the registry
// before any agent request, so an unregistered host is 404 and never reaches NATS (D3).
func (h *resources) resolve(w http.ResponseWriter, r *http.Request, hostID, containerID string) (hosts.Host, bool) {
	if h.hosts == nil || h.requests == nil {
		writeError(w, http.StatusInternalServerError, codeInternal)
		return hosts.Host{}, false
	}
	host, err := h.hosts.Get(r.Context(), hostID)
	if err != nil {
		h.writeFailure(w, r, hostID, containerID, err)
		return hosts.Host{}, false
	}
	return host, true
}

// writeFailure renders err per spec MVP-M1-B04 §6.3, first match wins. No body carries err's text,
// and only the 500 row logs: Requests already logs every agent failure (D6).
func (h *resources) writeFailure(w http.ResponseWriter, r *http.Request, hostID, containerID string, err error) {
	switch {
	case errors.Is(err, context.Canceled): // the client went away: write nothing
		return
	case errors.Is(err, hosts.ErrHostNotFound):
		writeError(w, http.StatusNotFound, codeHostNotFound)
	case errors.Is(err, ErrHostOffline): // before the next row: it wraps ErrHostUnavailable (spec L1-M2-B07 D12)
		writeHostUnavailable(w, hostID, hostStatusOffline)
	case errors.Is(err, natsclient.ErrHostUnavailable): // includes ErrDockerUnavailable (G3)
		writeHostUnavailable(w, hostID, hostStatusDegraded)
	case errors.Is(err, natsclient.ErrContainerNotFound):
		writeError(w, http.StatusNotFound, codeContainerNotFound)
	case errors.Is(err, natsclient.ErrInvalidRequest) && containerID != "":
		writeError(w, http.StatusBadRequest, codeInvalidContainerID)
	case errors.Is(err, natsclient.ErrInvalidRequest): // a host id is not caller input the agent may refuse
		writeError(w, http.StatusBadGateway, codeBadGateway)
	case errors.Is(err, subjects.ErrInvalidHostID):
		writeError(w, http.StatusBadRequest, codeInvalidHostID)
	case errors.Is(err, subjects.ErrInvalidContainerID):
		writeError(w, http.StatusBadRequest, codeInvalidContainerID)
	case errors.Is(err, natsclient.ErrUnexpectedReply):
		writeError(w, http.StatusBadGateway, codeBadGateway)
	default:
		h.logError(r, "resource request failed", hostID, containerID, err)
		writeError(w, http.StatusInternalServerError, codeInternal)
	}
}

// authzFailed is a list-filter authz error: the guard's log line and a 500 (D2).
func (h *resources) authzFailed(w http.ResponseWriter, r *http.Request, hostID, containerID string, err error) {
	h.logError(r, "authorization check failed", hostID, containerID, err)
	writeError(w, http.StatusInternalServerError, codeInternal)
}

func (h *resources) logError(r *http.Request, msg, hostID, containerID string, err error) {
	ctx := r.Context()
	attrs := []slog.Attr{logging.RequestID(RequestIDFromContext(ctx))}
	if hostID != "" {
		attrs = append(attrs, logging.HostID(hostID))
	}
	if containerID != "" {
		attrs = append(attrs, logging.ContainerID(containerID))
	}
	h.log.LogAttrs(ctx, slog.LevelError, msg, append(attrs, slog.Any("error", err))...)
}
