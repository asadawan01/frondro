package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/agents"
	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/natsgrants"
	"github.com/asadawan01/frondro/packages/logging"
	"github.com/asadawan01/frondro/packages/subjects"
)

// adminhosts.go serves the admin host API under /api/v1/admin/hosts (L2_SCOPE.md §3.2.1, §3.4.4; spec
// L2-M5-B12 §6.1, §6.2): eight routes over the issuer service, which alone decides what a host allows (D-400).
// Its states, actions, codes and messages are passed on as they are; this file adds what only the backend
// knows: who acted, whether this server can take remote hosts at all, and whether the issuer answered. A
// one-time token travels only in the two 201 answers.
//
// Statuses — the documentation of record. First match wins. From row 3 on a body has exactly the four fields
// of hostErrorBody.
//
//	1 no or bad session / not admin / the check failed      401 / 403 / 500 (withSession, adminGuard)
//	2 another method on a path                               405 with Allow (ServeMux)
//	3 host management is off                                 503 host_management_off
//	4 not application/json                                   415 unsupported_media_type
//	  > 4 KiB, not the object, a field too many or too few   400 bad_request
//	5 {hostId} is no host id; a new id is not lower-case     400 invalid_host_id
//	6 create, new token: remote hosts cannot reach central   409 central_not_set_up
//	7 the issuer refused or failed                           its own status, code, message and changed
//	8 the issuer was not reached, or list got no answer      503 issuer_unavailable
//	9 a change got no usable answer                          503 outcome_unknown
//
// Rows 5 to 9 and every successful change write the one `host management` line (hostAction).

// MaxHostBodyBytes caps the request bodies of the admin host routes and of the enroll route.
const MaxHostBodyBytes = 4 << 10

// hostChangeWriteWindow is how long a changing route may take to answer. The issuer's client gives up after
// 50 s, which is longer than the server's WriteTimeout (D1).
const hostChangeWriteWindow = 60 * time.Second

// The fixed messages: plain English, and never a value the caller sent.
const (
	msgHostManagementOff = "Host management is off on this server: ISSUER_URL is not set."
	msgBadRequest        = "The request is not the expected JSON object."
	msgMediaType         = "Send the request as application/json."
	msgInvalidNewHostID  = "A host id has 1 to 64 characters: lower-case letters, digits, _ and -."
	msgInvalidHostID     = "This is not a host id."
	msgLoopback          = "Only this machine can reach the central NATS server: NATS_PUBLISH_ADDR is a loopback address. " +
		"Set NATS_PUBLISH_ADDR and NATS_TLS_SERVER_NAMES as in the operator runbook, section 1, then run make up."
	msgNotOnCertificate = "NATS_PUBLISH_ADDR is not on the NATS server certificate, so a new host could not verify the server. " +
		"Add it to NATS_TLS_SERVER_NAMES as in the operator runbook, section 1, then run make up."
	msgIssuerUnavailable = "The issuer service does not answer. Nothing was changed. Everything but host management keeps working."
	msgOutcomeUnknown    = "The issuer did not answer in time. The change may have been made: reload the list before you repeat it."
)

// The operations in the action line, by the issuer's own names, so that its line and ours agree (D16).
const (
	opList        = "list"
	opCreate      = "create"
	opEdit        = "edit"
	opNewToken    = "new_token"
	opCancelToken = "cancel_token"
	opCancel      = "cancel"
	opFinish      = "finish"
	opRemove      = "remove"
	opRedeem      = "redeem"
)

// The four outcomes in the action line.
const (
	hostOutcomeOK      = "ok"
	hostOutcomeRefused = "refused"
	hostOutcomeFailed  = "failed"
	hostOutcomeUnknown = "unknown"
)

// adminHostHandlers serves the eight admin host rows of protectedRoutes, behind withSession and adminGuard.
type adminHostHandlers struct {
	log     *slog.Logger
	issuer  *issuer.Client      // nil → 503 host_management_off
	central *enrollment.Central // nil → 503 host_management_off
	agents  AgentRecords        // nil → no rotation has a restart
}

// adminHostView is a host as the browser sees it: exactly these keys, every value the issuer's but
// Rotation.RestartedAt.
type adminHostView struct {
	HostID           string            `json:"hostId"`
	Name             string            `json:"name"`
	Description      string            `json:"description"`
	State            issuer.State      `json:"state"`
	HoldsOwnKey      bool              `json:"holdsOwnKey"`
	Protected        issuer.Protection `json:"protected"`
	IdentityIssuedAt *string           `json:"identityIssuedAt"`
	Token            *hostTokenView    `json:"token"`
	Actions          []issuer.Action   `json:"actions"` // never nil
	CLIHint          string            `json:"cliHint"`
	Rotation         *rotationView     `json:"rotation"` // null except in rotation_waiting
}

// rotationView is what the page needs to offer Finish. RestartedAt is this backend's own observation, the
// one value here that is not the issuer's.
type rotationView struct {
	RestartedAt     *string `json:"restartedAt"`     // first heartbeat of the session that replaced another one after the identity was issued
	PreviousRevoked bool    `json:"previousRevoked"` // a Finish has begun
}

type hostTokenView struct {
	Kind      issuer.Kind `json:"kind"`
	IssuedAt  string      `json:"issuedAt"`
	ExpiresAt string      `json:"expiresAt"`
	Expired   bool        `json:"expired"`
}

type hostListBody struct {
	Version         int             `json:"version"`
	Hosts           []adminHostView `json:"hosts"` // never nil
	TokenTTLSeconds int64           `json:"tokenTtlSeconds"`
	Enrollment      enrollmentView  `json:"enrollment"`
}

// enrollmentView is what the page builds a host's command from (D6).
type enrollmentView struct {
	URL     string             `json:"url"`
	Pin     string             `json:"pin"`
	Problem enrollment.Problem `json:"problem"`
}

type hostCreatedBody struct {
	Version   int           `json:"version"`
	Host      adminHostView `json:"host"`
	Kind      issuer.Kind   `json:"kind"`
	Secret    string        `json:"secret"` //nolint:gosec // G117: one of the two replies that deliver a token (spec L2-M5-B12 D30)
	ExpiresAt string        `json:"expiresAt"`
}

type hostTokenBody struct {
	Version   int         `json:"version"`
	HostID    string      `json:"hostId"`
	Kind      issuer.Kind `json:"kind"`
	Secret    string      `json:"secret"` //nolint:gosec // G117: one of the two replies that deliver a token (spec L2-M5-B12 D30)
	ExpiresAt string      `json:"expiresAt"`
}

type hostEditedBody struct {
	Version int           `json:"version"`
	Host    adminHostView `json:"host"`
}

type hostFinishedBody struct {
	Version     int           `json:"version"`
	Host        adminHostView `json:"host"`
	RetiredFile string        `json:"retiredFile"`
}

type hostRemovedBody struct {
	Version     int    `json:"version"`
	RetiredFile string `json:"retiredFile"`
}

// list is GET /api/v1/admin/hosts. It is not an action, so only a failure writes a line.
func (h *adminHostHandlers) list(w http.ResponseWriter, r *http.Request) {
	a, ok := h.begin(w, r, opList)
	if !ok {
		return
	}
	ctx := r.Context()
	out, err := h.issuer.List(issuer.WithRequestID(ctx, RequestIDFromContext(ctx)))
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) { // the client went away
			return
		}
		a.fail(w, err)
		return
	}
	views := make([]adminHostView, 0, len(out.Hosts))
	for _, host := range out.Hosts {
		views = append(views, h.view(host))
	}
	writeJSON(w, http.StatusOK, hostListBody{Version: ResponseVersion, Hosts: views, TokenTTLSeconds: out.TokenTTLSeconds,
		Enrollment: enrollmentView{URL: h.central.URL, Pin: h.central.Pin, Problem: h.central.Problem}})
}

// create is POST /api/v1/admin/hosts: a pending host and its first token.
func (h *adminHostHandlers) create(w http.ResponseWriter, r *http.Request) {
	a, ok := h.begin(w, r, opCreate)
	if !ok {
		return
	}
	var req struct {
		HostID      *string `json:"hostId"`
		Name        *string `json:"name"`
		Description *string `json:"description"`
	}
	if !decodeHostBody(w, r, &req, func() bool { return req.HostID != nil && req.Name != nil && req.Description != nil }) {
		return
	}
	if natsgrants.ValidateHost(*req.HostID) != nil { // stricter than the issuer's own check (D8)
		a.refuse(w, http.StatusBadRequest, codeInvalidHostID, msgInvalidNewHostID)
		return
	}
	a.hostID = *req.HostID
	if !h.remoteReady(w, a) {
		return
	}
	out, err := h.issuer.Create(changeContext(w, r), issuer.NewHost{HostID: a.hostID, Name: *req.Name, Description: *req.Description})
	if err == nil && (out.Host == nil || out.Token.Reveal() == "") {
		err = errIncompleteAnswer
	}
	if err != nil {
		a.fail(w, err)
		return
	}
	a.ok()
	writeJSON(w, http.StatusCreated, hostCreatedBody{Version: ResponseVersion, Host: h.view(*out.Host), Kind: issuer.KindEnroll,
		Secret: out.Token.Reveal(), ExpiresAt: hostTime(out.ExpiresAt)})
}

// edit is PATCH /api/v1/admin/hosts/{hostId}.
func (h *adminHostHandlers) edit(w http.ResponseWriter, r *http.Request) {
	a, ok := h.begin(w, r, opEdit)
	if !ok {
		return
	}
	var req struct {
		Name        *string `json:"name"`
		Description *string `json:"description"`
	}
	if !decodeHostBody(w, r, &req, func() bool { return req.Name != nil && req.Description != nil }) || !a.pathHost(w, r) {
		return
	}
	host, err := h.issuer.Edit(changeContext(w, r), a.hostID, *req.Name, *req.Description)
	if err != nil {
		a.fail(w, err)
		return
	}
	a.ok()
	writeJSON(w, http.StatusOK, hostEditedBody{Version: ResponseVersion, Host: h.view(host)})
}

// newToken is POST /api/v1/admin/hosts/{hostId}/token: on a registered host it starts a rotation.
func (h *adminHostHandlers) newToken(w http.ResponseWriter, r *http.Request) {
	a, ok := h.begin(w, r, opNewToken)
	if !ok {
		return
	}
	var req struct {
		RestartRotation *bool `json:"restartRotation"`
	}
	if !decodeHostBody(w, r, &req, func() bool { return req.RestartRotation != nil }) {
		return
	}
	a.restart = *req.RestartRotation
	if !a.pathHost(w, r) || !h.remoteReady(w, a) {
		return
	}
	out, err := h.issuer.IssueToken(changeContext(w, r), a.hostID, a.restart)
	if err == nil && out.Token.Reveal() == "" {
		err = errIncompleteAnswer
	}
	if err != nil {
		a.fail(w, err)
		return
	}
	a.kind = out.Kind
	a.ok()
	writeJSON(w, http.StatusCreated, hostTokenBody{Version: ResponseVersion, HostID: a.hostID, Kind: out.Kind,
		Secret: out.Token.Reveal(), ExpiresAt: hostTime(out.ExpiresAt)})
}

// cancelToken is DELETE /api/v1/admin/hosts/{hostId}/token: 204, also when there is none.
func (h *adminHostHandlers) cancelToken(w http.ResponseWriter, r *http.Request) {
	h.withoutBody(w, r, opCancelToken, func(ctx context.Context, hostID string) (any, error) {
		return nil, h.issuer.CancelToken(ctx, hostID)
	})
}

// cancel is POST /api/v1/admin/hosts/{hostId}/cancel: the pending host and its token are gone.
func (h *adminHostHandlers) cancel(w http.ResponseWriter, r *http.Request) {
	h.withoutBody(w, r, opCancel, func(ctx context.Context, hostID string) (any, error) {
		return nil, h.issuer.Cancel(ctx, hostID)
	})
}

// finish is POST /api/v1/admin/hosts/{hostId}/finish: the previous identity of a rotation is revoked.
func (h *adminHostHandlers) finish(w http.ResponseWriter, r *http.Request) {
	h.withoutBody(w, r, opFinish, func(ctx context.Context, hostID string) (any, error) {
		out, err := h.issuer.Finish(ctx, hostID)
		return hostFinishedBody{Version: ResponseVersion, Host: h.view(out.Host), RetiredFile: out.RetiredFile}, err
	})
}

// remove is DELETE /api/v1/admin/hosts/{hostId}. A repeat is the issuer's 404: nothing here can tell it from
// an id that never existed (D14).
func (h *adminHostHandlers) remove(w http.ResponseWriter, r *http.Request) {
	h.withoutBody(w, r, opRemove, func(ctx context.Context, hostID string) (any, error) {
		out, err := h.issuer.Remove(ctx, hostID)
		return hostRemovedBody{Version: ResponseVersion, RetiredFile: out.RetiredFile}, err
	})
}

// withoutBody runs a change of one host whose request has no body. A nil answer is a 204.
func (h *adminHostHandlers) withoutBody(w http.ResponseWriter, r *http.Request, op string, change func(ctx context.Context, hostID string) (any, error)) {
	a, ok := h.begin(w, r, op)
	if !ok || !a.pathHost(w, r) {
		return
	}
	out, err := change(changeContext(w, r), a.hostID)
	if err != nil {
		a.fail(w, err)
		return
	}
	a.ok()
	if out == nil {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// begin answers host_management_off, or starts the request's action by the session user.
func (h *adminHostHandlers) begin(w http.ResponseWriter, r *http.Request, op string) (*hostAction, bool) {
	if h.issuer == nil || h.central == nil {
		writeHostError(w, http.StatusServiceUnavailable, codeHostManagementOff, msgHostManagementOff, false)
		return nil, false
	}
	user, _ := auth.UserFromContext(r.Context()) // withSession populated it; adminGuard admitted it
	return &hostAction{ctx: r.Context(), log: h.log, op: op, by: slog.String(keyUserID, user.Username)}, true
}

// remoteReady refuses to hand out a token that no remote host could use (D9).
func (h *adminHostHandlers) remoteReady(w http.ResponseWriter, a *hostAction) bool {
	switch h.central.Problem {
	case "":
		return true
	case enrollment.Loopback:
		a.refuse(w, http.StatusConflict, codeCentralNotSetUp, msgLoopback)
	default:
		a.refuse(w, http.StatusConflict, codeCentralNotSetUp, msgNotOnCertificate)
	}
	return false
}

// errIncompleteAnswer is a success of the issuer that lacks what was asked for: the change was made, but
// there is nothing to show.
var errIncompleteAnswer = fmt.Errorf("%w: the answer is incomplete", issuer.ErrUnavailable)

// changeContext is the context of a changing call: it outlives the client, so that a closed browser tab does
// not turn a finished change into an unknown one, and it is bounded by the issuer client's own limit. The
// response's write deadline moves with it. A deadline that cannot be moved only cuts the answer (D1).
func changeContext(w http.ResponseWriter, r *http.Request) context.Context {
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(hostChangeWriteWindow))
	ctx := context.WithoutCancel(r.Context())
	return issuer.WithRequestID(ctx, RequestIDFromContext(ctx))
}

// neverSent reports whether err is a call whose connection was never made, so nothing can have changed.
func neverSent(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

// decodeHostBody reads one strict object into v and requires complete. It answers a refusal itself.
func decodeHostBody(w http.ResponseWriter, r *http.Request, v any, complete func() bool) bool {
	status, code := readJSONBody(w, r, MaxHostBodyBytes, v)
	if code == "" && !complete() {
		status, code = http.StatusBadRequest, codeBadRequest
	}
	if code == "" {
		return true
	}
	message := msgBadRequest
	if code == codeUnsupportedMediaType {
		message = msgMediaType
	}
	writeHostError(w, status, code, message, false)
	return false
}

// view is host for the browser. Every answer with a host uses it, so that none of them loses the rotation.
func (h *adminHostHandlers) view(host issuer.Host) adminHostView {
	v := adminHostView{HostID: host.HostID, Name: host.Name, Description: host.Description, State: host.State, HoldsOwnKey: host.HoldsOwnKey,
		Protected: host.Protected, Actions: append([]issuer.Action{}, host.Actions...), CLIHint: host.CLIHint}
	if host.IdentityIssuedAt != nil {
		at := hostTime(*host.IdentityIssuedAt)
		v.IdentityIssuedAt = &at
	}
	if t := host.Token; t != nil {
		v.Token = &hostTokenView{Kind: t.Kind, IssuedAt: hostTime(t.IssuedAt), ExpiresAt: hostTime(t.ExpiresAt), Expired: t.Expired}
	}
	if host.State == issuer.StateRotationWaiting {
		v.Rotation = &rotationView{PreviousRevoked: host.PreviousRevoked}
		if h.agents != nil && host.IdentityIssuedAt != nil {
			if rec, ok := h.agents.Get(host.HostID); ok {
				if began, ok := restartedSince(rec, *host.IdentityIssuedAt); ok {
					at := hostTime(began)
					v.Rotation.RestartedAt = &at
				}
			}
		}
	}
	return v
}

// issuedMargin covers the whole seconds of an identity's issue time.
const issuedMargin = time.Second

// restartedSince returns when the agent's newest session began, if it replaced another session after issued.
// It shows a restart, not which identity the agent uses (spec L2-M5-W24 D2, D3). A backend that started later
// knows one session only, and one session proves nothing. Two that overlap are two agents.
func restartedSince(rec agents.Liveness, issued time.Time) (time.Time, bool) {
	if len(rec.Sessions) < 2 { // newest LastReceivedAt first, so [1] speaks for all others
		return time.Time{}, false
	}
	began := rec.Sessions[0].FirstReceivedAt
	return began, began.After(issued.Add(issuedMargin)) && rec.Sessions[1].LastReceivedAt.Before(began)
}

func hostTime(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// The action line's message and the keys that name nothing outside these routes.
const (
	msgHostManagement  = "host management"
	keyUserID          = "user_id" // L2_DESIGN.md §6.6
	keyRemoteAddr      = "remote_addr"
	keyOutcome         = "outcome"
	keyRestartRotation = "restart_rotation"
)

// hostAction is one request that acts on a host, and the one line it writes: who, which host and the outcome
// (L2_SCOPE.md §3.4.4; spec L2-M5-B12 §6.4). The line never holds a token, a key, a JWT, a name, a
// description, a message of the issuer or an id that was refused.
type hostAction struct {
	ctx     context.Context //nolint:containedctx // it lives as long as its request
	log     *slog.Logger
	op      string
	by      slog.Attr // the user, or the peer's address of an enrollment
	hostID  string    // "" until it passed the id check
	kind    issuer.Kind
	restart bool
}

// pathHost takes the host from the path, or answers invalid_host_id. Older hosts may have upper-case ids.
func (a *hostAction) pathHost(w http.ResponseWriter, r *http.Request) bool {
	id := r.PathValue("hostId")
	if subjects.ValidateHostID(id) != nil {
		a.refuse(w, http.StatusBadRequest, codeInvalidHostID, msgInvalidHostID)
		return false
	}
	a.hostID = id
	return true
}

func (a *hostAction) ok() { a.write(hostOutcomeOK, "", false, nil) }

// refuse answers a refusal of the backend's own.
func (a *hostAction) refuse(w http.ResponseWriter, status int, code, message string) {
	a.write(hostOutcomeRefused, code, false, nil)
	writeHostError(w, status, code, message, false)
}

// fail answers an error of the issuer's client on an admin route.
func (a *hostAction) fail(w http.ResponseWriter, err error) {
	var answered *issuer.Error
	if errors.As(err, &answered) {
		status, outcome := answered.Code.Status(), hostOutcomeFailed
		switch {
		case answered.Code == issuer.CodeUnconfirmed:
			outcome = hostOutcomeUnknown
		case status < http.StatusInternalServerError:
			outcome = hostOutcomeRefused
		}
		a.write(outcome, string(answered.Code), answered.Changed, nil)
		writeHostError(w, status, string(answered.Code), answered.Message, answered.Changed)
		return
	}
	if a.op == opList || neverSent(err) {
		a.write(hostOutcomeFailed, codeIssuerUnavailable, false, err)
		writeHostError(w, http.StatusServiceUnavailable, codeIssuerUnavailable, msgIssuerUnavailable, false)
		return
	}
	a.write(hostOutcomeUnknown, codeOutcomeUnknown, false, err)
	writeHostError(w, http.StatusServiceUnavailable, codeOutcomeUnknown, msgOutcomeUnknown, false)
}

// write is the line. cause is an error of the issuer's client, which never quotes a body.
func (a *hostAction) write(outcome, code string, changed bool, cause error) {
	level := slog.LevelWarn
	if outcome == hostOutcomeOK || outcome == hostOutcomeRefused {
		level = slog.LevelInfo
	}
	attrs := []slog.Attr{slog.String("op", a.op), a.by}
	if a.hostID != "" {
		attrs = append(attrs, logging.HostID(a.hostID))
	}
	attrs = append(attrs, slog.String(keyOutcome, outcome))
	if code != "" {
		attrs = append(attrs, slog.String("code", code))
	}
	if changed {
		attrs = append(attrs, slog.Bool("changed", true))
	}
	if a.kind != "" {
		attrs = append(attrs, slog.String("kind", string(a.kind)))
	}
	if a.restart {
		attrs = append(attrs, slog.Bool(keyRestartRotation, true))
	}
	attrs = append(attrs, logging.RequestID(RequestIDFromContext(a.ctx)))
	if cause != nil {
		attrs = append(attrs, slog.String("error", cause.Error()))
	}
	a.log.LogAttrs(a.ctx, level, msgHostManagement, attrs...)
}
