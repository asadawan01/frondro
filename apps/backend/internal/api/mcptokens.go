package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/packages/logging"
)

// mcptokens.go serves the admin MCP-token API under /api/v1/admin/mcp-tokens (L1_SCOPE.md
// §3.4.17; L1 🔶21; spec L1-M7-B22): list, create, re-date and delete over the token store of
// spec L1-M7-B21. The admin scope's guard refuses a non-admin before any handler runs (spec
// L1-M7-B20 D8, D10). The store holds every record rule; a handler maps its sentinels to codes and
// re-implements none (D6, D7). Bodies are camelCase and closed and carry no hash; the token
// travels only in the create's 201 (D2, D3, D11). Each successful change writes one
// `mcp token changed` line holding the action and the record id only (D9).
//
// Statuses — the documentation of record (spec §6.3). First match wins.
//
//	no or bad session                                                    401 unauthenticated (withSession)
//	nil authorizer / not admin / admin check error                       403 / 403 / 500 (adminGuard)
//	nil MCPTokens                                                        500 internal_error + one Error line (D8)
//	POST, PATCH: Content-Type not application/json                       415 unsupported_media_type
//	POST, PATCH: > 4 KiB, not JSON, wrong type, unknown field, trailing  400 bad_request (D5)
//	POST: label refused by the store                                     400 invalid_label
//	POST, PATCH: expiresAt absent/unparseable/outside 1h–2160h of now    400 invalid_expiry (D4)
//	PATCH, DELETE: unknown or malformed tokenId                          404 token_not_found
//	POST: the store holds 20 records (expired ones count)                409 too_many_tokens
//	client cancelled (context.Canceled)                                  nothing written, nothing logged (D16)
//	any other store error, ErrInvalidRecord included                     500 internal_error + one Error line
//	success                                                              GET 200 · POST 201 · PATCH 200 · DELETE 204
//
// The store checks label → expiry → cap and expiry → id, so a PATCH on an unknown id with a bad
// expiry is 400 invalid_expiry, and with a good one 404 (D4, D7).

// MaxMCPTokenBodyBytes bounds a POST or PATCH body of the admin token API (L1_SCOPE.md :225;
// spec L1-M7-B22 D5; invariant 5).
const MaxMCPTokenBodyBytes = 4 << 10

// The change line's message, its two keys and its three actions (D9). No packages/logging key is
// added: these name nothing outside this file.
const (
	msgMCPTokenChanged = "mcp token changed"
	keyMCPTokenAction  = "action"
	keyMCPTokenID      = "mcp_token_id" //nolint:gosec // G101: a log key, not a credential

	mcpTokenCreated = "created"
	mcpTokenRedated = "redated"
	mcpTokenDeleted = "deleted"
)

// errNoMCPTokens is a wiring fault, never a client error: main always sets Deps.MCPTokens (spec
// L1-M7-B21 D20), so a nil store is 500 at request time (D8).
var errNoMCPTokens = errors.New("api: no MCP token store configured")

// mcpTokenHandlers serves the four admin token rows of protectedRoutes, behind withSession and
// adminGuard. enabled is Deps.MCPEnabled, reported only: the rows answer either way (D10).
type mcpTokenHandlers struct {
	log     *slog.Logger
	tokens  persistence.MCPTokens // nil → 500 at request time (D8)
	enabled bool
}

// ExpiresAt is a string, so no decode error quotes it; parseExpiry reads it (D4).
type mcpTokenCreateRequest struct {
	Label     string `json:"label"`
	ExpiresAt string `json:"expiresAt"`
}

type mcpTokenRedateRequest struct {
	ExpiresAt string `json:"expiresAt"`
}

// mcpTokenView is a record as the browser sees it: exactly these five keys, never the hash, and no
// expired flag — a client derives it from expiresAt ≤ now (D3; spec L1-M7-B21 H2).
type mcpTokenView struct {
	ID        string `json:"id"`
	Label     string `json:"label"`
	Owner     string `json:"owner"`
	CreatedAt string `json:"createdAt"`
	ExpiresAt string `json:"expiresAt"`
}

type mcpTokenListBody struct {
	Version    int            `json:"version"`
	MCPEnabled bool           `json:"mcpEnabled"`
	Tokens     []mcpTokenView `json:"tokens"` // never nil; creation order, every owner
}

type mcpTokenBody struct {
	Version int          `json:"version"`
	Token   mcpTokenView `json:"token"`
}

type mcpTokenCreatedBody struct {
	Version int          `json:"version"`
	Token   mcpTokenView `json:"token"`
	Secret  string       `json:"secret"` //nolint:gosec // G117: the one reply that delivers the token (spec L1-M7-B22 D11)
}

// list is GET /api/v1/admin/mcp-tokens: every record, whoever owns it.
func (h *mcpTokenHandlers) list(w http.ResponseWriter, r *http.Request) {
	if h.tokens == nil {
		h.fail(w, r, errNoMCPTokens)
		return
	}
	records, err := h.tokens.ListMCPTokens(r.Context())
	if err != nil {
		h.fail(w, r, err)
		return
	}
	views := make([]mcpTokenView, 0, len(records))
	for _, rec := range records {
		views = append(views, mcpTokenViewOf(rec))
	}
	writeJSON(w, http.StatusOK, mcpTokenListBody{Version: ResponseVersion, MCPEnabled: h.enabled, Tokens: views})
}

// create is POST /api/v1/admin/mcp-tokens. The owner is the session user; the token is minted
// here, delivered in the 201 only and dropped on any refusal or failure (D11).
func (h *mcpTokenHandlers) create(w http.ResponseWriter, r *http.Request) {
	if h.tokens == nil {
		h.fail(w, r, errNoMCPTokens)
		return
	}
	var req mcpTokenCreateRequest
	if !decodeMCPTokenBody(w, r, &req) {
		return
	}
	ctx := r.Context()
	secret, sum := auth.NewMCPToken()
	user, _ := auth.UserFromContext(ctx) // withSession populated it; adminGuard admitted it
	rec, err := h.tokens.CreateMCPToken(ctx, persistence.MCPTokenInput{
		Label: req.Label, Owner: user.Username, ExpiresAt: parseExpiry(req.ExpiresAt), SHA256: sum,
	})
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.changed(ctx, mcpTokenCreated, rec.ID)
	writeJSON(w, http.StatusCreated, mcpTokenCreatedBody{Version: ResponseVersion, Token: mcpTokenViewOf(rec), Secret: secret})
}

// redate is PATCH /api/v1/admin/mcp-tokens/{tokenId}. The id goes to the store unvalidated, and
// a label is fixed at creation, so the body holds expiresAt alone (D5; spec L1-M7-B21 D22).
func (h *mcpTokenHandlers) redate(w http.ResponseWriter, r *http.Request) {
	if h.tokens == nil {
		h.fail(w, r, errNoMCPTokens)
		return
	}
	var req mcpTokenRedateRequest
	if !decodeMCPTokenBody(w, r, &req) {
		return
	}
	ctx := r.Context()
	rec, err := h.tokens.SetMCPTokenExpiry(ctx, r.PathValue("tokenId"), parseExpiry(req.ExpiresAt))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	h.changed(ctx, mcpTokenRedated, rec.ID)
	writeJSON(w, http.StatusOK, mcpTokenBody{Version: ResponseVersion, Token: mcpTokenViewOf(rec)})
}

// remove is DELETE /api/v1/admin/mcp-tokens/{tokenId}: 204 with no body, as logout (D3). The
// bearer reads the swapped snapshot, so the token's next /mcp call is 401.
func (h *mcpTokenHandlers) remove(w http.ResponseWriter, r *http.Request) {
	if h.tokens == nil {
		h.fail(w, r, errNoMCPTokens)
		return
	}
	ctx := r.Context()
	id := r.PathValue("tokenId")
	if err := h.tokens.DeleteMCPToken(ctx, id); err != nil {
		h.fail(w, r, err)
		return
	}
	h.changed(ctx, mcpTokenDeleted, id)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

// changed writes the one change line: the action and the record id, nothing else — no request
// id, label, owner, expiry, token or hash (D9).
func (h *mcpTokenHandlers) changed(ctx context.Context, action, id string) {
	h.log.LogAttrs(ctx, slog.LevelInfo, msgMCPTokenChanged,
		slog.String(keyMCPTokenAction, action), slog.String(keyMCPTokenID, id))
}

// fail maps a store error to its reply (D6, D16). Only the 500 logs, and no body carries err's
// text; the store's errors carry no token, hash or owner (spec L1-M7-B21 §6.1).
func (h *mcpTokenHandlers) fail(w http.ResponseWriter, r *http.Request, err error) {
	ctx := r.Context()
	switch {
	case errors.Is(err, context.Canceled): // the client went away; mutate changed nothing
		return
	case errors.Is(err, persistence.ErrInvalidLabel):
		writeError(w, http.StatusBadRequest, codeInvalidLabel)
	case errors.Is(err, persistence.ErrInvalidExpiry):
		writeError(w, http.StatusBadRequest, codeInvalidExpiry)
	case errors.Is(err, persistence.ErrNotFound):
		writeError(w, http.StatusNotFound, codeTokenNotFound)
	case errors.Is(err, persistence.ErrTooManyMCPTokens):
		writeError(w, http.StatusConflict, codeTooManyTokens)
	default:
		h.log.LogAttrs(ctx, slog.LevelError, "mcp token store failed",
			logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, codeInternal)
	}
}

// decodeMCPTokenBody reads a POST or PATCH body as login does (D5): JSON only (415), then one
// strict value within MaxMCPTokenBodyBytes and nothing after it (400). It writes the refusal
// itself. A decode error quotes caller input, so it is never logged or returned.
func decodeMCPTokenBody(w http.ResponseWriter, r *http.Request, v any) bool {
	if status, code := readJSONBody(w, r, MaxMCPTokenBodyBytes, v); code != "" {
		writeError(w, status, code)
		return false
	}
	return true
}

// readJSONBody reads one strict JSON value of at most limit bytes into v. On a refusal it returns the status
// and the code and writes nothing; code is "" on success.
func readJSONBody(w http.ResponseWriter, r *http.Request, limit int64, v any) (status int, code string) {
	if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
		return http.StatusUnsupportedMediaType, codeUnsupportedMediaType
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	dec.DisallowUnknownFields()
	if dec.Decode(v) != nil || !errors.Is(dec.Decode(&struct{}{}), io.EOF) {
		return http.StatusBadRequest, codeBadRequest
	}
	return 0, ""
}

// parseExpiry accepts whatever time.Parse(time.RFC3339, …) accepts — Z or an offset, fractional
// seconds included — and returns the zero time otherwise, which the store refuses with
// ErrInvalidExpiry. The handler validates nothing itself, so the store's order holds (D4).
func parseExpiry(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

func mcpTokenViewOf(t persistence.MCPToken) mcpTokenView {
	return mcpTokenView{
		ID: t.ID, Label: t.Label, Owner: t.Owner,
		CreatedAt: t.CreatedAt.UTC().Format(time.RFC3339), ExpiresAt: t.ExpiresAt.UTC().Format(time.RFC3339),
	}
}
