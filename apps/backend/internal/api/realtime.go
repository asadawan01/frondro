package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/api/realtime"
	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/packages/logging"
)

// tokenResponse is the whole 200 body of POST /api/v1/realtime/token. The struct is closed on
// purpose: it is MVP_DESIGN.md §2 invariant 2's enforcement point, so no HMAC key, NATS credential,
// Centrifugo URL or user echo can reach the browser (spec MVP-M2-B08 D5).
type tokenResponse struct {
	Version   int    `json:"version"`
	Token     string `json:"token"`
	ExpiresAt string `json:"expiresAt"`
}

// errNoMinter is a wiring fault, never a client error: it is reported as 500 at request time so a
// zero Deps still builds a handler (spec MVP-M2-B08 D10).
var errNoMinter = errors.New("api: no realtime token minter configured")

// realtimeHandlers serves POST /api/v1/realtime/token behind the session middleware (spec
// MVP-M2-B08 D1).
type realtimeHandlers struct {
	log    *slog.Logger
	tokens *realtime.Minter
}

// issueToken mints a short-lived Centrifugo connection token for the session's user. The response
// carries the token and its expiry and nothing else, and no log line carries the username, the
// subject or the token (spec MVP-M2-B08 D5, D9; MVP-M1-B03 D-29).
func (h *realtimeHandlers) issueToken(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if h.tokens == nil {
		h.fail(ctx, w, "realtime token mint failed", errNoMinter)
		return
	}
	user, _ := auth.UserFromContext(ctx) // withSession populated it; an empty subject is refused below
	token, expiresAt, err := h.tokens.Mint(user.Username)
	if err != nil {
		h.fail(ctx, w, "realtime token mint failed", err)
		return
	}
	writeJSON(w, http.StatusOK, tokenResponse{
		Version: ResponseVersion, Token: token, ExpiresAt: expiresAt.UTC().Format(time.RFC3339),
	})
}

func (h *realtimeHandlers) fail(ctx context.Context, w http.ResponseWriter, msg string, err error) {
	h.log.ErrorContext(ctx, msg, logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
	writeError(w, http.StatusInternalServerError, codeInternal)
}
