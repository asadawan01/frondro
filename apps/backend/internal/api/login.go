package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/packages/logging"
)

// MaxLoginBodyBytes bounds the login request body (spec MVP-M1-B03 D15; invariant 5).
const MaxLoginBodyBytes = 4 << 10

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"` //nolint:gosec // G117: decoded from the request body, never marshaled
}

type loginResponse struct {
	Version   int       `json:"version"`
	User      loginUser `json:"user"`
	ExpiresAt string    `json:"expiresAt"`
}

type loginUser struct {
	Username string `json:"username"`
}

// authHandlers serve POST /api/v1/auth/login and /logout, the only unauthenticated /api/ routes
// (spec MVP-M1-B03 D3).
type authHandlers struct {
	log      *slog.Logger
	provider auth.AuthProvider
	sessions *auth.Sessions
}

// login accepts only JSON (415) in a strict, bounded body (400); an unknown user and a wrong
// password get the identical 401, a saturated bcrypt semaphore 503, and a cancelled request
// nothing. The token travels only in the HttpOnly cookie, and the attempt is never logged
// (spec MVP-M1-B03 D7, D8, D15).
func (a *authHandlers) login(w http.ResponseWriter, r *http.Request) {
	if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, codeUnsupportedMediaType)
		return
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxLoginBodyBytes))
	dec.DisallowUnknownFields()
	var req loginRequest
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, codeBadRequest)
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, codeBadRequest)
		return
	}
	if a.provider == nil || a.sessions == nil { // fail closed (spec D12)
		writeError(w, http.StatusUnauthorized, codeInvalidCredentials)
		return
	}

	ctx := r.Context()
	user, err := a.provider.Authenticate(ctx, req.Username, req.Password)
	switch {
	case err == nil:
	case errors.Is(err, auth.ErrInvalidCredentials):
		writeError(w, http.StatusUnauthorized, codeInvalidCredentials)
		return
	case errors.Is(err, auth.ErrBusy):
		writeError(w, http.StatusServiceUnavailable, codeBusy)
		return
	case ctx.Err() != nil: // the client has gone
		return
	default:
		a.fail(w, r, "authentication failed", err)
		return
	}
	token, expiresAt, err := a.sessions.Issue(user)
	if err != nil {
		a.fail(w, r, "session issue failed", err)
		return
	}
	http.SetCookie(w, sessionCookie(r, token, int(a.sessions.TTL()/time.Second)))
	writeJSON(w, http.StatusOK, loginResponse{
		Version: ResponseVersion, User: loginUser{Username: user.Username}, ExpiresAt: expiresAt.UTC().Format(time.RFC3339),
	})
}

// logout clears the cookie; JavaScript cannot clear an HttpOnly cookie itself (spec D3).
func (a *authHandlers) logout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, sessionCookie(r, "", -1))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (a *authHandlers) fail(w http.ResponseWriter, r *http.Request, msg string, err error) {
	ctx := r.Context()
	a.log.ErrorContext(ctx, msg, logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
	writeError(w, http.StatusInternalServerError, codeInternal)
}

// sessionCookie carries the D7 attributes; Secure is set only when this server terminates TLS
// (spec R5). maxAge < 0 deletes the cookie.
func sessionCookie(r *http.Request, value string, maxAge int) *http.Cookie {
	return &http.Cookie{ //nolint:gosec // G124: HttpOnly and SameSite=Lax always; Secure iff this server terminates TLS (spec D7, R5)
		Name: SessionCookieName, Value: value, Path: "/", MaxAge: maxAge,
		HttpOnly: true, Secure: r.TLS != nil, SameSite: http.SameSiteLaxMode,
	}
}
