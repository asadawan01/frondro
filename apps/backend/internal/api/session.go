package api

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/packages/logging"
)

// SessionCookieName is the only carrier of the session JWT: no Authorization header is read and
// no body carries the token (spec MVP-M1-B03 D7).
const SessionCookieName = "obs_session"

// withSession authenticates every /api/ request before apiMux routes it (spec MVP-M1-B03 D12):
// cookie → Sessions.Verify → AuthProvider.Lookup → auth.WithUser. A missing, invalid or expired
// token or an unknown user is 401, and no handler, validation or authz runs; a Lookup store
// error is 500. Nil collaborators fail closed with 401.
func withSession(log *slog.Logger, sessions *auth.Sessions, provider auth.AuthProvider, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sessions == nil || provider == nil {
			writeError(w, http.StatusUnauthorized, codeUnauthenticated)
			return
		}
		cookie, err := r.Cookie(SessionCookieName)
		if err != nil {
			writeError(w, http.StatusUnauthorized, codeUnauthenticated)
			return
		}
		username, err := sessions.Verify(cookie.Value)
		if err != nil {
			writeError(w, http.StatusUnauthorized, codeUnauthenticated)
			return
		}
		ctx := r.Context()
		user, err := provider.Lookup(ctx, username)
		switch {
		case errors.Is(err, auth.ErrUnknownUser):
			writeError(w, http.StatusUnauthorized, codeUnauthenticated)
			return
		case err != nil:
			log.ErrorContext(ctx, "session lookup failed", logging.RequestID(RequestIDFromContext(ctx)), slog.Any("error", err))
			writeError(w, http.StatusInternalServerError, codeInternal)
			return
		}
		next.ServeHTTP(w, r.WithContext(auth.WithUser(ctx, user)))
	})
}
