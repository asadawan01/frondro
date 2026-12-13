// Package mcp is the read-only MCP endpoint (L1 🔶20; L1_DESIGN.md §5). L1-M6-B16 adds only the
// bearer middleware; L1-M6-B18 adds the handler and mounts both. mcp never imports api: api's
// routes import mcp, so the error writer is restated here and the request id comes in as a
// function (spec L1-M6-B16 D2).
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/packages/logging"
)

// The two error codes the middleware writes, from api's vocabulary (api/errors.go), and the
// version every browser-visible body carries (spec L1-M6-B16 D17).
const (
	responseVersion     = 1
	codeUnauthenticated = "unauthenticated"
	codeInternal        = "internal_error"
)

// challenge is the one WWW-Authenticate value: no realm, error, scope or resource_metadata, so a
// refusal never says which check failed (RFC 6750 §3; spec L1-M6-B16 D5).
const challenge = "Bearer"

// RequireBearer authenticates every request to the MCP endpoint with an opaque MCP token carried
// as exactly one "Authorization: Bearer <token>" header: parse → auth.HashMCPToken →
// tokens.MCPTokenByHash → the record's expiry against now → provider.Lookup of its owner →
// auth.WithUser (L1 🔶21 2a; spec L1-M7-B21 §6.3, D19). A malformed token never reaches the store,
// and the store is read on every call, so a deleted or expired token is refused on its next one.
// Cookies and the query are never read, so a browser session never authenticates here; that
// leaves the cookie-only rule for /api/ untouched (🔶20; spec L1-M6-B16 D4, D16). now nil means
// time.Now.
//
// Any failure is 401 with WWW-Authenticate: Bearer and {"version":1,"error":"unauthenticated"};
// nil tokens or provider fail closed the same way. A store or Lookup error is 500 internal_error
// with no challenge and the only log line, which carries the request id and the error, never the
// token, its digest or the owner (spec L1-M6-B16 D17; spec L1-M7-B21 D16). next sees the request
// without its Authorization header, so the token is never passed on (MCP authorization: no token
// passthrough).
func RequireBearer(log *slog.Logger, tokens persistence.MCPTokens, provider auth.AuthProvider,
	requestID func(context.Context) string, now func() time.Time, next http.Handler) http.Handler {
	if now == nil {
		now = time.Now
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tokens == nil || provider == nil {
			writeUnauthenticated(w)
			return
		}
		token, ok := bearerToken(r.Header)
		if !ok {
			writeUnauthenticated(w)
			return
		}
		sum, ok := auth.HashMCPToken(token)
		if !ok {
			writeUnauthenticated(w)
			return
		}
		ctx := r.Context()
		failed := func(err error) {
			id := ""
			if requestID != nil {
				id = requestID(ctx)
			}
			log.ErrorContext(ctx, "mcp token lookup failed", logging.RequestID(id), slog.Any("error", err))
			writeError(w, http.StatusInternalServerError, codeInternal)
		}
		rec, err := tokens.MCPTokenByHash(ctx, sum)
		switch {
		case errors.Is(err, persistence.ErrNotFound):
			writeUnauthenticated(w)
			return
		case err != nil:
			failed(err)
			return
		case rec.Expired(now()):
			writeUnauthenticated(w)
			return
		}
		user, err := provider.Lookup(ctx, rec.Owner)
		switch {
		case errors.Is(err, auth.ErrUnknownUser):
			writeUnauthenticated(w)
			return
		case err != nil:
			failed(err)
			return
		}
		r = r.WithContext(auth.WithUser(ctx, user))
		r.Header = r.Header.Clone()
		r.Header.Del("Authorization")
		next.ServeHTTP(w, r)
	})
}

// bearerToken returns the token of the request's one Authorization header when its scheme is
// Bearer, case-insensitively, and the token is not empty (RFC 6750 §2.1; RFC 9110 §11.1; D16).
func bearerToken(h http.Header) (string, bool) {
	values := h.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, rest, _ := strings.Cut(values[0], " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	token := strings.TrimLeft(rest, " ")
	return token, token != ""
}

type errorBody struct {
	Version int    `json:"version"`
	Error   string `json:"error"`
}

func writeUnauthenticated(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", challenge)
	writeError(w, http.StatusUnauthorized, codeUnauthenticated)
}

// writeError writes {"version":1,"error":"<code>"} exactly as api's writeError does (health.go).
func writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody{Version: responseVersion, Error: code})
}
