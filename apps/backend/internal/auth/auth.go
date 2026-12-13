// Package auth authenticates backend users (MVP_SCOPE.md §5 Q2: static users, bcrypt and a
// session JWT behind an AuthProvider interface; ARCHITECTURE.md §15; MVP_DESIGN.md §5, §6.1).
// Users come from persistence; the session is an HS256 JWT signed with SESSION_SIGNING_KEY
// (spec MVP-M1-B03 D4, D7, D10). Streaming code never imports the provider: it reads the
// authenticated identity with UserFromContext.
package auth

import (
	"context"
	"errors"
)

// User is the only identity downstream code sees; it never carries a hash. Role is read from the
// store on every Authenticate and Lookup; the session token carries only the username (spec
// L1-M7-B20 D11).
type User struct{ Username, Role string }

// Provider errors.
var (
	ErrInvalidCredentials = errors.New("auth: invalid credentials")
	ErrUnknownUser        = errors.New("auth: unknown user")
	ErrBusy               = errors.New("auth: too many concurrent logins")
)

// AuthProvider is the named authentication seam (scope Q2; design §6.1).
type AuthProvider interface {
	// Authenticate returns ErrInvalidCredentials, ErrBusy, ctx.Err() or a wrapped store error.
	Authenticate(ctx context.Context, username, password string) (User, error)
	// Lookup returns ErrUnknownUser or a wrapped store error.
	Lookup(ctx context.Context, username string) (User, error)
}

type userKey struct{}

// WithUser returns ctx carrying the authenticated user.
func WithUser(ctx context.Context, u User) context.Context {
	return context.WithValue(ctx, userKey{}, u)
}

// UserFromContext returns the user the session middleware stored, if any.
func UserFromContext(ctx context.Context) (User, bool) {
	u, ok := ctx.Value(userKey{}).(User)
	return u, ok
}
