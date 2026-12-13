// Package authz is the authorization seam (MVP_SCOPE.md §1.3: keep the call site; ARCHITECTURE.md
// §16; MVP_DESIGN.md §5). Every host- and container-scoped access path calls it, and so does every
// admin route (L1_SCOPE.md §3.4.17). The L1 policy lets any authenticated user view every host and
// container (🔶11; grants stay L2) and lets only the admin role administer (L1 🔶21 1a; spec
// MVP-M1-B03 D1, D2; spec L1-M7-B20 D4).
package authz

import (
	"context"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
)

// Authorizer decides whether a user may view a host or a container, and whether a user may call
// the admin routes. ctx comes first because a later policy does I/O.
type Authorizer interface {
	CanViewHost(ctx context.Context, user auth.User, hostID string) (bool, error)
	// CanViewContainer includes the host check (arch §16).
	CanViewContainer(ctx context.Context, user auth.User, hostID, containerID string) (bool, error)
	// CanAdminister decides whether user may call the admin routes, every route under
	// /api/v1/admin/. Only the route guard's admin scope asks it (L1 🔶21; spec L1-M7-B20 D4).
	CanAdminister(ctx context.Context, user auth.User) (bool, error)
}

// AllowAuthenticated is the L1 policy: the view checks are true iff the user is non-empty and
// never read the role; CanAdminister is true iff the user is non-empty and has RoleAdmin.
func AllowAuthenticated() Authorizer { return allowAuthenticated{} }

type allowAuthenticated struct{}

func (allowAuthenticated) CanViewHost(_ context.Context, user auth.User, _ string) (bool, error) {
	return user.Username != "", nil
}

func (allowAuthenticated) CanViewContainer(_ context.Context, user auth.User, _, _ string) (bool, error) {
	return user.Username != "", nil
}

func (allowAuthenticated) CanAdminister(_ context.Context, user auth.User) (bool, error) {
	return user.Username != "" && user.Role == persistence.RoleAdmin, nil
}
