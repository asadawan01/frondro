package authz

import (
	"context"
	"strings"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/auth"
	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
)

// T7 — the L1 policy: the view checks are false for an empty user and true for a named one,
// whatever its role; CanAdminister is true only for a named user with role admin; never an error
// (spec MVP-M1-B03 AC4, D2; spec L1-M7-B20 AC4, D4).
func TestAllowAuthenticated(t *testing.T) {
	ctx := context.Background()
	a := AllowAuthenticated()
	for _, r := range []struct {
		user        auth.User
		view, admin bool
	}{
		{auth.User{}, false, false},
		{auth.User{Username: "admin"}, true, false},
		{auth.User{Username: "v", Role: persistence.RoleViewer}, true, false},
		{auth.User{Username: "o", Role: persistence.RoleOperator}, true, false},
		{auth.User{Username: "a", Role: persistence.RoleAdmin}, true, true},
		{auth.User{Role: persistence.RoleAdmin}, false, false},
	} {
		host, hostErr := a.CanViewHost(ctx, r.user, "host_01")
		container, containerErr := a.CanViewContainer(ctx, r.user, "host_01", strings.Repeat("0123456789abcdef", 4))
		admin, adminErr := a.CanAdminister(ctx, r.user)
		if host != r.view || container != r.view || admin != r.admin || hostErr != nil || containerErr != nil || adminErr != nil {
			t.Errorf("user %+v: host (%v, %v), container (%v, %v), admin (%v, %v); want view %v, admin %v, no error",
				r.user, host, hostErr, container, containerErr, admin, adminErr, r.view, r.admin)
		}
	}
}
