// Package hosts is the backend's host registry (MVP_DESIGN.md §5; MVP_SCOPE.md §3.4: config
// file, not a database). A host is host_id, display name and description, read only through
// persistence.Hosts (spec MVP-M1-B03 D4, D6, D18). The registry holds an atomic snapshot of the
// current store, which the Reloader (reload.go) replaces when the file changes (spec L1-M3-B14 D4).
package hosts

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/packages/subjects"
)

// Host is a registered Docker host. ID is subject-safe (invariant 4).
type Host struct{ ID, Name, Description string }

// ErrHostNotFound is returned by Get for a valid but unregistered host id.
var ErrHostNotFound = errors.New("hosts: host not found")

// Registry lists and resolves registered hosts. It holds the current store as an immutable
// snapshot behind an atomic pointer: List, Get and Registered each load it once per call and take
// no lock (invariant 9; spec L1-M3-B14 D4). The only writer is the Reloader, through swap.
type Registry struct{ cur atomic.Pointer[view] }

// view is one snapshot of the host set.
type view struct{ store persistence.Hosts }

// NewRegistry returns a registry over store.
func NewRegistry(store persistence.Hosts) *Registry {
	r := &Registry{}
	r.cur.Store(&view{store: store})
	return r
}

// load returns the current snapshot's store: one atomic load.
func (r *Registry) load() persistence.Hosts { return r.cur.Load().store }

// swap replaces the snapshot and returns the store it replaced. Only the Reloader calls it.
func (r *Registry) swap(store persistence.Hosts) persistence.Hosts {
	return r.cur.Swap(&view{store: store}).store
}

// keep reports whether hostID is in the current snapshot: the predicate every Holder's
// RetainHosts receives, bound to the pass's ctx. A store error counts as kept, because an error
// is never "unregistered" (spec L1-M1-B03 D4). It takes no lock.
func (r *Registry) keep(ctx context.Context, hostID string) bool {
	ok, err := r.Registered(ctx, hostID)
	return ok || err != nil
}

// List returns every registered host in file order.
func (r *Registry) List(ctx context.Context) ([]Host, error) {
	records, err := r.load().ListHosts(ctx)
	if err != nil {
		return nil, fmt.Errorf("hosts: listing hosts: %w", err)
	}
	out := make([]Host, 0, len(records))
	for _, h := range records {
		out = append(out, Host{ID: h.HostID, Name: h.Name, Description: h.Description})
	}
	return out, nil
}

// Get validates hostID before the store is consulted: an invalid id returns an error wrapping
// subjects.ErrInvalidHostID, an unregistered one ErrHostNotFound (spec D18).
func (r *Registry) Get(ctx context.Context, hostID string) (Host, error) {
	if err := subjects.ValidateHostID(hostID); err != nil {
		return Host{}, err
	}
	h, err := r.load().HostByID(ctx, hostID)
	switch {
	case errors.Is(err, persistence.ErrNotFound):
		return Host{}, fmt.Errorf("%w: %q", ErrHostNotFound, hostID)
	case err != nil:
		return Host{}, fmt.Errorf("hosts: reading host %q: %w", hostID, err)
	}
	return Host{ID: h.HostID, Name: h.Name, Description: h.Description}, nil
}

// Registered reports whether hostID is registered: the one membership method behind every
// proxy and consumer check (spec L1-M1-B03 D3), reached through api.HostMembership and
// admission.Membership. An invalid id is never registered. A non-nil error is a store failure
// only, never "unregistered" (D4). It reads the store directly rather than through Get, so an
// unregistered flood formats no error per message. The reload swaps the snapshot it reads; it
// stays a lock-free read: one atomic load and a lookup in an immutable map (invariant 9; spec
// L1-M1-B03 H1, L1-M3-B14 D4).
func (r *Registry) Registered(ctx context.Context, hostID string) (bool, error) {
	if subjects.ValidateHostID(hostID) != nil {
		return false, nil
	}
	_, err := r.load().HostByID(ctx, hostID)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, persistence.ErrNotFound):
		return false, nil
	}
	return false, fmt.Errorf("hosts: reading host %q: %w", hostID, err)
}
