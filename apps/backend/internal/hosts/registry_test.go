package hosts

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/asadawan01/frondro/apps/backend/internal/persistence"
	"github.com/asadawan01/frondro/packages/subjects"
)

type countingHosts struct {
	calls int
	hosts []persistence.Host
	err   error // when set, HostByID fails with it
}

func (c *countingHosts) ListHosts(context.Context) ([]persistence.Host, error) {
	c.calls++
	return slices.Clone(c.hosts), nil
}

func (c *countingHosts) HostByID(_ context.Context, hostID string) (persistence.Host, error) {
	c.calls++
	if c.err != nil {
		return persistence.Host{}, c.err
	}
	for _, h := range c.hosts {
		if h.HostID == hostID {
			return h, nil
		}
	}
	return persistence.Host{}, persistence.ErrNotFound
}

// T10 — the registry maps store records in order, maps a miss to ErrHostNotFound, and refuses a
// subject-unsafe id before the store is consulted (spec MVP-M1-B03 AC5, D6, D18; invariant 4).
func TestRegistry(t *testing.T) {
	ctx := context.Background()
	store := &countingHosts{hosts: []persistence.Host{
		{HostID: "host_03", Name: "Three", Description: "third"}, {HostID: "host_01", Name: "One"},
	}}
	r := NewRegistry(store)

	want := []Host{{ID: "host_03", Name: "Three", Description: "third"}, {ID: "host_01", Name: "One"}}
	if list, err := r.List(ctx); err != nil || !slices.Equal(list, want) {
		t.Errorf("List = %v, %v; want %v", list, err, want)
	}
	if h, err := r.Get(ctx, "host_03"); err != nil || h != want[0] {
		t.Errorf("Get(host_03) = %v, %v; want %v", h, err, want[0])
	}
	if _, err := r.Get(ctx, "host_02"); !errors.Is(err, ErrHostNotFound) {
		t.Errorf("Get(host_02) error %v, want %v", err, ErrHostNotFound)
	}
	store.calls = 0
	if _, err := r.Get(ctx, "host.01"); !errors.Is(err, subjects.ErrInvalidHostID) || store.calls != 0 {
		t.Errorf("Get(host.01) error %v after %d store calls, want %v and 0 calls", err, store.calls, subjects.ErrInvalidHostID)
	}
}

// T3 (spec L1-M1-B03) — the membership seam: a valid unregistered host is (false, nil), and a
// store failure is an error wrapping it, never "unregistered" (AC3, AC5; D3, D4).
func TestRegisteredMembership(t *testing.T) {
	storeDown := errors.New("store unavailable")
	for _, row := range []struct {
		name    string
		err     error
		wantErr error
	}{
		{"valid_unregistered_host", nil, nil},
		{"store_failure_is_not_unregistered", storeDown, storeDown},
	} {
		t.Run(row.name, func(t *testing.T) {
			r := NewRegistry(&countingHosts{err: row.err, hosts: []persistence.Host{{HostID: "host_01"}}})
			ok, err := r.Registered(context.Background(), "host_02")
			if ok || !errors.Is(err, row.wantErr) || (row.wantErr == nil) != (err == nil) {
				t.Errorf("Registered(host_02) = %v, %v; want false, %v", ok, err, row.wantErr)
			}
		})
	}
}
