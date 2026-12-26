package server

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/identitystate"
)

// The two hosts that make up adds itself, and whose agents compose runs (D3, D20).
const (
	centralHost   = "host_01"
	multihostHost = "host_02"
)

// host is one host as its files say it is (§6.2).
type host struct {
	identitystate.RegistryHost
	registered bool
	state      issuer.State
	hint       string                         // needs_cli: what to run
	broken     bool                           // needs_cli, and the issuer cannot remove it either
	protected  issuer.Protection              //
	ids        *identitystate.HostIdentities  // nil while pending, or when a record does not verify
	token      *identitystate.EnrollmentToken // nil when there is none, or a void one
	// previousRevoked: in rotation_waiting, a Finish has begun. The current identity is the only one left.
	previousRevoked bool
}

// describe derives the state of the registered or pending host id, or returns nil when it is neither.
func (s *Service) describe(o *identitystate.Operator, reg identitystate.Registry, enr identitystate.Enrollment, id string) *host {
	i := slices.IndexFunc(reg.Hosts, func(h identitystate.RegistryHost) bool { return h.HostID == id })
	if i < 0 {
		p := enr.Pending(id)
		if p == nil {
			return nil
		}
		h := &host{RegistryHost: identitystate.RegistryHost{HostID: id, Name: p.Name, Description: p.Description}, state: issuer.StatePending}
		if t := enr.Token(id); t != nil && t.Kind == identitystate.TokenEnroll {
			h.token = t
		}
		return h
	}
	h := &host{RegistryHost: reg.Hosts[i], registered: true}
	switch {
	case id == centralHost:
		h.protected = issuer.CentralAgent
	case id == multihostHost && s.cfg.Multihost:
		h.protected = issuer.MultihostAgent
	case len(reg.Hosts) == 1:
		h.protected = issuer.LastHost
	}
	ids, err := identitystate.LoadPublic(s.cfg.StateDir, o, id)
	if err != nil {
		h.state, h.broken, h.hint = issuer.StateNeedsCLI, true, "a record of this host does not verify: run hostctl check"
		return h
	}
	h.ids = ids
	live := func(i *identitystate.HostIdentity) bool { return i != nil && !o.Revoked(i) }
	switch {
	case ids.Next != nil:
		h.state, h.hint = issuer.StateNeedsCLI, "a hostctl command was cut off while it replaced this host's identity: run make up"
	case ids.Conflict != nil:
		h.state, h.hint = issuer.StateNeedsCLI, fmt.Sprintf("this host has two identities that no rotation joins: run hostctl remove %s, then add it again", id)
	case ids.Current == nil:
		h.state, h.broken = issuer.StateNeedsCLI, true
		h.hint = fmt.Sprintf("central has no record of this host's identity: run make up, or hostctl remove %s if that does not help", id)
	case !live(ids.Current) && live(ids.Rotation):
		h.state = issuer.StateRotationInterrupted
	case !live(ids.Current):
		h.state = issuer.StateRemovalInterrupted
	case ids.Rotation == nil || ids.Rotation.Pub == ids.Current.Pub:
		h.state = issuer.StateActive
	default:
		h.state, h.previousRevoked = issuer.StateRotationWaiting, !live(ids.Rotation)
	}
	if t := enr.Token(id); t != nil && t.Kind == identitystate.TokenRotate && h.state == issuer.StateActive &&
		t.Identity == ids.Current.Pub && !h.locked() {
		h.token = t
	}
	return h
}

// locked says that the host belongs to compose: it can be edited and nothing else.
func (h *host) locked() bool {
	return h.protected == issuer.CentralAgent || h.protected == issuer.MultihostAgent
}

// ownKey says that the host's identity is one whose private key never left the host.
func (h *host) ownKey() bool {
	return h.ids != nil && h.ids.Current != nil && h.ids.Current == h.ids.Enrolled
}

// actions is §6.2's table for this host now.
func (h *host) actions() []issuer.Action {
	out := []issuer.Action{}
	allow := func(ok bool, a issuer.Action) {
		if ok {
			out = append(out, a)
		}
	}
	is := func(states ...issuer.State) bool { return slices.Contains(states, h.state) }
	allow(!is(issuer.StateRemovalInterrupted), issuer.ActionEdit)
	if h.locked() {
		return out
	}
	allow(is(issuer.StatePending, issuer.StateActive), issuer.ActionNewToken)
	// A restart revokes the current identity: once a Finish has begun, that would leave none (spec L2-M5-W24 D33).
	allow(is(issuer.StateRotationWaiting, issuer.StateRotationInterrupted) && h.ownKey() && !h.previousRevoked, issuer.ActionRestartRotation)
	allow(h.token != nil, issuer.ActionCancelToken)
	allow(is(issuer.StatePending), issuer.ActionCancel)
	allow(is(issuer.StateRotationWaiting), issuer.ActionFinish)
	allow(h.registered && !h.broken && h.protected != issuer.LastHost, issuer.ActionRemove)
	return out
}

// wire is the host as the backend gets it.
func (h *host) wire(now time.Time) issuer.Host {
	out := issuer.Host{HostID: h.HostID, Name: h.Name, Description: h.Description, State: h.state, HoldsOwnKey: h.ownKey(),
		Protected: h.protected, Actions: h.actions(), CLIHint: h.hint, PreviousRevoked: h.previousRevoked}
	if h.ids != nil && h.ids.Current != nil {
		at := h.ids.Current.IssuedAt()
		out.IdentityIssuedAt = &at
	}
	if h.token != nil {
		out.Token = &issuer.TokenInfo{Kind: issuer.Kind(h.token.Kind), IssuedAt: h.token.IssuedAt, ExpiresAt: h.token.ExpiresAt,
			Expired: h.token.Expired(now)}
	}
	return out
}

// List describes every host without taking the lock (D2). A read beside a running change may see half of it,
// so when a host looks half-changed the second read decides.
func (s *Service) List(ctx context.Context) (issuer.HostList, error) {
	out, settled, err := s.look()
	if err == nil && settled {
		return out, nil
	}
	select {
	case <-ctx.Done():
	case <-time.After(secondLook):
		out, _, err = s.look()
	}
	if err != nil {
		return issuer.HostList{}, failureOf(err, false)
	}
	return out, nil
}

func (s *Service) look() (out issuer.HostList, settled bool, err error) {
	o, err := identitystate.LoadIssuer(s.cfg.StateDir, identitystate.IssuerFiles{})
	if err != nil {
		return out, false, err
	}
	reg, enr, err := s.readLists()
	if err != nil {
		return out, false, err
	}
	out = issuer.HostList{Hosts: []issuer.Host{}, TokenTTLSeconds: int64(s.cfg.TokenTTL / time.Second)}
	settled = true
	add := func(id string) {
		h := s.describe(o, reg, enr, id)
		settled = settled && !slices.Contains([]issuer.State{issuer.StateNeedsCLI, issuer.StateRotationInterrupted, issuer.StateRemovalInterrupted}, h.state)
		out.Hosts = append(out.Hosts, h.wire(s.now()))
	}
	for _, h := range reg.Hosts {
		add(h.HostID)
	}
	for _, p := range enr.Hosts { // in id order, which the file has
		if !reg.HasHost(p.HostID) {
			add(p.HostID)
		}
	}
	return out, settled, nil
}
