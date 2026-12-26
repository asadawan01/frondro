package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"slices"
	"time"

	"github.com/nats-io/nkeys"

	"github.com/asadawan01/frondro/apps/backend/internal/issuer"
	"github.com/asadawan01/frondro/internal/identitystate"
	"github.com/asadawan01/frondro/packages/subjects"
)

// The durable steps, named for the test hook (§6.7).
const (
	stepListsSaved      = "enrollment list saved"
	stepTokenSaved      = "token saved"    //nolint:gosec // G101: a step's name
	stepTokenConsumed   = "token consumed" //nolint:gosec // G101: a step's name
	stepRecordSaved     = "public record saved"
	stepRotationSaved   = "rotation record saved"
	stepRegistrySaved   = "registry saved"
	stepRevocationSaved = "revocation saved"
	stepRevocationTaken = "revocation applied"
	stepPreviousBack    = "previous identity restored"
	stepRotationDeleted = "rotation record deleted"
	stepLeftoverDeleted = "leftover record deleted"
	stepRecordDeleted   = "record deleted"
)

func checkID(hostID string) error {
	if subjects.ValidateHostID(hostID) != nil {
		return refuse(issuer.CodeInvalidRequest, "host_id: want 1-64 characters of A-Z, a-z, 0-9, _ and -")
	}
	return nil
}

func checkMeta(name, description string) error {
	if err := identitystate.CheckHostMeta(name, description); err != nil {
		return refuse(issuer.CodeInvalidRequest, "%v", err)
	}
	return nil
}

// find is the host id, which must be registered or pending.
func (c *change) find(id string) (*host, error) {
	if h := c.describe(c.op, c.reg, c.enr, id); h != nil {
		return h, nil
	}
	return nil, refuse(issuer.CodeNotFound, "host %s is neither registered nor pending", id)
}

// unprotected refuses what compose's own hosts do not allow.
func (h *host) unprotected() error {
	switch h.protected {
	case issuer.CentralAgent:
		return refuse(issuer.CodeProtected, "host %s is the central server's own agent: it can be edited, not rotated or removed here", h.HostID)
	case issuer.MultihostAgent:
		return refuse(issuer.CodeProtected, "host %s is the second agent of the multihost profile: it can be edited, not rotated or removed here", h.HostID)
	}
	return nil
}

func (h *host) notAllowed(what string) error {
	return refuse(issuer.CodeNotAllowed, "%s is not possible while host %s is %s", what, h.HostID, h.state)
}

func (h *host) needsCLI() error { return refuse(issuer.CodeNeedsCLI, "%s", h.hint) }

// saveLists writes enrollment.json without what is void: a registered host's pending entry and enroll token
// (D20), and a rotate token of a host that is not registered.
func (c *change) saveLists() error {
	c.enr.Hosts = slices.DeleteFunc(c.enr.Hosts, func(p identitystate.PendingHost) bool { return c.reg.HasHost(p.HostID) })
	c.enr.Tokens = slices.DeleteFunc(c.enr.Tokens, func(t identitystate.EnrollmentToken) bool {
		if t.Kind == identitystate.TokenEnroll {
			return c.enr.Pending(t.HostID) == nil
		}
		return !c.reg.HasHost(t.HostID)
	})
	return c.session.SaveEnrollment(c.enr)
}

// room refuses a token for hostID when the file is full and the host has none to replace.
func (c *change) room(hostID string) error {
	if c.enr.Token(hostID) == nil && len(c.enr.Tokens) >= identitystate.MaxEnrollmentTokens {
		return refuse(issuer.CodeLimitReached, "there are already %d enrollment tokens: cancel one first", identitystate.MaxEnrollmentTokens)
	}
	return nil
}

// addToken puts a fresh token for hostID in the place of its old one, in memory.
func (c *change) addToken(hostID string, kind identitystate.TokenKind, identity string) issuer.Issued {
	token := issuer.NewToken()
	now := c.now().UTC().Truncate(time.Second)
	c.enr.DropToken(hostID)
	c.enr.Tokens = append(c.enr.Tokens, identitystate.EnrollmentToken{HostID: hostID, Kind: kind, Identity: identity,
		SHA256: sha256.Sum256([]byte(token.Reveal())), IssuedAt: now, ExpiresAt: now.Add(c.cfg.TokenTTL)})
	return issuer.Issued{Token: token, ExpiresAt: now.Add(c.cfg.TokenTTL), Kind: issuer.Kind(kind)}
}

// Create adds a pending host with its first token, in one write (D25).
func (s *Service) Create(ctx context.Context, n issuer.NewHost) (out issuer.Issued, err error) {
	if err := checkID(n.HostID); err != nil {
		return out, err
	}
	if err := checkMeta(n.Name, n.Description); err != nil {
		return out, err
	}
	if n.HostID == centralHost || n.HostID == multihostHost {
		return out, refuse(issuer.CodeReserved, "make up adds %s itself: choose another host id", n.HostID)
	}
	err = s.change(ctx, keys{}, func(_ context.Context, c *change) error {
		if c.reg.HasHost(n.HostID) || c.enr.Pending(n.HostID) != nil {
			return refuse(issuer.CodeExists, "host %s already exists", n.HostID)
		}
		if len(c.enr.Hosts) >= identitystate.MaxPendingHosts {
			return refuse(issuer.CodeLimitReached, "there are already %d hosts that have not enrolled: cancel one first", identitystate.MaxPendingHosts)
		}
		if err := c.room(n.HostID); err != nil {
			return err
		}
		ids, err := identitystate.LoadPublic(c.cfg.StateDir, c.op, n.HostID)
		if err != nil || ids.Creds != nil || ids.Next != nil || ids.Rotation != nil {
			return refuse(issuer.CodeNeedsCLI, "central already holds an identity of host %s, which is not registered: run hostctl check", n.HostID)
		}
		if ids.Enrolled != nil { // of an enrollment that was cut off: its JWT was never sent to anyone
			if err := c.session.Delete(ids.Enrolled.Rel); err != nil {
				return err
			}
		}
		out = c.addToken(n.HostID, identitystate.TokenEnroll, "")
		c.enr.Hosts = append(c.enr.Hosts, identitystate.PendingHost{HostID: n.HostID, Name: n.Name, Description: n.Description,
			CreatedAt: c.enr.Token(n.HostID).IssuedAt})
		if err := c.do(stepListsSaved, c.saveLists); err != nil {
			return err
		}
		h, err := c.find(n.HostID)
		if err != nil {
			return err
		}
		wire := h.wire(c.now())
		out.Host, out.Kind = &wire, ""
		return nil
	})
	return out, err
}

// Edit changes a host's name and description, and writes nothing when they are the same.
func (s *Service) Edit(ctx context.Context, hostID, name, description string) (out issuer.Host, err error) {
	if err := checkID(hostID); err != nil {
		return out, err
	}
	if err := checkMeta(name, description); err != nil {
		return out, err
	}
	err = s.change(ctx, keys{}, func(_ context.Context, c *change) error {
		h, err := c.find(hostID)
		if err != nil {
			return err
		}
		if !slices.Contains(h.actions(), issuer.ActionEdit) {
			return h.notAllowed("an edit")
		}
		if h.Name != name || h.Description != description {
			h.Name, h.Description = name, description
			save, step := c.saveLists, stepListsSaved
			if h.registered {
				i := slices.IndexFunc(c.reg.Hosts, func(r identitystate.RegistryHost) bool { return r.HostID == hostID })
				c.reg.Hosts[i] = h.RegistryHost
				save, step = func() error { return c.session.SaveRegistry(c.reg) }, stepRegistrySaved
			} else {
				p := c.enr.Pending(hostID)
				p.Name, p.Description = name, description
			}
			if err := c.do(step, save); err != nil {
				return err
			}
		}
		out = h.wire(c.now())
		return nil
	})
	return out, err
}

// IssueToken replaces the host's token. While a rotation waits it needs restart, and then starts that rotation
// over: it revokes the unfinished new identity first, so a host never has three (D19).
func (s *Service) IssueToken(ctx context.Context, hostID string, restart bool) (out issuer.Issued, err error) {
	if err := checkID(hostID); err != nil {
		return out, err
	}
	err = s.change(ctx, keys{operator: restart}, func(ctx context.Context, c *change) error {
		h, err := c.find(hostID)
		if err != nil {
			return err
		}
		if err := h.unprotected(); err != nil {
			return err
		}
		kind, identity := identitystate.TokenRotate, ""
		switch h.state {
		case issuer.StatePending:
			kind = identitystate.TokenEnroll
		case issuer.StateActive:
			identity = h.ids.Current.Pub
		case issuer.StateRotationWaiting, issuer.StateRotationInterrupted:
			if !restart {
				return refuse(issuer.CodeRotationWaiting, "a rotation of host %s waits to be finished: finish it, or set restart_rotation, "+
					"which revokes its newer identity and cuts the host off if it already uses that", hostID)
			}
			if h.previousRevoked { // the restart would revoke the only live identity (spec L2-M5-W24 D33)
				return refuse(issuer.CodeNotAllowed, "the rotation of host %s is already being finished: finish it, then make a new token", hostID)
			}
			if !h.ownKey() {
				return refuse(issuer.CodeNeedsCLI, "hostctl started this rotation of host %s: finish it, or run hostctl rotate again after that", hostID)
			}
			if err := c.room(hostID); err != nil {
				return err
			}
			if err := c.restartRotation(ctx, h); err != nil {
				return err
			}
			identity = h.ids.Rotation.Pub
		case issuer.StateNeedsCLI:
			return h.needsCLI()
		default:
			return h.notAllowed("a new token")
		}
		if err := c.room(hostID); err != nil {
			return err
		}
		if h.state == issuer.StateActive && h.ids.Rotation != nil {
			// The record equals the current identity: a rotation, or a restart of one, was cut off after its first
			// or before its last write. Nothing needs the record, and hostctl check would go on naming it.
			if err := c.do(stepRotationDeleted, func() error { return c.session.Delete(h.ids.Rotation.Rel) }); err != nil {
				return err
			}
		}
		out = c.addToken(hostID, kind, identity)
		return c.do(stepTokenSaved, c.saveLists)
	})
	return out, err
}

// revoke revokes ids and has the server prove it. It dials before the operation's first write.
func (c *change) revoke(ctx context.Context, ids ...*identitystate.HostIdentity) error {
	conn, err := identitystate.DialSystem(ctx, c.cfg.Target, c.cfg.SystemCredsFile)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.Saved = func() error {
		c.saved = true
		return c.done(stepRevocationSaved)
	}
	return c.do(stepRevocationTaken, func() error { return c.session.RevokeAndApply(ctx, c.op, conn, ids...) })
}

// restartRotation takes the host back to before its waiting rotation: the newer identity revoked, the previous
// one its own again.
func (c *change) restartRotation(ctx context.Context, h *host) error {
	if err := c.revoke(ctx, h.ids.Current); err != nil {
		return err
	}
	if err := c.do(stepPreviousBack, func() error { return c.session.RestorePrevious(c.op, h.HostID, h.ids) }); err != nil {
		return err
	}
	return c.do(stepRotationDeleted, func() error { return c.session.Delete(h.ids.Rotation.Rel) })
}

// CancelToken drops the host's token, if it has one.
func (s *Service) CancelToken(ctx context.Context, hostID string) error {
	if err := checkID(hostID); err != nil {
		return err
	}
	return s.change(ctx, keys{}, func(_ context.Context, c *change) error {
		h, err := c.find(hostID)
		if err != nil {
			return err
		}
		if err := h.unprotected(); err != nil {
			return err
		}
		if !c.enr.DropToken(hostID) {
			return nil
		}
		return c.do(stepListsSaved, c.saveLists)
	})
}

// Cancel drops a pending host and its token.
func (s *Service) Cancel(ctx context.Context, hostID string) error {
	if err := checkID(hostID); err != nil {
		return err
	}
	return s.change(ctx, keys{}, func(_ context.Context, c *change) error {
		h, err := c.find(hostID)
		if err != nil {
			return err
		}
		if h.registered {
			return refuse(issuer.CodeNotPending, "host %s has enrolled: remove it instead", hostID)
		}
		c.enr.DropPending(hostID)
		if err := c.do(stepListsSaved, c.saveLists); err != nil {
			return err
		}
		// An enrollment that was cut off left this record. Its JWT was never sent to anyone.
		return c.do(stepRecordDeleted, func() error { return c.session.Delete(identitystate.EnrolledRel(hostID)) })
	})
}

// retiredFile is the .creds that only hostctl can delete, now that its key is revoked (D1).
func (c *change) retiredFile(h *host) string {
	if h.ids.Next != nil || h.ids.Creds != nil && c.op.Revoked(h.ids.Creds) {
		return identitystate.CredsRel(h.HostID)
	}
	return ""
}

// Finish ends a waiting rotation: the previous identity is revoked, and its records go.
func (s *Service) Finish(ctx context.Context, hostID string) (out issuer.Finished, err error) {
	if err := checkID(hostID); err != nil {
		return out, err
	}
	err = s.change(ctx, keys{operator: true}, func(ctx context.Context, c *change) error {
		h, err := c.find(hostID)
		if err != nil {
			return err
		}
		if err := h.unprotected(); err != nil {
			return err
		}
		switch h.state {
		case issuer.StateRotationWaiting:
		case issuer.StateActive:
			return refuse(issuer.CodeNoRotation, "no rotation of host %s waits to be finished", hostID)
		case issuer.StateNeedsCLI:
			return h.needsCLI()
		default: // in rotation_interrupted it would revoke the only live key
			return h.notAllowed("finishing a rotation")
		}
		if err := c.revoke(ctx, h.ids.Rotation); err != nil {
			return err
		}
		out.RetiredFile = c.retiredFile(h)
		if left := h.ids.Leftover; left != nil { // first: without the rotation record the two would be a conflict
			if err := c.do(stepLeftoverDeleted, func() error { return c.session.Delete(left.Rel) }); err != nil {
				return err
			}
		}
		if err := c.do(stepRotationDeleted, func() error { return c.session.Delete(h.ids.Rotation.Rel) }); err != nil {
			return err
		}
		if h, err = c.find(hostID); err != nil {
			return err
		}
		out.Host = h.wire(c.now())
		return nil
	})
	return out, err
}

// Remove revokes every identity of a registered host, takes it out of the registry and then deletes its
// records. In that order a stop leaves only records that the next change of either side deletes (D26).
func (s *Service) Remove(ctx context.Context, hostID string) (out issuer.Removed, err error) {
	if err := checkID(hostID); err != nil {
		return out, err
	}
	err = s.change(ctx, keys{operator: true}, func(ctx context.Context, c *change) error {
		h, err := c.find(hostID)
		if err != nil {
			return err
		}
		if err := h.unprotected(); err != nil {
			return err
		}
		switch {
		case !h.registered:
			return refuse(issuer.CodeNotAllowed, "host %s is pending: cancel it instead", hostID)
		case h.protected == issuer.LastHost:
			return refuse(issuer.CodeLastHost, "host %s is the last registered host, and one is always needed: add another host first", hostID)
		case h.broken:
			return h.needsCLI()
		}
		ids := h.ids
		if err := c.revoke(ctx, ids.Creds, ids.Next, ids.Enrolled, ids.Rotation); err != nil {
			return err
		}
		out.RetiredFile = c.retiredFile(h)
		c.reg.RemoveHost(hostID)
		if err := c.do(stepRegistrySaved, func() error { return c.session.SaveRegistry(c.reg) }); err != nil {
			return err
		}
		if c.enr.Token(hostID) != nil || c.enr.Pending(hostID) != nil {
			c.enr.DropPending(hostID)
			if err := c.do(stepListsSaved, c.saveLists); err != nil {
				return err
			}
		}
		for _, id := range []*identitystate.HostIdentity{ids.Next, ids.Creds, ids.Enrolled, ids.Rotation} {
			if id == nil {
				continue
			}
			if err := c.do(stepRecordDeleted, func() error { return c.session.Delete(id.Rel) }); err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

// checkToken finds the entry of the token sum in enr. It compares with every entry in constant time.
func (s *Service) checkToken(enr identitystate.Enrollment, sum [sha256.Size]byte) (identitystate.EnrollmentToken, error) {
	found := -1
	for i, t := range enr.Tokens {
		if subtle.ConstantTimeCompare(t.SHA256[:], sum[:]) == 1 {
			found = i
		}
	}
	switch {
	case found < 0: // used, cancelled and replaced ones too: their entries are gone
		return identitystate.EnrollmentToken{}, refuseToken("unknown")
	case enr.Tokens[found].Expired(s.now()):
		return identitystate.EnrollmentToken{}, refuseToken("expired")
	}
	return enr.Tokens[found], nil
}

// Redeem exchanges a token for the user JWT of publicKey. It never contacts NATS. The token is consumed first
// and is gone for good, so no two identities can come from one token wherever this stops (D16). about gets the
// host once the token is known to be good.
func (s *Service) Redeem(ctx context.Context, token, publicKey string, about func(hostID string)) (out issuer.Redeemed, err error) {
	if _, err := issuer.ParseToken(token); err != nil {
		return out, refuseToken("unknown")
	}
	sum := sha256.Sum256([]byte(token))
	enr, err := identitystate.ReadEnrollment(s.cfg.StateDir)
	if err != nil {
		return out, refuse(issuer.CodeStateInvalid, "%v", err)
	}
	if _, err := s.checkToken(enr, sum); err != nil { // a bad one costs no lock
		return out, err
	}
	if !nkeys.IsValidPublicUserKey(publicKey) { // never quoted: it could be a seed
		return out, refuse(issuer.CodeInvalidRequest, "public_key: not a public user key")
	}
	err = s.change(ctx, keys{agent: true}, func(_ context.Context, c *change) error {
		t, err := c.checkToken(c.enr, sum)
		if err != nil {
			return err
		}
		h := c.describe(c.op, c.reg, c.enr, t.HostID)
		if h == nil || h.token == nil || h.token.SHA256 != sum { // void: hostctl added or changed the host meanwhile
			return refuseToken("superseded")
		}
		ids := h.ids
		if !h.registered {
			// Any record but the public one of a cut-off enrollment is hostctl's, which adds this host right now
			// or was cut off while it did.
			if ids, err = identitystate.LoadPublic(c.cfg.StateDir, c.op, t.HostID); err != nil || ids.Creds != nil || ids.Next != nil || ids.Rotation != nil {
				return refuseToken("superseded")
			}
		}
		about(t.HostID)
		known, err := c.op.KnownKey(c.cfg.StateDir, publicKey)
		if err != nil {
			return err
		}
		if known {
			return refuse(issuer.CodeKeyInUse, "central already knows this public key: make a new key pair; the token is still good")
		}
		minted, err := c.op.MintAgentToken(t.HostID, publicKey)
		if err != nil {
			return err
		}

		c.enr.DropToken(t.HostID)
		if err := c.do(stepTokenConsumed, c.saveLists); err != nil {
			return err
		}
		if h.registered && ids.Rotation == nil { // otherwise it already records the current identity
			if err := c.do(stepRotationSaved, func() error { return c.session.SaveRotation(t.HostID, ids.Current) }); err != nil {
				return err
			}
		}
		if err := c.do(stepRecordSaved, func() error { return c.session.SaveEnrolled(c.op, t.HostID, minted) }); err != nil {
			return err
		}
		if !h.registered {
			c.reg.Hosts = append(c.reg.Hosts, h.RegistryHost)
			if err := c.do(stepRegistrySaved, func() error { return c.session.SaveRegistry(c.reg) }); err != nil {
				return err
			}
			if err := c.do(stepListsSaved, c.saveLists); err != nil { // drops the pending entry
				return err
			}
		}
		out = issuer.Redeemed{HostID: t.HostID, Kind: issuer.Kind(t.Kind), JWT: minted}
		return nil
	})
	return out, err
}
