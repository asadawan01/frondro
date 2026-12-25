package identitystate

import (
	"bytes"
	"fmt"
	"io/fs"
	"time"

	"github.com/nats-io/jwt/v2"
)

// HostIdentity is one verified agent identity of a host: its .creds, its public record or its rotation
// record.
type HostIdentity struct {
	Pub string // the public user key
	Rel string // the state-relative file it was read from

	iat    int64
	claims *jwt.UserClaims
	token  string // the user JWT
}

func newHostIdentity(uc *jwt.UserClaims, token, rel string) *HostIdentity {
	return &HostIdentity{Pub: uc.Subject, Rel: rel, iat: uc.IssuedAt, claims: uc, token: token}
}

// Revoked says whether APP, as loaded, revokes id.
func (o *Operator) Revoked(id *HostIdentity) bool { return o.app.IsClaimRevoked(id.claims) }

// LoadCreds reads the host's .creds: absent is (nil, nil); one that does not verify is refused, never
// replaced.
func LoadCreds(state string, o *Operator, hostID string) (*HostIdentity, error) {
	rel := CredsRel(hostID)
	file, ok, err := ReadFile(Path(state, rel), rel)
	if err != nil || !ok {
		return nil, err
	}
	uc, err := verifyAgentCreds(file, o, hostID)
	if err != nil {
		return nil, refuseCreds(Path(state, rel), rel, err)
	}
	token, err := jwt.ParseDecoratedJWT(file)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", rel, err)
	}
	return newHostIdentity(uc, token, rel), nil
}

// LoadRotation reads the host's rotation record, in either layout: absent is (nil, nil); otherwise it must
// be a user JWT that the agent signing key issued for APP with exactly the tag host:<hostID>.
func LoadRotation(state string, o *Operator, hostID string) (*HostIdentity, error) {
	file, rel, ok, err := readMoved(state, RotationRel(hostID), oldRotationRel(hostID))
	if err != nil || !ok {
		return nil, err
	}
	return verifyRecord(o, hostID, string(bytes.TrimSpace(file)), rel)
}

// verifyRecord is the one rule for a file that holds a host's user JWT and no seed.
func verifyRecord(o *Operator, hostID, token, rel string) (*HostIdentity, error) {
	uc, err := jwt.DecodeUserClaims(token)
	if err != nil {
		return nil, fmt.Errorf("%s: not a valid user JWT", rel)
	}
	if err := verifyAgentClaims(uc, o, hostID); err != nil {
		return nil, fmt.Errorf("%s: %w", rel, err)
	}
	return newHostIdentity(uc, token, rel), nil
}

// SaveCreds verifies and writes a freshly minted .creds of hostID and returns its public key.
func (s *Session) SaveCreds(o *Operator, hostID string, creds []byte) (pub string, err error) {
	uc, err := verifyAgentCreds(creds, o, hostID)
	if err != nil {
		return "", fmt.Errorf("the new identity of %s: %w", hostID, err)
	}
	if err := s.EnsureDir(CredsDir, DirMode); err != nil {
		return "", err
	}
	return uc.Subject, s.Write(CredsRel(hostID), creds, PublicMode)
}

// SaveRotation records id as hostID's previous identity: its JWT, never its seed.
func (s *Session) SaveRotation(hostID string, id *HostIdentity) error {
	if err := s.EnsureDir(rotatingDir, DirMode); err != nil {
		return err
	}
	return s.Write(RotationRel(hostID), []byte(id.token+"\n"), SecretMode)
}

// revokeIdentities revokes in memory, by user public key at max(now, iat) and never jwt.All, every
// identity APP does not revoke yet, deduplicated by key, in one re-encode of APP. It returns those it
// revoked; the stored claims must then revoke every one, or it fails.
func revokeIdentities(o *Operator, ids ...*HostIdentity) ([]*HostIdentity, error) {
	seen := map[string]bool{}
	var todo []*HostIdentity
	for _, id := range ids {
		if id == nil || seen[id.Pub] {
			continue
		}
		seen[id.Pub] = true
		if !o.Revoked(id) {
			todo = append(todo, id)
		}
	}
	if len(todo) == 0 {
		return nil, nil
	}
	err := o.reencodeApp(func(c *jwt.AccountClaims) {
		t := time.Now().Unix()
		for _, id := range todo {
			c.RevokeAt(id.Pub, time.Unix(max(t, id.iat), 0))
		}
	})
	if err != nil {
		return nil, err
	}
	for _, id := range todo {
		if !o.Revoked(id) {
			return nil, fmt.Errorf("the re-encoded APP does not revoke identity %s", id.Pub)
		}
	}
	return todo, nil
}

// saveApp writes app.jwt and then the server include rendered from the same state, each only when its
// bytes change, so the next make up finds nothing to recreate. It reports whether the include was
// written.
func (s *Session) saveApp(o *Operator) (includeWritten bool, err error) {
	if err := notMoved(o); err != nil {
		return false, err
	}
	if err := s.EnsureDir(NATSDir, DirMode); err != nil {
		return false, err
	}
	if _, err := s.writeChanged(AppRel, []byte(o.appJWT+"\n"), SecretMode); err != nil {
		return false, err
	}
	return s.writeChanged(IncludeRel, o.renderInclude(), PublicMode)
}

func (s *Session) writeChanged(rel string, content []byte, mode fs.FileMode) (written bool, err error) {
	old, _, err := ReadFile(Path(s.state, rel), rel)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(old, content) {
		return true, s.Write(rel, content, mode)
	}
	return false, s.Chmod(rel, mode)
}

// IncludeChanged says whether the server include on disk differs from the one o renders.
func (o *Operator) IncludeChanged(state string) (bool, error) {
	old, _, err := ReadFile(Path(state, IncludeRel), IncludeRel)
	return !bytes.Equal(old, o.renderInclude()), err
}

// WriteInclude writes the server include rendered from o.
func (s *Session) WriteInclude(o *Operator) error {
	return s.Write(IncludeRel, o.renderInclude(), PublicMode)
}
