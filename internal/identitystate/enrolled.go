package identitystate

import "fmt"

// HostIdentities is every identity the state holds for one host, each verified or nil, and which of them
// is the host's own (§6.5). A host has a .creds, or a public record when it holds its own key, and both
// only while a rotation turns the one kind into the other.
type HostIdentities struct {
	Creds, Enrolled *HostIdentity
	Rotation        *HostIdentity // the previous identity of a pending rotation

	Current  *HostIdentity // the host's identity; nil when it has none, or on a conflict
	Leftover *HostIdentity // the file that finishing the pending rotation deletes
	Conflict error         // a .creds and a public record that no rotation joins

	Retired bool          // Creds holds a revoked key and is not the host's identity any more (B11 §6.4)
	Next    *HostIdentity // LoadPublic only: a .creds that hostctl may not have finished writing
}

// Resolve applies §6.5's table. rotation may be nil.
func Resolve(hostID string, creds, enrolled, rotation *HostIdentity) *HostIdentities {
	h := &HostIdentities{Creds: creds, Enrolled: enrolled, Rotation: rotation}
	switch {
	case enrolled == nil:
		h.Current = creds
	case creds == nil:
		h.Current = enrolled
	case rotation != nil && rotation.Pub == enrolled.Pub:
		h.Current, h.Leftover = creds, enrolled
	case rotation != nil && rotation.Pub == creds.Pub:
		h.Current, h.Leftover = enrolled, creds
	default:
		h.Conflict = fmt.Errorf("%s and %s are different identities and no rotation joins them: run hostctl remove %s, then add the host again",
			CredsRel(hostID), EnrolledRel(hostID), hostID)
	}
	return h
}

// LoadEnrolled reads the host's public record: absent is (nil, nil), and one that does not verify is
// refused.
func LoadEnrolled(state string, o *Operator, hostID string) (*HostIdentity, error) {
	return loadToken(state, o, hostID, EnrolledRel(hostID))
}

// LoadHost reads and verifies every identity of hostID. A conflict is not an error: remove resolves it.
func LoadHost(state string, o *Operator, hostID string) (*HostIdentities, error) {
	return loadHost(state, o, hostID, always)
}

// LoadCurrent is LoadHost for a caller that only needs Current: it reads the rotation record only when it
// decides between two identities, so an unusable record of a bundle host does not stop it.
func LoadCurrent(state string, o *Operator, hostID string) (*HostIdentities, error) {
	return loadHost(state, o, hostID, whenItDecides)
}

// LoadForCheck is LoadHost for hostctl check, which reports a rotation record that does not verify from its
// own listing: here such a record only joins nothing.
func LoadForCheck(state string, o *Operator, hostID string) (*HostIdentities, error) {
	return loadHost(state, o, hostID, leniently)
}

// When loadHost reads the rotation record.
type readRotation int

const (
	always readRotation = iota
	whenItDecides
	leniently
)

func loadHost(state string, o *Operator, hostID string, when readRotation) (*HostIdentities, error) {
	creds, err := LoadCreds(state, o, hostID)
	if err != nil {
		return nil, err
	}
	enrolled, err := LoadEnrolled(state, o, hostID)
	if err != nil {
		return nil, err
	}
	var rotation *HostIdentity
	known := true
	if when != whenItDecides || creds != nil && enrolled != nil {
		if rotation, err = LoadRotation(state, o, hostID); err != nil {
			if when != leniently {
				return nil, err
			}
			known = false
		}
	}
	return o.resolve(hostID, creds, enrolled, rotation, known, func() registered { return readRegistered(state) }), nil
}

// SaveEnrolled writes the public record of a host that holds its own key: its user JWT, and nothing that
// could sign (D14). A token that does not verify for hostID is refused.
func (s *Session) SaveEnrolled(o *Operator, hostID, token string) error {
	rel := EnrolledRel(hostID)
	id, err := verifyRecord(o, hostID, token, rel)
	if err != nil {
		return err
	}
	if err := s.EnsureDir(enrolledDir, DirMode); err != nil {
		return err
	}
	return s.Write(rel, []byte(id.token+"\n"), SecretMode)
}
