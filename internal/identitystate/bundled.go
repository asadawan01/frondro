package identitystate

import (
	"bytes"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/asadawan01/frondro/internal/natsgrants"
)

// A bundle host's key was made by hostctl, and its .creds holds the seed, so no container ever sees that
// file. shared/bundled/ holds a public copy of its user JWT, which is all the issuer needs to revoke the
// host (spec L2-M5-B11 §6.4, D1). hostctl keeps it in step with creds/; the issuer only deletes there.

// BundledRel is the public copy of a bundle host's user JWT.
func BundledRel(hostID string) string { return bundledDir + "/" + AgentPrefix + hostID + tokenExt }

// NextRel is the user JWT of a .creds that is about to be written. One that exists while the lock is free
// means that a hostctl command was cut off between the two.
func NextRel(hostID string) string { return bundledDir + "/" + AgentPrefix + hostID + nextExt }

// SaveCreds verifies and writes a freshly minted .creds of hostID and returns its public key. The public
// copies go around it, so central knows from shared/ alone every key that may be live, wherever this stops.
func (s *Session) SaveCreds(o *Operator, hostID string, creds []byte) (pub string, err error) {
	id, err := credsIdentity(creds, o, hostID)
	if err != nil {
		return "", fmt.Errorf("the new identity of %s: %w", hostID, err)
	}
	for _, dir := range []string{bundledDir, CredsDir} {
		if err := s.EnsureDir(dir, DirMode); err != nil {
			return "", err
		}
	}
	record := []byte(id.token + "\n")
	if err := s.Write(NextRel(hostID), record, SecretMode); err != nil {
		return "", err
	}
	if err := s.Write(CredsRel(hostID), creds, PublicMode); err != nil {
		return "", err
	}
	if err := s.Write(BundledRel(hostID), record, SecretMode); err != nil {
		return "", err
	}
	return id.Pub, s.Delete(NextRel(hostID))
}

// DeleteCreds deletes hostID's .creds and then its public copies. What is absent is no error.
func (s *Session) DeleteCreds(hostID string) error {
	for _, rel := range []string{CredsRel(hostID), BundledRel(hostID), NextRel(hostID)} {
		if err := s.Delete(rel); err != nil {
			return err
		}
	}
	return nil
}

// registered is the set of host ids in the registry. known is false when it is missing or cannot be read:
// nothing may then be concluded from a host's absence.
type registered struct {
	known bool
	hosts map[string]bool
}

func readRegistered(state string) registered {
	doc, err := ReadRegistry(state)
	if err != nil {
		return registered{}
	}
	r := registered{known: true, hosts: map[string]bool{}}
	for _, h := range doc.Hosts {
		r.hosts[h.HostID] = true
	}
	return r
}

// lacks says that the registry was read and does not list hostID.
func (r registered) lacks(hostID string) bool { return r.known && !r.hosts[hostID] }

// retired says whether creds, a .creds or its public copy, no longer counts as its host's identity: its key
// is revoked, and either the host has a live public record and no rotation that names that key, or the
// registry does not list the host. A revoked one of a registered host without a live public record is a
// half-finished removal, and is not retired. rotationKnown is false when there is a rotation record that
// cannot be read.
func (o *Operator) retired(creds, enrolled, rotation *HostIdentity, rotationKnown bool, reg registered, hostID string) bool {
	if creds == nil || !o.Revoked(creds) {
		return false
	}
	if enrolled != nil && !o.Revoked(enrolled) && rotationKnown && (rotation == nil || rotation.Pub != creds.Pub) {
		return true
	}
	return reg.lacks(hostID)
}

// loadToken reads one public file of hostID: absent is (nil, nil).
func loadToken(state string, o *Operator, hostID, rel string) (*HostIdentity, error) {
	file, ok, err := ReadFile(Path(state, rel), rel)
	if err != nil || !ok {
		return nil, err
	}
	return verifyRecord(o, hostID, string(bytes.TrimSpace(file)), rel)
}

// LoadPublic reads and verifies hostID's identities from shared/ alone, as the issuer sees them: Creds is
// the public copy of the .creds, and Next the one of a .creds that hostctl may not have finished writing.
func LoadPublic(state string, o *Operator, hostID string) (*HostIdentities, error) {
	bundled, err := loadToken(state, o, hostID, BundledRel(hostID))
	if err != nil {
		return nil, err
	}
	next, err := loadToken(state, o, hostID, NextRel(hostID))
	if err != nil {
		return nil, err
	}
	enrolled, err := LoadEnrolled(state, o, hostID)
	if err != nil {
		return nil, err
	}
	rotation, err := LoadRotation(state, o, hostID)
	if err != nil {
		return nil, err
	}
	h := o.resolve(hostID, bundled, enrolled, rotation, true, func() registered { return readRegistered(state) })
	h.Next = next
	return h, nil
}

// resolve is Resolve without a retired .creds, which it still returns in Creds so that remove deletes it.
// reg is called only when the registry can decide something.
func (o *Operator) resolve(hostID string, creds, enrolled, rotation *HostIdentity, rotationKnown bool, reg func() registered) *HostIdentities {
	if creds == nil || !o.Revoked(creds) || !o.retired(creds, enrolled, rotation, rotationKnown, reg(), hostID) {
		return Resolve(hostID, creds, enrolled, rotation)
	}
	h := Resolve(hostID, nil, enrolled, rotation)
	h.Creds, h.Retired = creds, true
	return h
}

// hostFiles is everything a side sees of one host's identities. A file that does not verify is in broken.
type hostFiles struct {
	hostID                                   string
	creds, bundled, next, enrolled, rotation *HostIdentity
	credsThere, nextThere, rotationKnown     bool
	broken                                   bool
}

// readHostFiles reads the files of every host that has one, by host id. Only the host side looks at creds/.
// Names that are no host's are left out: hostctl check reports them.
func readHostFiles(state string, o *Operator, side Side) ([]hostFiles, error) {
	var ids []string
	add := func(names []string, ext string) {
		for _, name := range names {
			rest, ok := strings.CutPrefix(name, AgentPrefix)
			if hostID, isExt := strings.CutSuffix(rest, ext); ok && isExt && natsgrants.ValidateHost(hostID) == nil {
				ids = append(ids, hostID)
			}
		}
	}
	lists := []struct{ dir, ext string }{{bundledDir, tokenExt}, {bundledDir, nextExt}, {enrolledDir, tokenExt}}
	if side == Host {
		lists = append(lists, struct{ dir, ext string }{CredsDir, credsExt})
	}
	for _, l := range lists {
		names, err := List(Path(state, l.dir))
		if err != nil {
			return nil, err
		}
		add(names, l.ext)
	}
	records, err := RotationRecords(state)
	if err != nil {
		return nil, err
	}
	for i, rel := range records {
		records[i] = path.Base(rel)
	}
	add(records, tokenExt)

	var all []hostFiles
	for _, hostID := range unionSorted(ids) {
		f := hostFiles{hostID: hostID}
		read := func(load func() (*HostIdentity, error)) (id *HostIdentity, there bool) {
			id, err := load()
			f.broken = f.broken || err != nil
			return id, id != nil || err != nil
		}
		token := func(rel string) func() (*HostIdentity, error) {
			return func() (*HostIdentity, error) { return loadToken(state, o, hostID, rel) }
		}
		if side == Host {
			f.creds, f.credsThere = read(func() (*HostIdentity, error) { return LoadCreds(state, o, hostID) })
		}
		f.bundled, _ = read(token(BundledRel(hostID)))
		f.next, f.nextThere = read(token(NextRel(hostID)))
		f.enrolled, _ = read(token(EnrolledRel(hostID)))
		var there bool
		f.rotation, there = read(func() (*HostIdentity, error) { return LoadRotation(state, o, hostID) })
		f.rotationKnown = !there || f.rotation != nil
		all = append(all, f)
	}
	return all, nil
}

// spent lists what f's host left behind, each with a revoked key: on the host side a retired .creds with its
// public copies, and on both sides, for a host that the registry does not list, every record once all its
// keys are revoked. A file that does not verify may be the only trace of a live key, so with one nothing is
// deleted of an unregistered host but a retired .creds.
func (o *Operator) spent(f hostFiles, side Side, reg registered) []*HostIdentity {
	var ids []*HostIdentity
	if side == Host {
		creds, registry := f.creds, reg
		if !f.credsThere { // a command was cut off between deleting the .creds and its public copy
			creds, registry = f.bundled, registered{}
		}
		if o.retired(creds, f.enrolled, f.rotation, f.rotationKnown, registry, f.hostID) {
			ids = append(ids, f.creds)
			for _, id := range []*HostIdentity{f.bundled, f.next} {
				if id != nil && o.Revoked(id) {
					ids = append(ids, id)
				}
			}
		}
	}
	all := []*HostIdentity{f.creds, f.bundled, f.next, f.enrolled, f.rotation}
	live := func(id *HostIdentity) bool { return id != nil && !o.Revoked(id) }
	if reg.lacks(f.hostID) && !f.broken && !slices.ContainsFunc(all, live) {
		ids = append(ids, all...)
	}
	var out []*HostIdentity
	for _, id := range ids {
		if id != nil && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// Spent is a file with a revoked key that no longer counts, and that the next change deletes.
type Spent struct{ HostID, Rel string }

// ListSpent lists, for hostctl check, what ConvergeHosts would delete because its key is revoked.
func ListSpent(state string, o *Operator) ([]Spent, error) {
	files, err := readHostFiles(state, o, Host)
	if err != nil {
		return nil, err
	}
	reg := readRegistered(state)
	var out []Spent
	for _, f := range files {
		for _, id := range o.spent(f, Host, reg) {
			out = append(out, Spent{f.hostID, id.Rel})
		}
	}
	return out, nil
}

// ConvergeHosts brings shared/bundled/ in step with creds/ and deletes what a finished change left behind.
// cleaned names the hosts it deleted something of. report gets one line per change and none when there is
// none. A .creds that does not verify is left alone with its public copies.
func (s *Session) ConvergeHosts(o *Operator, report func(format string, args ...any)) (cleaned []string, err error) {
	if err := s.held(); err != nil {
		return nil, err
	}
	files, err := readHostFiles(s.state, o, Host)
	if err != nil {
		return nil, err
	}
	reg := readRegistered(s.state)
	for _, f := range files {
		done, err := s.deleteSpent(o, f, Host, reg, report)
		if err != nil {
			return cleaned, err
		}
		credsGone := !f.credsThere || f.creds != nil && slices.Contains(done, f.creds.Rel)
		if f.creds != nil && !credsGone && (f.bundled == nil || f.bundled.token != f.creds.token) {
			if err := s.EnsureDir(bundledDir, DirMode); err != nil {
				return cleaned, err
			}
			if err := s.Write(BundledRel(f.hostID), []byte(f.creds.token+"\n"), SecretMode); err != nil {
				return cleaned, err
			}
			report("host %s public record written (%s)", f.hostID, BundledRel(f.hostID))
		}
		next := NextRel(f.hostID)
		if f.nextThere && !slices.Contains(done, next) && (credsGone || f.creds != nil) {
			if err := s.Delete(next); err != nil {
				return cleaned, err
			}
			report("host %s leftover record deleted (%s)", f.hostID, next)
			done = append(done, next)
		}
		if len(done) > 0 {
			cleaned = append(cleaned, f.hostID)
		}
	}
	return cleaned, nil
}

// DeleteGarbage deletes, on the issuer's side, the records of every host that the registry does not list and
// whose keys are all revoked. It never judges creds/, which the issuer cannot see.
func (s *Session) DeleteGarbage(o *Operator) error {
	if err := s.held(); err != nil {
		return err
	}
	files, err := readHostFiles(s.state, o, Issuer)
	if err != nil {
		return err
	}
	reg := readRegistered(s.state)
	for _, f := range files {
		if _, err := s.deleteSpent(o, f, Issuer, reg, func(string, ...any) {}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) deleteSpent(o *Operator, f hostFiles, side Side, reg registered, report func(format string, args ...any)) (done []string, err error) {
	for _, id := range o.spent(f, side, reg) {
		if err := s.Delete(id.Rel); err != nil {
			return done, err
		}
		what := "leftover record"
		if id == f.creds {
			what = "retired credential"
		}
		report("host %s %s deleted (%s)", f.hostID, what, id.Rel)
		done = append(done, id.Rel)
	}
	return done, nil
}

// RestorePrevious makes the previous identity of a waiting rotation the host's own again, in one write or
// delete. The caller has revoked the newer key, whose public record this replaces.
func (s *Session) RestorePrevious(o *Operator, hostID string, ids *HostIdentities) error {
	if ids.Rotation == nil {
		return fmt.Errorf("host %s has no rotation record", hostID)
	}
	if ids.Creds != nil && ids.Creds.Pub == ids.Rotation.Pub {
		return s.Delete(EnrolledRel(hostID))
	}
	return s.SaveEnrolled(o, hostID, ids.Rotation.token)
}

// KnownKey says whether central has ever recorded pub: as any host's identity in shared/, or as a revoked
// key. Revocation is by key, so a second use of one would cut off the wrong host (spec L2-M5-B11 D27).
func (o *Operator) KnownKey(state, pub string) (bool, error) {
	if _, ok := o.app.Revocations[pub]; ok {
		return true, nil
	}
	files, err := readHostFiles(state, o, Issuer)
	if err != nil {
		return false, err
	}
	for _, f := range files {
		for _, id := range []*HostIdentity{f.bundled, f.next, f.enrolled, f.rotation} {
			if id != nil && id.Pub == pub {
				return true, nil
			}
		}
	}
	return false, nil
}
