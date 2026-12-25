package identitystate

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/nats-io/jwt/v2"
)

// An install older than shared/ keeps app.jwt and the rotation records in operator/. Every reader accepts
// both places; only FinishMove, and Rollback in the other direction, move them, under the lock (D6, D21).

// oldRotationRel is where the older layout keeps RotationRel(hostID).
func oldRotationRel(hostID string) string {
	return oldRotatingDir + "/" + AgentPrefix + hostID + tokenExt
}

// readMoved reads a file from its new place or its old one and returns which. shared/ is looked at a
// second time, because an unlocked reader beside a move can miss the file in both places. Two copies must
// be byte-identical: a move never leaves two, so a person made them, and hostctl never chooses.
func readMoved(state, newRel, oldRel string) (content []byte, rel string, ok bool, err error) {
	moved, inNew, err := ReadFile(Path(state, newRel), newRel)
	if err != nil {
		return nil, newRel, false, err
	}
	old, inOld, err := ReadFile(Path(state, oldRel), oldRel)
	if err != nil {
		return nil, oldRel, false, err
	}
	switch {
	case inNew && inOld && !bytes.Equal(moved, old):
		return nil, newRel, false, twoCopies(newRel, oldRel, moved, old)
	case inNew:
		return moved, newRel, true, nil
	case inOld:
		return old, oldRel, true, nil
	}
	moved, inNew, err = ReadFile(Path(state, newRel), newRel)
	return moved, newRel, inNew, err
}

func twoCopies(newRel, oldRel string, moved, old []byte) error {
	if newRel != AppRel {
		return fmt.Errorf("%s and %s both exist and differ; hostctl never chooses: move the outdated one out of the state directory", oldRel, newRel)
	}
	ages := ""
	from, errOld := jwt.DecodeAccountClaims(string(bytes.TrimSpace(old)))
	to, errNew := jwt.DecodeAccountClaims(string(bytes.TrimSpace(moved)))
	if errOld == nil && errNew == nil {
		at := func(c *jwt.AccountClaims) string { return time.Unix(c.IssuedAt, 0).UTC().Format(time.RFC3339) }
		ages = fmt.Sprintf(" (%s was issued %s with %d revocations, %s %s with %d)",
			oldRel, at(from), len(from.Revocations), newRel, at(to), len(to.Revocations))
	}
	return fmt.Errorf("%s and %s both exist and differ, and one may lack revocations that the other holds; hostctl never chooses: "+
		"move the outdated one out of the state directory%s", oldRel, newRel, ages)
}

// checkRecordCopies refuses a rotation record that exists in both places with different bytes, for every
// command alike.
func checkRecordCopies(state string) error {
	names, err := List(Path(state, oldRotatingDir))
	if err != nil {
		return err
	}
	for _, name := range names {
		newRel := rotatingDir + "/" + name
		if _, err := os.Lstat(Path(state, newRel)); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if _, _, _, err := readMoved(state, newRel, oldRotatingDir+"/"+name); err != nil {
			return err
		}
	}
	return nil
}

// RotationRecords lists the rotation records of both layouts, state-relative and by name, each where it
// was found. shared/ is listed twice for readMoved's reason.
func RotationRecords(state string) ([]string, error) {
	var lists [3][]string
	for i, dir := range []string{rotatingDir, oldRotatingDir, rotatingDir} {
		var err error
		if lists[i], err = List(Path(state, dir)); err != nil {
			return nil, err
		}
	}
	inNew := unionSorted(lists[0], lists[2])
	at := map[string]string{}
	for _, name := range lists[1] {
		at[name] = oldRotatingDir + "/" + name
	}
	for _, name := range inNew {
		at[name] = rotatingDir + "/" + name
	}
	var rels []string
	for _, name := range unionSorted(inNew, lists[1]) {
		rels = append(rels, at[name])
	}
	return rels, nil
}

// EnrolledRecords lists the public records, state-relative and by name.
func EnrolledRecords(state string) ([]string, error) {
	names, err := List(Path(state, enrolledDir))
	for i, name := range names {
		names[i] = enrolledDir + "/" + name
	}
	return names, err
}

// FinishMove moves what an older layout left in operator/ into shared/: the rotation records, then
// app.jwt, then the empty operator/rotating/. Each file is one rename, so it is always in exactly one
// place with its bytes unchanged, and the next change finishes a move that was cut off. report gets one
// line for each step as it lands, and nothing when there is nothing to move.
func (s *Session) FinishMove(report func(format string, args ...any)) error {
	if err := s.held(); err != nil {
		return err
	}
	if err := s.moveRecords(oldRotatingDir, rotatingDir, report); err != nil {
		return err
	}
	if err := s.moveFile(oldAppRel, AppRel, report); err != nil {
		return err
	}
	return s.dropEmpty(oldRotatingDir)
}

// Rollback prepares the state for a release that reads only operator/ and accepts only an APP signed by
// operator.nk (spec L2-M5-I08 §6.6). It works offline and can be repeated: a run that was cut off is
// finished by the next one. app.jwt moves last, because that release refuses the state until it is back, and
// so never accepts one whose rotation records it cannot see. operator.jwt keeps the signing key, so no server
// that starts from any of these files refuses a host (D14). report gets one line for each step as it lands.
func (s *Session) Rollback(o *Operator, report func(format string, args ...any)) error {
	if err := s.held(); err != nil {
		return err
	}
	if err := needKey(o.opKP, operatorSeedFile, "preparing the state for an earlier release"); err != nil {
		return err
	}
	if o.app.Issuer == o.opPub {
		report("account APP kept (%s)", o.appFile)
	} else {
		if err := o.reencodeApp(func(*jwt.AccountClaims) {}); err != nil {
			return err
		}
		if o.appFile == AppRel { // Load accepts an identical second copy; left there, it would now differ
			if err := s.Delete(oldAppRel); err != nil {
				return err
			}
		}
		if err := s.Write(o.appFile, []byte(o.appJWT+"\n"), SecretMode); err != nil {
			return err
		}
		report("account APP re-signed with %s (%s)", operatorSeedFile, o.appFile)
	}

	if err := s.EnsureDir(NATSDir, DirMode); err != nil {
		return err
	}
	written, err := s.writeChanged(IncludeRel, o.renderInclude(), PublicMode)
	if err != nil {
		return err
	}
	verb := "kept"
	if written {
		verb = "written"
	}
	report("server include %s (%s)", verb, IncludeRel)

	if err := s.moveRecords(rotatingDir, oldRotatingDir, report); err != nil {
		return err
	}
	if err := s.moveFile(AppRel, oldAppRel, report); err != nil {
		return err
	}
	return s.dropEmpty(rotatingDir)
}

// moveRecords moves every rotation record of the directory from into to, which it makes when needed.
func (s *Session) moveRecords(from, to string, report func(format string, args ...any)) error {
	names, err := List(Path(s.state, from))
	if err != nil {
		return err
	}
	for _, name := range names {
		if ok, _ := path.Match(AgentPrefix+"*"+tokenExt, name); !ok {
			continue // hostctl check reports it, as before
		}
		if err := s.EnsureDir(to, DirMode); err != nil {
			return err
		}
		if err := s.moveFile(from+"/"+name, to+"/"+name, report); err != nil {
			return err
		}
	}
	return nil
}

// moveFile moves one file between operator/ and shared/, in either direction, with one rename.
func (s *Session) moveFile(fromRel, toRel string, report func(format string, args ...any)) error {
	_, there, err := ReadFile(Path(s.state, fromRel), fromRel)
	if err != nil || !there {
		return err
	}
	newRel, oldRel := toRel, fromRel
	if strings.HasPrefix(fromRel, SharedDir+"/") {
		newRel, oldRel = fromRel, toRel
	}
	if _, _, _, err := readMoved(s.state, newRel, oldRel); err != nil {
		return err
	}
	from, to := Path(s.state, fromRel), Path(s.state, toRel)
	if _, err := os.Lstat(to); err == nil { // readMoved found them identical
		if err := s.Delete(fromRel); err != nil {
			return err
		}
		report("%s deleted: %s is identical", fromRel, toRel)
		return nil
	}
	if err := handOverPath(from, filepath.Dir(to)); err != nil {
		return fmt.Errorf("giving %s the owner of %s: %w", fromRel, path.Dir(toRel), err)
	}
	err = retrySharing(func() error { return os.Rename(from, to) })
	switch {
	case crossDevice(err):
		return fmt.Errorf("moving %s to %s: %s/ and %s/ must be on one file system: %w", fromRel, toRel, OperatorDir, SharedDir, err)
	case err != nil:
		return fmt.Errorf("moving %s to %s: %w", fromRel, toRel, err)
	}
	if err := errors.Join(syncDir(filepath.Dir(to)), syncDir(filepath.Dir(from))); err != nil {
		return fmt.Errorf("flushing the move of %s: %w", fromRel, err)
	}
	report("%s moved to %s", fromRel, toRel)
	return nil
}

// dropEmpty removes the directory rel when it exists and holds nothing.
func (s *Session) dropEmpty(rel string) error {
	entries, err := os.ReadDir(Path(s.state, rel))
	if errors.Is(err, fs.ErrNotExist) || err == nil && len(entries) > 0 {
		return nil
	}
	if err != nil {
		return fmt.Errorf("listing %s: %w", rel, err)
	}
	return s.Delete(rel)
}

// Present says whether any operator file exists, in either layout. It creates and locks nothing, and is
// for telling an empty directory from a state, never for a decision about one (D20).
func Present(state string) (bool, error) {
	rels := []string{AppRel, oldAppRel, AppRel} // a move beside this look: readMoved's reason
	for _, name := range operatorFiles {
		rels = append(rels, OperatorDir+"/"+name)
	}
	for _, rel := range rels {
		if _, err := os.Lstat(Path(state, rel)); err == nil {
			return true, nil
		} else if !errors.Is(err, fs.ErrNotExist) {
			return false, fmt.Errorf("inspecting %s: %w", rel, err)
		}
	}
	return false, nil
}
