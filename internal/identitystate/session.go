package identitystate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"time"
)

// Session is one locked change of the identity state. Every function that changes the state is a method
// of it, and only Begin returns one that works (D19).
type Session struct {
	state string
	side  Side
	lock  *stateLock
}

// Begin takes the lock on <state>/shared and returns the only value that can change the state. It waits
// up to limit, then gives up with a *LockedError and has changed nothing. The host side creates state
// and shared/ when they are missing; the issuer side never does.
func Begin(ctx context.Context, state string, side Side, limit time.Duration) (*Session, error) {
	return begin(ctx, state, newLock(state, side, limit))
}

func begin(ctx context.Context, state string, l *stateLock) (*Session, error) {
	if l.side != Host && l.side != Issuer {
		return nil, fmt.Errorf("side %q is neither %s nor %s", l.side, Host, Issuer)
	}
	if err := l.acquire(ctx); err != nil {
		return nil, err
	}
	s := &Session{state: state, side: l.side, lock: l}
	if err := s.tidy(); err != nil {
		return nil, errors.Join(err, s.End())
	}
	return s, nil
}

// End frees the lock; the session can change nothing after it.
func (s *Session) End() error {
	if s.lock == nil {
		return errNoSession
	}
	l := s.lock
	s.lock = nil
	return l.release()
}

var errNoSession = errors.New("the identity state is not locked by this session")

func (s *Session) held() error {
	if s.lock == nil {
		return errNoSession
	}
	return nil
}

// tidy is step 6: what earlier crashes left is put right before anything is read. The issuer side touches
// only the directories it mounts.
func (s *Session) tidy() error {
	dirs := []string{SharedDir, rotatingDir, enrolledDir, bundledDir, NATSDir, RegistryDir}
	if s.side == Host {
		dirs = append(dirs, OperatorDir, CredsDir, IssuerDir)
	}
	if err := cleanTemp(s.state, dirs...); err != nil {
		return err
	}
	if s.side != Host || !isRoot() {
		return nil
	}
	shared := Path(s.state, SharedDir)
	return filepath.WalkDir(shared, func(p string, _ fs.DirEntry, err error) error {
		if err == nil && p != shared {
			err = handOverPath(p, shared)
		}
		if err != nil {
			return fmt.Errorf("giving %s its directory's owner: %w", p, err)
		}
		return nil
	})
}

// EnsureDir creates the state-relative directory rel when missing and re-asserts mode on it. A new one
// below shared/ or operator/ gets that directory's owner when root makes it. The issuer side leaves an
// existing one as it is: the modes are the host side's, and on Docker Desktop's share the issuer may not
// change them.
func (s *Session) EnsureDir(rel string, mode fs.FileMode) error {
	if err := s.held(); err != nil {
		return err
	}
	p := Path(s.state, rel)
	if s.side == Issuer {
		if info, err := os.Stat(p); err == nil && info.IsDir() {
			return nil
		}
	}
	if err := EnsureDirMode(p, mode); err != nil {
		return err
	}
	if parent := path.Dir(rel); parent == SharedDir || parent == OperatorDir {
		if err := handOverPath(p, Path(s.state, parent)); err != nil {
			return fmt.Errorf("giving %s its directory's owner: %w", rel, err)
		}
	}
	return nil
}

// Write writes the state-relative file rel, whose directory must exist.
func (s *Session) Write(rel string, content []byte, mode fs.FileMode) error {
	if err := s.held(); err != nil {
		return err
	}
	p := Path(s.state, rel)
	return WriteAtomic(filepath.Dir(p), filepath.Base(p), content, mode)
}

// Chmod re-asserts mode on the state-relative rel when it exists, on the host side only (see EnsureDir).
func (s *Session) Chmod(rel string, mode fs.FileMode) error {
	if err := s.held(); err != nil || s.side == Issuer {
		return err
	}
	return chmodIfExists(Path(s.state, rel), mode)
}

// Delete removes the state-relative file rel; an absent one is no error, so a cut-off command can be
// repeated.
func (s *Session) Delete(rel string) error {
	if err := s.held(); err != nil {
		return err
	}
	err := retrySharing(func() error { return os.Remove(Path(s.state, rel)) })
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("deleting %s: %w", rel, err)
	}
	return nil
}

// ReassertModes repairs the modes of operator/, issuer/ and shared/ and of every file in them that this
// package writes.
func (s *Session) ReassertModes() error {
	for _, name := range operatorFiles {
		if err := s.Chmod(OperatorDir+"/"+name, SecretMode); err != nil {
			return err
		}
	}
	for _, rel := range []string{AppRel, EnrollmentRel, SharedDir + "/" + kernelFile, SigningKeyRel, SystemCredsRel} {
		if err := s.Chmod(rel, SecretMode); err != nil {
			return err
		}
	}
	for _, dir := range []string{IssuerDir, SharedDir, rotatingDir, enrolledDir, bundledDir} {
		if err := s.Chmod(dir, DirMode); err != nil {
			return err
		}
	}
	for _, dir := range []string{rotatingDir, enrolledDir, bundledDir} {
		names, err := List(Path(s.state, dir))
		if err != nil {
			return err
		}
		for _, name := range names {
			if err := s.Chmod(dir+"/"+name, SecretMode); err != nil {
				return err
			}
		}
	}
	return nil
}
