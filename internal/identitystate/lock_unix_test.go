//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package identitystate

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestRootHandsOverLockFiles (T9): root changes a state whose shared/ belongs to 65532 and is stopped after
// every step of taking the lock in turn. Whatever is then visible under a lock file's name belongs to 65532
// and is complete, and the next run takes the lock (AC8; §6.2 Root).
func TestRootHandsOverLockFiles(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root: only root creates files another user cannot use")
	}
	const uid = 65532
	for _, planted := range []bool{false, true} {
		for stopAt, done := 1, false; !done; stopAt++ {
			state := t.TempDir()
			shared := filepath.Join(state, "shared")
			if err := errors.Join(os.Mkdir(shared, 0o700), os.Chown(shared, uid, uid)); err != nil {
				t.Fatal(err)
			}
			if planted { // what a crash of the measured lock could leave
				if err := os.WriteFile(filepath.Join(shared, ".lock"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			l := newLock(state, Host, 2*time.Second)
			steps := 0
			l.step = func() error {
				if steps++; steps == stopAt {
					return errors.New("stop")
				}
				return nil
			}
			check := func(when string) {
				for _, name := range []string{".lock", ".lock.owner"} {
					info, err := os.Lstat(filepath.Join(shared, name))
					if errors.Is(err, fs.ErrNotExist) {
						continue
					}
					if err != nil {
						t.Fatal(err)
					}
					if owner, _ := fileOwner(info); owner != uid || info.Mode().Perm() != 0o600 {
						t.Errorf("planted %v, %s step %d: %s belongs to %d with mode %v; want %d, 0600", planted, when, stopAt, name, owner, info.Mode().Perm(), uid)
					}
				}
				if text, err := l.readOwner(); err == nil && text != l.text() {
					t.Errorf("planted %v, %s step %d: the owner file holds %q; want %q", planted, when, stopAt, text, l.text())
				}
			}
			s, err := begin(context.Background(), state, l)
			switch {
			case err == nil: // stopAt is past the last step
				done = true
				check("held after")
				if err := s.End(); err != nil {
					t.Error(err)
				}
				if stopAt < 8 {
					t.Errorf("only %d steps; the hook misses some", stopAt-1)
				}
				continue
			case !errors.Is(err, errCrash):
				t.Fatalf("begin: %v", err)
			}
			check("stopped after")
			if s, err = Begin(context.Background(), state, Host, 2*time.Second); err != nil {
				t.Fatalf("planted %v: the run after a stop at step %d: %v", planted, stopAt, err)
			}
			if err := s.End(); err != nil {
				t.Error(err)
			}
			if left, _ := os.ReadDir(shared); len(left) != 1 {
				t.Errorf("planted %v, step %d: shared/ holds %v; want only .lock", planted, stopAt, left)
			}
		}
	}
}
