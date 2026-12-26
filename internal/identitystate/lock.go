package identitystate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Side is one of the two programs that change the state.
type Side string

// The two sides, and how long Begin waits by default. The longest legitimate hold is about 12 s: a 5 s
// dial, a 5 s push, up to 1 s for a newer iat, and the writes (D13).
const (
	Host   Side = "host"
	Issuer Side = "issuer"

	DefaultLimit = 30 * time.Second
)

const (
	kernelFile = ".lock"       // empty; never replaced or deleted
	ownerFile  = ".lock.owner" // exists only while the lock is held, or after a crash

	lockPoll      = 20 * time.Millisecond
	namelessLimit = 5 * time.Second
)

// LockedError is Begin giving up at its limit: nothing was changed.
type LockedError struct {
	By     Side // the side that holds the lock, "" when nobody could be named
	Side   Side // the side that gave up
	Waited time.Duration
}

func (e *LockedError) Error() string {
	const text = "the identity state is locked%s and stayed locked for %s; nothing was changed. %s"
	by, fix := " (shared/.lock.owner names no side)", "Try again"
	switch {
	case e.Side == Host && e.By == Issuer:
		by, fix = " by the issuer", "If the issuer is running, try again. If it stopped, start it again, or run make issuer-unlock: it clears its own lock"
	case e.Side == Host && e.By == Host:
		by, fix = " by another hostctl command", "Wait for that command to end, then try again"
	case e.Side == Issuer && e.By == Host:
		by, fix = " by hostctl", "If no hostctl command is running, run one that changes the state, for example hostctl init: it clears its own lock"
	case e.Side == Issuer && e.By == Issuer:
		by, fix = " by another issuer", "Run only one issuer"
	}
	return fmt.Sprintf(text, by, e.Waited, fix)
}

// stateLock is the combined lock of L2 🔶19 (§6.2): an exclusive kernel lock on one shared file, then an
// owner file that names the side and the running kernel, for the two sides that may not share a kernel.
type stateLock struct {
	dir      string // shared/
	side     Side
	limit    time.Duration
	boot     string        // this kernel's boot ID, "" where nothing may be concluded from it
	nameless time.Duration // an owner file that names no side is a leftover after this long
	step     func() error  // tests: called after each step; an error stops there, as a crash would

	kernel *os.File // held while the lock is
}

func newLock(state string, side Side, limit time.Duration) *stateLock {
	return &stateLock{dir: filepath.Join(state, SharedDir), side: side, limit: limit, boot: bootID(), nameless: namelessLimit}
}

// errCrash marks a stop made by the step hook: nothing may be cleaned up after it.
var errCrash = errors.New("stopped by the step hook")

func (l *stateLock) at() error {
	if l.step == nil {
		return nil
	}
	if err := l.step(); err != nil {
		return fmt.Errorf("%w: %w", errCrash, err)
	}
	return nil
}

func (l *stateLock) path(name string) string { return filepath.Join(l.dir, name) }
func (l *stateLock) text() string            { return string(l.side) + " " + l.boot }

// ensureShared is step 1: only the host side creates the directory, and neither side changes one that
// exists.
func (l *stateLock) ensureShared() error {
	info, err := os.Stat(l.dir) //nolint:gosec // G703: the state directory's own lock files
	switch {
	case err == nil && !info.IsDir():
		return fmt.Errorf("%s is not a directory", l.dir)
	case err == nil:
		return nil
	case !errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("inspecting %s: %w", l.dir, err)
	case l.side == Issuer:
		return fmt.Errorf("no %s: run hostctl init first", l.dir)
	}
	return EnsureDir(l.dir)
}

// acquire waits up to the limit for the lock. When it gives up it has changed nothing except possibly
// creating shared/ and an empty .lock.
func (l *stateLock) acquire(ctx context.Context) error {
	if err := l.ensureShared(); err != nil {
		return err
	}
	deadline := time.Now().Add(l.limit)
	f, err := l.takeKernel(ctx, deadline)
	if err != nil {
		return err
	}
	if err := l.takeOwner(ctx, deadline); err != nil {
		return errors.Join(err, dropKernelLock(f), f.Close())
	}
	l.kernel = f
	return nil
}

// release removes the owner file, then frees the kernel lock.
func (l *stateLock) release() error {
	f := l.kernel
	if f == nil {
		return errors.New("the lock is not held")
	}
	l.kernel = nil
	err := retrySharing(func() error { return os.Remove(l.path(ownerFile)) }) //nolint:gosec // G703: the state directory's own lock files
	if err != nil {
		err = fmt.Errorf("removing %s/%s: %w", SharedDir, ownerFile, err)
	}
	return errors.Join(err, dropKernelLock(f), f.Close())
}

// pause sleeps one poll, or returns why there is no other try: ctx ended, or the limit passed.
func (l *stateLock) pause(ctx context.Context, deadline time.Time) error {
	if !time.Now().Before(deadline) {
		return l.gaveUp()
	}
	select {
	case <-ctx.Done():
		return fmt.Errorf("waiting for the identity state's lock: %w", ctx.Err())
	case <-time.After(lockPoll):
		return nil
	}
}

// gaveUp names the holder from the owner file as it is now.
func (l *stateLock) gaveUp() error {
	by := Side("")
	if content, err := l.readOwner(); err == nil {
		by = sideOf(content)
	}
	return &LockedError{By: by, Side: l.side, Waited: l.limit}
}

func (l *stateLock) readOwner() (string, error) {
	b, err := os.ReadFile(l.path(ownerFile)) //nolint:gosec // G703: the state directory's own lock files
	return string(b), err
}

// sideOf is the side that an owner file's text names: exactly host or issuer up to the first space.
func sideOf(content string) Side {
	name, _, _ := strings.Cut(content, " ")
	if s := Side(name); s == Host || s == Issuer {
		return s
	}
	return ""
}

// takeKernel is step 2: the exclusive kernel lock on .lock.
func (l *stateLock) takeKernel(ctx context.Context, deadline time.Time) (*os.File, error) {
	for {
		f, err := l.openKernelFile()
		if err == nil {
			var got bool
			if got, err = tryKernelLock(f); got {
				if err := l.at(); err != nil {
					return nil, errors.Join(err, dropKernelLock(f), f.Close())
				}
				return f, nil
			}
			_ = f.Close()
		}
		if err != nil && (errors.Is(err, errCrash) || !sharingError(err) && !errors.Is(err, fs.ErrNotExist)) {
			return nil, fmt.Errorf("opening %s/%s: %w", SharedDir, kernelFile, err)
		}
		if perr := l.pause(ctx, deadline); perr != nil {
			if err != nil { // never opened, so nobody is known to hold it: this error does not end by itself
				return nil, fmt.Errorf("opening %s/%s: %w", SharedDir, kernelFile, err)
			}
			return nil, perr
		}
	}
}

// openKernelFile opens .lock, creating it when missing. As root in another user's directory it is never
// created directly, and as root it always ends up with its directory's owner.
func (l *stateLock) openKernelFile() (*os.File, error) {
	path := l.path(kernelFile)
	flags := os.O_RDWR | os.O_CREATE | openNoFollow
	if l.foreign() {
		flags = os.O_RDWR | openNoFollow
		if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) { //nolint:gosec // G703: the state directory's own lock files
			if err := l.createOwned(kernelFile, ""); err != nil && !errors.Is(err, fs.ErrExist) {
				return nil, err
			}
		}
	}
	f, err := os.OpenFile(path, flags, SecretMode) //nolint:gosec // G304: the lock file of the state directory
	if err != nil {
		return nil, err
	}
	if err := handOver(f, l.dir); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// foreign says whether this process is root and shared/ belongs to another user, who could not use a
// file that root creates there (§6.2 *Root*).
func (l *stateLock) foreign() bool {
	if !isRoot() {
		return false
	}
	info, err := os.Stat(l.dir) //nolint:gosec // G703: the state directory's own lock files
	if err != nil {
		return false
	}
	uid, _ := fileOwner(info)
	return uid != 0
}

// createOwned makes shared/<name> visible only once it is complete and belongs to the directory's owner:
// a temp file, then a hard link to the final name, which is as exclusive as O_EXCL. A crash at any
// point leaves no file under the final name, or a whole one.
func (l *stateLock) createOwned(name, content string) error {
	f, err := os.CreateTemp(l.dir, "."+name+".tmp-*") // mode 0600
	if err != nil {
		return err
	}
	tmp := f.Name()
	steps := []func() error{
		func() error { return nil }, // created
		func() error { _, err := f.WriteString(content); return err },
		func() error { return f.Chmod(SecretMode) },
		func() error { return handOver(f, l.dir) },
		func() error { return errors.Join(f.Sync(), f.Close()) },
		func() error {
			err := os.Link(tmp, l.path(name))
			if noHardLinks(err) { // not wrapped: EPERM would otherwise count as a sharing error
				return fmt.Errorf("%s is on a file system without hard links, which hostctl needs when root changes another user's state: %v", l.dir, err)
			}
			return err
		},
		func() error { return os.Remove(tmp) },
	}
	for _, do := range steps {
		if err := do(); err != nil {
			_ = f.Close() // a no-op error once closed
			_ = os.Remove(tmp)
			return err
		}
		if err := l.at(); err != nil {
			_ = f.Close()
			return err
		}
	}
	return nil
}

// takeOwner is steps 3 to 5; the caller holds the kernel lock.
func (l *stateLock) takeOwner(ctx context.Context, deadline time.Time) error {
	var unnamed string // the text of an owner file that names no side
	var since time.Time
	for {
		content, err := l.readOwner()
		switch {
		case err != nil || sideOf(content) != "": // "unchanged for 5 s" starts again
			since = time.Time{}
		case since.IsZero() || content != unnamed:
			unnamed, since = content, time.Now()
		}
		if err == nil && l.leftover(content, since) {
			rerr := os.Remove(l.path(ownerFile)) //nolint:gosec // G703: the state directory's own lock files
			if rerr != nil && !errors.Is(rerr, fs.ErrNotExist) && !sharingError(rerr) {
				return fmt.Errorf("clearing %s/%s: %w", SharedDir, ownerFile, rerr)
			}
			if rerr == nil {
				since = time.Time{}
				if err := l.at(); err != nil {
					return err
				}
			}
		}
		held, err := l.claim()
		if err != nil {
			return err
		}
		if held {
			return nil
		}
		if err := l.pause(ctx, deadline); err != nil {
			return err
		}
	}
}

// leftover says whether an owner file with this text was left by a crash (§6.2's table). The caller holds
// the kernel lock, so a file naming its own side, or the other side on this same kernel, has no living
// holder. since is when a text that names no side was first seen.
func (l *stateLock) leftover(content string, since time.Time) bool {
	switch sideOf(content) {
	case "":
		return time.Since(since) >= l.nameless
	case l.side:
		return true
	}
	_, boot, _ := strings.Cut(content, " ")
	return l.boot != "" && boot == l.boot
}

// claim creates the owner file and reads it back: the lock is held only when the file holds exactly this
// side's text. held=false with no error means not yet.
func (l *stateLock) claim() (held bool, err error) {
	path := l.path(ownerFile)
	created := false
	if l.foreign() {
		err = l.createOwned(ownerFile, l.text())
	} else {
		var f *os.File
		f, err = os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, SecretMode) //nolint:gosec // G304: the owner file of the state directory
		if err == nil {
			created = true
			_, werr := f.WriteString(l.text())
			err = errors.Join(werr, f.Close())
		}
	}
	switch {
	case errors.Is(err, errCrash):
		return false, err
	case errors.Is(err, fs.ErrExist):
		return false, nil
	case errors.Is(err, fs.ErrNotExist) || sharingError(err): // Docker Desktop: the other side deleted it at that moment
		if !created {
			return false, nil
		}
	case err != nil:
		if created { // a half-written file of this side: clear it now rather than leave it to the next run
			err = errors.Join(err, os.Remove(path)) //nolint:gosec // G703: the state directory's own lock files
		}
		return false, fmt.Errorf("claiming %s/%s: %w", SharedDir, ownerFile, err)
	}
	var content string
	rerr := retrySharing(func() (err error) {
		content, err = l.readOwner()
		return err
	})
	if rerr != nil || content != l.text() {
		return false, nil
	}
	return true, l.at()
}
