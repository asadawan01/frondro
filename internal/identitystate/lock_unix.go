//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package identitystate

import (
	"errors"
	"io/fs"
	"os"
	"strings"
	"syscall"
)

// openNoFollow keeps an open of a lock file from following a link planted in a directory that another
// user owns.
const openNoFollow = syscall.O_NOFOLLOW

// tryKernelLock takes the exclusive kernel lock on f without waiting. The kernel frees it when the
// process ends.
func tryKernelLock(f *os.File) (bool, error) {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) //nolint:gosec // G115: a file descriptor fits an int
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EINTR) {
		return false, nil
	}
	return err == nil, err
}

func dropKernelLock(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN) //nolint:gosec // G115: as above
}

// bootID names the running kernel, and is empty where it has no /proc, as on macOS: a container there
// never shares its kernel, so nothing may be concluded from it (D11).
func bootID() string {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// sharingError is a refusal that ends by itself while another process, or the other side of a shared
// directory, has the file open.
func sharingError(err error) bool {
	return errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EBUSY)
}

func crossDevice(err error) bool { return errors.Is(err, syscall.EXDEV) }

func noHardLinks(err error) bool {
	return errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP)
}

func fileOwner(info fs.FileInfo) (uid, gid int) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return -1, -1 // chown leaves both as they are
	}
	return int(st.Uid), int(st.Gid)
}
