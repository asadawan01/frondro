//go:build windows

package identitystate

import (
	"errors"
	"io/fs"
	"os"

	"golang.org/x/sys/windows"
)

const openNoFollow = 0

// tryKernelLock takes the exclusive lock on f's first byte without waiting. Windows frees it when the
// process ends, but only "depending upon available system resources", so it is also freed explicitly.
func tryKernelLock(f *os.File) (bool, error) {
	err := windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0, new(windows.Overlapped))
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_IO_PENDING) {
		return false, nil
	}
	return err == nil, err
}

func dropKernelLock(f *os.File) error {
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, new(windows.Overlapped))
}

// bootID is empty: Windows never shares its kernel with a container (D11).
func bootID() string { return "" }

// sharingError is a refusal that ends by itself once the other process closes the file. Go opens files
// without sharing deletion, so a reader makes the other side's rename fail this way.
func sharingError(err error) bool {
	return errors.Is(err, windows.ERROR_ACCESS_DENIED) || errors.Is(err, windows.ERROR_SHARING_VIOLATION) ||
		errors.Is(err, windows.ERROR_LOCK_VIOLATION)
}

func crossDevice(err error) bool { return errors.Is(err, windows.ERROR_NOT_SAME_DEVICE) }

// The owner rules are root's, and Windows has no root.
func noHardLinks(error) bool { return false }

func fileOwner(fs.FileInfo) (uid, gid int) { return -1, -1 }
