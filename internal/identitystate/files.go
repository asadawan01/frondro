// Package identitystate is the NATS identity state of one install: the operator's keys and account
// JWTs, the hosts' identities, the revocations and the server include, with the one lock every change
// is made under (spec L2-M5-I07; L2_SCOPE.md §3.4.4). hostctl uses it, and so does the issuer service
// (spec L2-M5-B11), which mounts shared/, nats/ and registry/ writable, issuer/ read-only, and of operator/
// the one file agent-signer.nk. It never mounts a directory that holds operator.nk, nor creds/: what it
// needs of a bundle host is the public copy in shared/bundled/.
//
// Only Begin returns a Session, and only a Session changes the state, so a change without the lock
// does not compile (D19). The package never imports packages/logging, prints, reads an environment
// variable or runs a command: its caller reports what a method returns or hands to a report function.
// It uses github.com/nats-io/jwt/v2 and nkeys, as do hostctl, the issuer's server, tests, and
// apps/agent/internal/security, which makes a host's own key and never signs an identity.
package identitystate

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"
)

// The state directory's layout (§6.1). operator/ holds the operator's, the accounts' and the agent signing
// seeds and is never mounted as a directory; agent-signer.nk alone reaches the issuer. shared/ holds no
// seed, ever, and is made for the issuer to mount, as is IssuerDir, which holds the issuer's own seeds.
const (
	OperatorDir = "operator"
	SharedDir   = "shared"
	CredsDir    = "creds"
	NATSDir     = "nats"
	RegistryDir = "registry"

	// AppRel is the account JWT, which holds the revocations. An unmoved state has it at oldAppRel.
	AppRel      = SharedDir + "/" + appJWTFile
	IncludeRel  = NATSDir + "/operator.conf"
	RegistryRel = RegistryDir + "/persistence.json"

	oldAppRel      = OperatorDir + "/" + appJWTFile
	rotatingDir    = SharedDir + "/rotating"
	oldRotatingDir = OperatorDir + "/rotating"
	enrolledDir    = SharedDir + "/enrolled"
	bundledDir     = SharedDir + "/bundled"

	// AgentPrefix opens the file name of every host identity: agent-<host_id>.
	AgentPrefix = "agent-"
	credsExt    = ".creds"
	tokenExt    = ".jwt"
	nextExt     = ".next"
)

// Modes, re-asserted on every init (D-88).
const (
	DirMode      fs.FileMode = 0o700
	OpenDirMode  fs.FileMode = 0o755 // registry/ only: it holds no secret and the backend container reads it
	SecretMode   fs.FileMode = 0o600
	PublicMode   fs.FileMode = 0o644
	sharingRetry             = 2 * time.Second
	sharingPause             = 5 * time.Millisecond
)

// tempFile matches what a killed WriteAtomic leaves: `.<name>.tmp-<digits>`.
var tempFile = regexp.MustCompile(`^\..+\.tmp-[0-9]+$`)

// Path is the state-relative rel, written with /, below state.
func Path(state, rel string) string { return filepath.Join(state, filepath.FromSlash(rel)) }

// CredsRel is the .creds of a host whose key central holds.
func CredsRel(hostID string) string { return CredsDir + "/" + AgentPrefix + hostID + credsExt }

// RotationRel is the record of a pending rotation: the previous identity's user JWT, never its seed.
func RotationRel(hostID string) string { return rotatingDir + "/" + AgentPrefix + hostID + tokenExt }

// EnrolledRel is the public record of a host that holds its own key: its user JWT (D14).
func EnrolledRel(hostID string) string { return enrolledDir + "/" + AgentPrefix + hostID + tokenExt }

// retrySharing repeats f while it fails with a sharing error, for up to 2 s: another process, or the
// other side of Docker Desktop's share, has the file open at that moment (D12).
func retrySharing(f func() error) error {
	deadline := time.Now().Add(sharingRetry)
	for {
		err := f()
		if err == nil || !sharingError(err) || !time.Now().Before(deadline) {
			return err
		}
		time.Sleep(sharingPause)
	}
}

// ReadFile reads path when it exists; a non-regular entry is never followed. rel names it in errors.
func ReadFile(path, rel string) (data []byte, ok bool, err error) {
	var info fs.FileInfo
	err = retrySharing(func() (err error) {
		info, err = os.Lstat(path)
		return err
	})
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, false, nil
	case err != nil:
		return nil, false, fmt.Errorf("inspecting %s: %w", rel, err)
	case !info.Mode().IsRegular():
		return nil, false, fmt.Errorf("%s is not a regular file; hostctl neither follows nor replaces it", rel)
	}
	err = retrySharing(func() (err error) {
		data, err = os.ReadFile(path) //nolint:gosec // G304: a file of the state directory, Lstat-checked regular
		return err
	})
	switch {
	case errors.Is(err, fs.ErrNotExist): // moved or deleted since the Lstat, beside a running change
		return nil, false, nil
	case err != nil:
		return nil, false, fmt.Errorf("reading %s: %w", rel, err)
	}
	return data, true, nil
}

// WriteAtomic writes dir/name through a temp file in dir (never os.TempDir) that is flushed and
// renamed into place, so an existing file's mode is never inherited and no partial file is ever left
// under the final name, a power cut included (D12). As root the file gets dir's owner before it is
// visible (D15). The temp file is removed on any error. The identity state is written only through a
// Session; this plain form is for the directories outside it (pki/, upgrade/ and bundles/, D16).
func WriteAtomic(dir, name string, data []byte, mode fs.FileMode) (err error) {
	f, err := os.CreateTemp(dir, "."+name+".tmp-*")
	if err != nil {
		return fmt.Errorf("creating a temp file for %s: %w", name, err)
	}
	tmp := f.Name()
	defer func() {
		if err != nil {
			_ = f.Close() // a no-op error once closed
			_ = os.Remove(tmp)
		}
	}()
	if _, err = f.Write(data); err != nil {
		return fmt.Errorf("writing %s: %w", name, err)
	}
	if err = f.Chmod(mode); err != nil {
		return fmt.Errorf("setting the mode of %s: %w", name, err)
	}
	if err = handOver(f, dir); err != nil {
		return fmt.Errorf("setting the owner of %s: %w", name, err)
	}
	if err = f.Sync(); err != nil {
		return fmt.Errorf("flushing %s: %w", name, err)
	}
	if err = f.Close(); err != nil {
		return fmt.Errorf("closing %s: %w", name, err)
	}
	if err = retrySharing(func() error { return os.Rename(tmp, filepath.Join(dir, name)) }); err != nil {
		return fmt.Errorf("renaming %s into place: %w", name, err)
	}
	if serr := syncDir(dir); serr != nil { // the rename landed: tmp is gone, and only its durability is in doubt
		return fmt.Errorf("flushing the directory of %s: %w", name, serr)
	}
	return nil
}

// syncDir flushes a directory entry; Windows cannot flush a directory handle.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir) //nolint:gosec // G304: a directory of the state directory
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// EnsureDir creates path (and any missing parent) and re-asserts DirMode on it, which MkdirAll alone
// does not do for an existing directory.
func EnsureDir(path string) error { return EnsureDirMode(path, DirMode) }

// EnsureDirMode is EnsureDir with an explicit mode.
func EnsureDirMode(path string, mode fs.FileMode) error {
	if err := os.MkdirAll(path, mode); err != nil { //nolint:gosec // G703: the operator's own state directory
		return fmt.Errorf("creating %s: %w", path, err)
	}
	if err := os.Chmod(path, mode); err != nil { //nolint:gosec // G703: as above
		return fmt.Errorf("setting the mode of %s: %w", path, err)
	}
	return nil
}

// chmodIfExists re-asserts mode on path when it exists (D-88).
func chmodIfExists(path string, mode fs.FileMode) error {
	if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err := os.Chmod(path, mode); err != nil {
		return fmt.Errorf("setting the mode of %s: %w", path, err)
	}
	return nil
}

// List is dir's entry names in order, dot-files (temp files and the lock) skipped; a missing dir is
// empty.
func List(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("listing %s: %w", dir, err)
	}
	var names []string
	for _, e := range entries {
		if !strings.HasPrefix(e.Name(), ".") {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

// isRoot says whether the owner rules apply: as root a new file would otherwise belong to root in a
// directory that another user has to read (D15). Never on Windows.
func isRoot() bool { return os.Geteuid() == 0 }

// handOver gives the open file f the owner of dir, as root only.
func handOver(f *os.File, dir string) error {
	if !isRoot() {
		return nil
	}
	info, err := os.Stat(dir) //nolint:gosec // G703: a directory of the state directory
	if err != nil {
		return err
	}
	return f.Chown(fileOwner(info))
}

// handOverPath gives path, never what a link there points to, the owner of dir, as root only.
func handOverPath(path, dir string) error {
	if !isRoot() {
		return nil
	}
	info, err := os.Stat(dir)
	if err != nil {
		return err
	}
	uid, gid := fileOwner(info)
	return os.Lchown(path, uid, gid)
}

// cleanTemp deletes the temp files that killed writes left in dirs (§6.2 step 6). The caller holds the
// lock, so no live write owns one.
func cleanTemp(state string, dirs ...string) error {
	for _, rel := range dirs {
		dir := Path(state, rel)
		entries, err := os.ReadDir(dir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("listing %s: %w", rel, err)
		}
		for _, e := range entries {
			if !e.Type().IsRegular() || !tempFile.MatchString(e.Name()) {
				continue
			}
			err := retrySharing(func() error { return os.Remove(filepath.Join(dir, e.Name())) })
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("deleting the leftover %s/%s: %w", rel, e.Name(), err)
			}
		}
	}
	return nil
}

// unionSorted is the sorted names of all lists, each once.
func unionSorted(lists ...[]string) []string {
	return slices.Compact(slices.Sorted(slices.Values(slices.Concat(lists...))))
}
