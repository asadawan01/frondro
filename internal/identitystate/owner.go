package identitystate

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"runtime"
)

// nobody is the user of the images' containers, and the issuer's where the host names no better one.
const nobody = 65532

// IssuerUser is the one rule for the user the issuer's container runs as (spec L2-M5-B11 D15): the owner of
// the files it shares with hostctl. That is hostctl's own user; for root, the owner that shared/ has, or
// 65532 while that is root too, so the container never runs as root; and 65532 on Windows, where Docker
// Desktop's share has no owners.
func IssuerUser(state string) (uid, gid int) {
	if runtime.GOOS == "windows" {
		return nobody, nobody
	}
	if !isRoot() {
		return os.Getuid(), os.Getgid()
	}
	if info, err := os.Stat(Path(state, SharedDir)); err == nil {
		if uid, gid = fileOwner(info); uid > 0 {
			return uid, gid
		}
	}
	return nobody, nobody
}

// HandToIssuer gives what the issuer mounts to its user, as root only: shared/, issuer/, nats/ and registry/
// with everything in them, and of operator/ the one file agent-signer.nk. What does not exist yet is
// skipped, and no link is followed. A file written later gets its directory's owner by itself.
func (s *Session) HandToIssuer(uid, gid int) error {
	if err := s.held(); err != nil || !isRoot() {
		return err
	}
	give := func(rel string) error {
		err := os.Lchown(Path(s.state, rel), uid, gid)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("giving %s to the issuer's user: %w", rel, err)
		}
		return nil
	}
	for _, dir := range []string{SharedDir, IssuerDir, NATSDir, RegistryDir} {
		root, err := os.OpenRoot(Path(s.state, dir)) // confines the walk, should its owner plant a link meanwhile
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("giving %s to the issuer's user: %w", dir, err)
		}
		err = fs.WalkDir(root.FS(), ".", func(p string, _ fs.DirEntry, err error) error {
			if err == nil && p != "." {
				err = root.Lchown(p, uid, gid)
			}
			return err
		})
		if err = errors.Join(err, root.Close()); err != nil {
			return fmt.Errorf("giving %s to the issuer's user: %w", dir, err)
		}
		if err := give(dir); err != nil {
			return err
		}
	}
	return give(OperatorDir + "/" + signerSeedFile)
}
