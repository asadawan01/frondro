//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package security

import (
	"io/fs"
	"syscall"
)

func fileOwner(info fs.FileInfo) (uid, gid int) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return -1, -1 // chown leaves both as they are
	}
	return int(st.Uid), int(st.Gid)
}
