//go:build windows

package security

import "io/fs"

// The owner rule is root's, and Windows has no root.
func fileOwner(fs.FileInfo) (uid, gid int) { return -1, -1 }
