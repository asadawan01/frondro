//go:build !windows

package main

import (
	"os"
	"syscall"
	"testing"
)

// ownerOf is the user that path belongs to.
func ownerOf(t *testing.T, path string) int {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s has no owner", path)
	}
	return int(st.Uid)
}
