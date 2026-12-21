//go:build darwin || freebsd || netbsd || openbsd || dragonfly

package snapshot

import (
	"io/fs"
	"syscall"
)

// fileIdentity returns a file's inode change time (ctime, Unix nanoseconds) and
// inode number from the platform stat. ctime is part of the stat-cache identity
// because it advances on every write and on every utimes/Chtimes call, so an
// edit that preserves size and mtime is still seen as a change. The path is
// unused here: os.FileInfo already carries both values on Unix.
func fileIdentity(_ string, info fs.FileInfo) (ctime int64, ino uint64) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0
	}
	return st.Ctimespec.Nano(), st.Ino
}
