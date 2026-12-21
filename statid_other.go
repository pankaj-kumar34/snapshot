//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !windows

package snapshot

import "io/fs"

// fileIdentity is unavailable on this platform, so the stat-cache identity
// falls back to size, mode and mtime plus the racy-timestamp rule. The returned
// zeros are stable for both the cached entry and the fresh scan, so they
// compare equal and neither forces a re-hash.
func fileIdentity(_ string, _ fs.FileInfo) (ctime int64, ino uint64) {
	return 0, 0
}
