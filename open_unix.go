//go:build !windows

package snapshot

import (
	"os"
	"syscall"
)

// openNoFollow opens a regular file without following a trailing symlink.
func openNoFollow(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
}
