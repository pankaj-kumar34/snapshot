//go:build windows

package snapshot

import "os"

// openNoFollow opens path for reading on Windows.
func openNoFollow(path string) (*os.File, error) {
	return os.Open(path)
}
