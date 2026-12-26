//go:build windows

package snapshot

import (
	"os"
)

// flock wraps a byte-range lock on .snapshot/lock using LockFileEx for
// cross-process safety.
type flock struct {
	f *os.File
}

func acquireFlock(path string, nonBlocking bool) (*flock, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, filePerm)
	if err != nil {
		return nil, err
	}
	if err := lockRange(f, nonBlocking); err != nil {
		f.Close()
		return nil, err
	}
	return &flock{f: f}, nil
}

func (l *flock) release() error {
	if l == nil || l.f == nil {
		return nil
	}
	//nolint:errcheck // unlock failure is superseded by closing the handle next
	_ = unlockRange(l.f)
	return l.f.Close()
}
