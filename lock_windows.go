//go:build windows

package snapshot

import (
	"os"
)

// flock wraps a byte-range lock on .snapshot/lock for cross-process safety.
// Windows uses LockFileEx via os-level locking; simplified here to an
// exclusive open-with-share-flag approach documented in the README.
type flock struct {
	f *os.File
}

func acquireFlock(path string, nonBlocking bool) (*flock, error) {
	// Windows: os.OpenFile with O_EXCL semantics is not a persistent lock;
	// use golang.org/x/sys/windows LockFileEx. For now, use a lock file with
	// create-exclusive semantics as the portable approximation.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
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
	return l.f.Close()
}
