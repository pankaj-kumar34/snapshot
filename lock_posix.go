//go:build !windows

package snapshot

import (
	"errors"
	"os"
	"syscall"
)

// flock wraps a file lock on .snapshot/lock for cross-process safety.
type flock struct {
	f *os.File
}

func acquireFlock(path string, nonBlocking bool) (*flock, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, filePerm)
	if err != nil {
		return nil, err
	}
	how := syscall.LOCK_EX
	if nonBlocking {
		how |= syscall.LOCK_NB
	}
	if err := syscall.Flock(int(f.Fd()), how); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errors.New("snapshot: store lock held by another process")
		}
		return nil, err
	}
	return &flock{f: f}, nil
}

func (l *flock) release() error {
	if l == nil || l.f == nil {
		return nil
	}
	//nolint:errcheck // unlock failure is meaningless when we close the fd next
	_ = syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	return l.f.Close()
}
