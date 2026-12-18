//go:build windows

package snapshot

import (
	"errors"
	"os"
	"syscall"
	"unsafe"
)

var (
	modkernel32    = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx = modkernel32.NewProc("LockFileEx")
)

const (
	lockfileExclusiveLock   = 0x2
	lockfileFailImmediately = 0x1 // LOCKFILE_FAIL_IMMEDIATELY
)

// lockRange exclusively locks the whole file. nonBlocking adds
// LOCKFILE_FAIL_IMMEDIATELY (TryLock semantics).
func lockRange(f *os.File, nonBlocking bool) error {
	flags := uintptr(lockfileExclusiveLock)
	if nonBlocking {
		flags |= lockfileFailImmediately
	}
	h := f.Fd()
	var ol syscall.Overlapped
	r1, _, errNo := procLockFileEx.Call(
		h,
		flags,
		0,          // reserved
		0xFFFFFFFF, // bytes low
		0x7FFFFFFF, // bytes high
		uintptr(unsafe.Pointer(&ol)),
	)
	if r1 == 0 {
		if nonBlocking {
			return errors.New("snapshot: store lock held by another process")
		}
		return errors.New("snapshot: lock failed: " + errNo.Error())
	}
	return nil
}
