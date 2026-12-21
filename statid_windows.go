//go:build windows

package snapshot

import (
	"io/fs"
	"os"
	"unsafe"
)

// fileBasicInfo mirrors FILE_BASIC_INFO (winnt.h), so a single
// GetFileInformationByHandleEx call yields the change time.
type fileBasicInfo struct {
	CreationTime   int64
	LastAccessTime int64
	LastWriteTime  int64
	ChangeTime     int64
	FileAttributes uint32
	_              uint32 // pad to the C struct's size (40 bytes)
}

const (
	// fileBasicInfoClass is the FILE_INFORMATION_CLASS value FileBasicInfo.
	fileBasicInfoClass = 0
	// filetimeUnixEpochDiff is the number of 100ns ticks between the Windows
	// epoch (1601-01-01 UTC) and the Unix epoch (1970-01-01 UTC).
	filetimeUnixEpochDiff = 116_444_736_000_000_000
	// nanoPerTick converts a 100ns tick to nanoseconds.
	nanoPerTick = 100
)

// procGetFileInfoEx resolves GetFileInformationByHandleEx lazily. modkernel32
// is declared in lock_windows_impl.go.
var procGetFileInfoEx = modkernel32.NewProc("GetFileInformationByHandleEx")

// fileIdentity returns the file's change time (ctime, Unix nanoseconds) and an
// inode stand-in. Windows' os.FileInfo carries no change time, so an open
// handle is required — the only platform where reading the identity opens the
// file. ino is always 0: the file index would need a second call with a
// differently-aligned struct, and the change time already catches both a
// rewritten file and one replaced by a rename.
//
// Returns (0, 0) when the identity cannot be read, which drops the cache back
// to size+mode+mtime for that entry.
func fileIdentity(path string, info fs.FileInfo) (ctime int64, ino uint64) {
	if info.Mode()&fs.ModeSymlink != 0 {
		return 0, 0 // symlink entries are always re-read via Readlink
	}
	f, err := os.Open(path)
	if err != nil {
		return 0, 0
	}
	defer f.Close()

	var bi fileBasicInfo
	r1, _, _ := procGetFileInfoEx.Call(
		f.Fd(),
		uintptr(fileBasicInfoClass),
		uintptr(unsafe.Pointer(&bi)),
		uintptr(unsafe.Sizeof(bi)),
	)
	if r1 == 0 {
		return 0, 0
	}
	return filetimeToUnixNano(bi.ChangeTime), 0
}

// filetimeToUnixNano converts a Windows FILETIME (100ns ticks since
// 1601-01-01 UTC) to Unix nanoseconds.
func filetimeToUnixNano(ft int64) int64 {
	return (ft - filetimeUnixEpochDiff) * nanoPerTick
}
