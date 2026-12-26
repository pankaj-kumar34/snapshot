package snapshot

import (
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// packReader serves object reads from a packfile via its .idx using ReadAt so
// packfiles are not pinned in memory and concurrent reads do not serialize on
// decompression.
type packReader struct {
	packPath string
	idxPath  string

	mu       sync.Mutex
	offsets  map[string]uint64 // hash -> offset in pack
	packFile *os.File          // lazily opened for ReadAt
	packSize int64
}

// loadPackReaders discovers pack-*.idx files under the store and returns
// readers sorted oldest-first (deterministic lookup order).
func loadPackReaders(storeDir string) ([]*packReader, error) {
	return loadPackReadersInDir(filepath.Join(storeDir, "objects", "pack"))
}

// loadPackReadersInDir discovers pack-*.idx files directly in packDir.
func loadPackReadersInDir(packDir string) ([]*packReader, error) {
	idxFiles, err := filepath.Glob(filepath.Join(packDir, "pack-*.idx"))
	if err != nil {
		return nil, err
	}
	sort.Strings(idxFiles)
	var readers []*packReader
	for _, idx := range idxFiles {
		r, err := openPackReader(strings.TrimSuffix(idx, ".idx")+".pack", idx)
		if err != nil {
			continue // unreadable pack: skip; loose copies may still exist
		}
		readers = append(readers, r)
	}
	return readers, nil
}

// openPackReader parses a v2 .idx into a hash->offset map.
func openPackReader(packPath, idxPath string) (*packReader, error) {
	raw, err := os.ReadFile(idxPath)
	if err != nil {
		return nil, err
	}
	if len(raw) < 8+256*4+1 || string(raw[:4]) != "\xfftOc" {
		return nil, fmt.Errorf("snapshot: bad pack idx %s", idxPath)
	}
	version := binary.BigEndian.Uint32(raw[4:8])
	if version != 2 {
		return nil, fmt.Errorf("snapshot: unsupported pack idx version %d", version)
	}
	off := 8
	const fanoutBytes = packIdxFanoutCount * 4
	fanout := raw[off : off+fanoutBytes]
	off += fanoutBytes
	count := binary.BigEndian.Uint32(fanout[(packIdxFanoutCount-1)*4:])
	const crcEntrySize = 4
	const entrySize = sha1RawLen + crcEntrySize + crcEntrySize
	need := uint64(off) + uint64(count)*entrySize
	if need > uint64(len(raw)) {
		return nil, fmt.Errorf("snapshot: truncated pack idx %s", idxPath)
	}
	shaTab := raw[off : off+int(count)*sha1RawLen]
	off += int(count) * sha1RawLen
	// skip crc table
	off += int(count) * crcEntrySize
	offTab := raw[off : off+int(count)*crcEntrySize]

	r := &packReader{packPath: packPath, idxPath: idxPath, offsets: make(map[string]uint64, count)}
	for i := range count {
		hash := encodeHex(shaTab[i*sha1RawLen : (i+1)*sha1RawLen])
		r.offsets[hash] = uint64(binary.BigEndian.Uint32(offTab[i*4:]))
	}
	return r, nil
}

// openFile lazily opens the backing .pack file for ReadAt access.
func (r *packReader) openFile() (*os.File, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.packFile != nil {
		return r.packFile, r.packSize, nil
	}
	f, err := os.Open(r.packPath)
	if err != nil {
		return nil, 0, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	r.packFile = f
	r.packSize = fi.Size()
	return f, r.packSize, nil
}

// close releases the backing .pack file descriptor if open.
func (r *packReader) close() {
	r.mu.Lock()
	f := r.packFile
	r.packFile = nil
	r.mu.Unlock()
	if f != nil {
		_ = f.Close()
	}
}

// readObject loads one framed object payload from the pack via ReadAt.
func (r *packReader) readObject(hash string) ([]byte, error) {
	offset, ok := r.offsets[hash]
	if !ok {
		return nil, os.ErrNotExist
	}
	f, size, err := r.openFile()
	if err != nil {
		return nil, err
	}
	kind, payload, err := readPackedEntry(f, size, int64(offset)) //nolint:gosec // idx-validated offset
	if err != nil {
		return nil, err
	}
	kindName, err := packKindName(kind)
	if err != nil {
		return nil, err
	}
	return append(fmt.Appendf(nil, "%s %d\x00", kindName, len(payload)), payload...), nil
}

func packKindName(kind packObjType) (string, error) {
	switch kind {
	case packObjBlob:
		return "blob", nil
	case packObjTree:
		return "tree", nil
	case packObjCommit:
		return "commit", nil
	default:
		return "", fmt.Errorf("snapshot: unsupported pack object type %d", kind)
	}
}

// readPackedEntry decodes a non-delta packed object at off.
func readPackedEntry(ra io.ReaderAt, packSize, off int64) (packObjType, []byte, error) {
	kind, size, dataOff, err := readPackEntryHeader(ra, packSize, off)
	if err != nil {
		return 0, nil, err
	}
	switch kind {
	case packObjCommit, packObjTree, packObjBlob:
		payload, err := inflateExact(ra, packSize, dataOff, size)
		return kind, payload, err
	default:
		return 0, nil, fmt.Errorf("snapshot: unsupported pack object type %d", kind)
	}
}

func readPackEntryHeader(
	ra io.ReaderAt, packSize, off int64,
) (kind packObjType, size uint64, dataOff int64, err error) {
	if off < 0 || off >= packSize {
		return 0, 0, 0, errors.New("snapshot: pack offset out of range")
	}
	var hdr [16]byte
	avail := min(int64(len(hdr)), packSize-off)
	n, rerr := ra.ReadAt(hdr[:avail], off)
	if n == 0 && rerr != nil {
		return 0, 0, 0, errors.New("snapshot: truncated pack header")
	}
	b := hdr[0]
	kind = packObjType((b >> packHeaderShift) & packTypeMask)
	size = uint64(b & packSizeLowMask)
	shift := uint(packHeaderShift)
	pos := 1
	const maxPackSizeShift = 64
	for b&packSizeContHigh != 0 {
		if pos >= n {
			return 0, 0, 0, errors.New("snapshot: truncated pack header")
		}
		if shift >= maxPackSizeShift {
			return 0, 0, 0, errors.New("snapshot: pack entry size overflow")
		}
		b = hdr[pos]
		pos++
		size |= uint64(b&packSizeContMask) << shift
		shift += packSizeShift
	}
	return kind, size, off + int64(pos), nil
}

func inflateExact(ra io.ReaderAt, packSize, dataOff int64, size uint64) ([]byte, error) {
	if dataOff < 0 || dataOff > packSize {
		return nil, errors.New("snapshot: pack data offset out of range")
	}
	sr := io.NewSectionReader(ra, dataOff, packSize-dataOff)
	zr, err := zlib.NewReader(sr)
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	const maxPrealloc = 1 << 20 // cap initial prealloc for untrusted varint sizes
	payload := make([]byte, 0, min(size, maxPrealloc))
	tmp := make([]byte, packReadChunk)
	for uint64(len(payload)) < size {
		rem := size - uint64(len(payload))
		toRead := min(uint64(len(tmp)), rem)
		n, rerr := zr.Read(tmp[:toRead])
		payload = append(payload, tmp[:n]...)
		if rerr != nil {
			if uint64(len(payload)) < size {
				return nil, fmt.Errorf("snapshot: pack payload short read: %w", rerr)
			}
			break
		}
	}
	var extra [1]byte
	if n, rerr := zr.Read(extra[:]); n > 0 || (rerr != nil && !errors.Is(rerr, io.EOF)) {
		return nil, errors.New("snapshot: pack payload exceeds declared size")
	}
	return payload, nil
}
