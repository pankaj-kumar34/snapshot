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
		r, err := openPackReader(trimSuffix(idx, ".idx")+".pack", idx)
		if err != nil {
			continue // unreadable pack: skip; loose copies may still exist
		}
		readers = append(readers, r)
	}
	return readers, nil
}

func trimSuffix(s, suf string) string {
	if len(s) >= len(suf) && s[len(s)-len(suf):] == suf {
		return s[:len(s)-len(suf)]
	}
	return s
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

const (
	packObjOfsDelta packObjType = 6
	packObjRefDelta packObjType = 7
	maxDeltaDepth               = 64
	deltaCopyFlag               = 0x80
	deltaDefaultSz              = 0x10000
	deltaCopySizeSh             = 4
	bitsPerByte                 = 8
)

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
	lookup := func(h string) (uint64, bool) {
		o, exists := r.offsets[h]
		return o, exists
	}
	kind, payload, err := readPackedEntry(f, size, int64(offset), lookup, 0) //nolint:gosec // idx-validated offset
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

// readPackedEntry decodes a packed object at off, resolving OFS_DELTA and
// REF_DELTA chains recursively up to maxDeltaDepth.
func readPackedEntry(
	ra io.ReaderAt, packSize, off int64, lookup func(string) (uint64, bool), depth int,
) (packObjType, []byte, error) {
	if depth > maxDeltaDepth {
		return 0, nil, errors.New("snapshot: pack delta depth exceeded")
	}
	kind, size, dataOff, err := readPackEntryHeader(ra, packSize, off)
	if err != nil {
		return 0, nil, err
	}
	switch kind {
	case packObjCommit, packObjTree, packObjBlob:
		payload, err := inflateExact(ra, packSize, dataOff, size)
		return kind, payload, err
	case packObjOfsDelta:
		return readOfsDelta(ra, packSize, off, dataOff, size, lookup, depth)
	case packObjRefDelta:
		return readRefDelta(ra, packSize, dataOff, size, lookup, depth)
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
	for b&packSizeContHigh != 0 {
		if pos >= n {
			return 0, 0, 0, errors.New("snapshot: truncated pack header")
		}
		b = hdr[pos]
		pos++
		size |= uint64(b&packSizeContMask) << shift
		shift += packSizeShift
	}
	return kind, size, off + int64(pos), nil
}

func readOfsDelta(
	ra io.ReaderAt, packSize, entryOff, dataOff int64, deltaSize uint64,
	lookup func(string) (uint64, bool), depth int,
) (packObjType, []byte, error) {
	var buf [16]byte
	avail := min(int64(len(buf)), packSize-dataOff)
	n, err := ra.ReadAt(buf[:avail], dataOff)
	if n == 0 && err != nil {
		return 0, nil, errors.New("snapshot: truncated ofs-delta offset")
	}
	b := buf[0]
	relOff := uint64(b & packSizeContMask)
	pos := 1
	for b&packSizeContHigh != 0 {
		if pos >= n {
			return 0, nil, errors.New("snapshot: truncated ofs-delta offset")
		}
		b = buf[pos]
		pos++
		relOff = ((relOff + 1) << packSizeShift) | uint64(b&packSizeContMask)
	}
	baseOff := entryOff - int64(relOff)
	if baseOff < 0 || baseOff >= entryOff {
		return 0, nil, errors.New("snapshot: ofs-delta base offset out of range")
	}
	baseKind, base, err := readPackedEntry(ra, packSize, baseOff, lookup, depth+1)
	if err != nil {
		return 0, nil, err
	}
	delta, err := inflateExact(ra, packSize, dataOff+int64(pos), deltaSize)
	if err != nil {
		return 0, nil, err
	}
	out, err := applyGitDelta(base, delta)
	return baseKind, out, err
}

func readRefDelta(
	ra io.ReaderAt, packSize, dataOff int64, deltaSize uint64,
	lookup func(string) (uint64, bool), depth int,
) (packObjType, []byte, error) {
	var raw [sha1RawLen]byte
	if dataOff+sha1RawLen > packSize {
		return 0, nil, errors.New("snapshot: truncated ref-delta base hash")
	}
	if _, err := ra.ReadAt(raw[:], dataOff); err != nil {
		return 0, nil, err
	}
	baseOff, ok := lookup(encodeHex(raw[:]))
	if !ok {
		return 0, nil, errors.New("snapshot: ref-delta base not found in pack")
	}
	baseKind, base, err := readPackedEntry(ra, packSize, int64(baseOff), lookup, depth+1) //nolint:gosec // idx offset
	if err != nil {
		return 0, nil, err
	}
	delta, err := inflateExact(ra, packSize, dataOff+sha1RawLen, deltaSize)
	if err != nil {
		return 0, nil, err
	}
	out, err := applyGitDelta(base, delta)
	return baseKind, out, err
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
		n, err := zr.Read(tmp)
		payload = append(payload, tmp[:n]...)
		if err != nil {
			if uint64(len(payload)) < size {
				return nil, fmt.Errorf("snapshot: pack payload short read: %w", err)
			}
			break
		}
	}
	return payload, nil
}

// applyGitDelta applies a Git pack delta buffer to base.
func applyGitDelta(base, delta []byte) ([]byte, error) {
	srcSize, pos, err := readDeltaVarint(delta, 0)
	if err != nil || srcSize != uint64(len(base)) {
		return nil, errors.New("snapshot: delta base size mismatch")
	}
	dstSize, pos, err := readDeltaVarint(delta, pos)
	if err != nil {
		return nil, errors.New("snapshot: invalid delta target size")
	}
	const maxPrealloc = 1 << 20
	out := make([]byte, 0, min(dstSize, maxPrealloc))
	for pos < len(delta) {
		cmd := delta[pos]
		pos++
		if cmd&deltaCopyFlag != 0 {
			var chunk []byte
			chunk, pos, err = applyDeltaCopy(base, delta, pos, cmd)
			if err != nil {
				return nil, err
			}
			out = append(out, chunk...)
			continue
		}
		if cmd == 0 {
			return nil, errors.New("snapshot: reserved delta opcode 0")
		}
		if pos+int(cmd) > len(delta) {
			return nil, errors.New("snapshot: delta insert out of range")
		}
		out = append(out, delta[pos:pos+int(cmd)]...)
		pos += int(cmd)
	}
	if uint64(len(out)) != dstSize {
		return nil, errors.New("snapshot: delta output size mismatch")
	}
	return out, nil
}

func applyDeltaCopy(base, delta []byte, pos int, cmd byte) (chunk []byte, nextPos int, err error) {
	var copyOff, copySize uint64
	for i := range 4 {
		if cmd&(1<<i) != 0 {
			if pos >= len(delta) {
				return nil, pos, errors.New("snapshot: truncated delta copy offset")
			}
			copyOff |= uint64(delta[pos]) << (i * bitsPerByte)
			pos++
		}
	}
	for i := range 3 {
		if cmd&(1<<(i+deltaCopySizeSh)) != 0 {
			if pos >= len(delta) {
				return nil, pos, errors.New("snapshot: truncated delta copy size")
			}
			copySize |= uint64(delta[pos]) << (i * bitsPerByte)
			pos++
		}
	}
	if copySize == 0 {
		copySize = deltaDefaultSz
	}
	if copyOff+copySize > uint64(len(base)) || copyOff+copySize < copyOff {
		return nil, pos, errors.New("snapshot: delta copy out of range")
	}
	return base[copyOff : copyOff+copySize], pos, nil
}

func readDeltaVarint(b []byte, pos int) (val uint64, nextPos int, err error) {
	var shift uint
	for {
		if pos >= len(b) {
			return 0, pos, errors.New("snapshot: truncated delta varint")
		}
		c := b[pos]
		pos++
		val |= uint64(c&packSizeContMask) << shift
		if c&packSizeContHigh == 0 {
			return val, pos, nil
		}
		shift += packSizeShift
	}
}
