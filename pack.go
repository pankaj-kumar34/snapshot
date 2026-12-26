package snapshot

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha1" //nolint:gosec // SHA-1 mandated by the git packfile format
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// PackThreshold is the loose-object count that triggers packing.
const PackThreshold = 512

// packMaxBytes bounds one pack's in-memory size; remaining loose objects are
// left for the next Pack call. It also keeps offsets within the 32-bit idx
// offset table.
const packMaxBytes = 256 << 20

// packHeader is the git packfile magic.
const packHeader = "PACK"

// packObject types (git encoding; note delta types 6/7 are unsupported here).
const (
	packObjCommit = 1
	packObjTree   = 2
	packObjBlob   = 3
)

// packedObj is one object's placement in a packfile.
type packedObj struct {
	hash   string
	kind   packObjType
	offset uint64
	crc    uint32
}

// PackResult summarizes one Pack run.
type PackResult struct {
	PackFile      string // .pack path
	IdxFile       string // .idx path
	ObjectsPacked int
	BytesPacked   int64
}

// Pack consolidates loose objects into a single git-compatible packfile
// (with .idx index) and removes the packed loose objects. Objects written
// afterwards remain loose until the next Pack. The pack is written
// atomically (temp + rename) and its trailer is the SHA-1 of the content,
// making it verifiable with `git verify-pack`.
func (s *Store) Pack(ctx context.Context) (*PackResult, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	s.maint.Lock()
	defer s.maint.Unlock()
	loose, err := s.listLooseObjects(ctx)
	if err != nil {
		return nil, err
	}
	if len(loose) < PackThreshold {
		return &PackResult{}, nil
	}
	res, loose, err := s.writePack(loose)
	if err != nil {
		return nil, err
	}
	// Make the new pack visible to readers before any loose object goes away,
	// so a concurrent read never sees neither copy. Close superseded pack FDs.
	s.mu.Lock()
	oldPacks := s.packs
	s.packs = nil
	s.mu.Unlock()
	for _, p := range oldPacks {
		p.close()
	}
	// remove now-packed loose objects
	for _, hash := range loose {
		if err := os.Remove(objectPath(s.dir, hash)); err != nil && !os.IsNotExist(err) {
			return res, err
		}
	}
	s.prunEmptyFanout()
	return res, nil
}

// listLooseObjects returns all loose object hashes, sorted (deterministic
// pack ordering).
func (s *Store) listLooseObjects(ctx context.Context) ([]string, error) {
	objRoot := filepath.Join(s.dir, "objects")
	var out []string
	err := filepath.WalkDir(objRoot, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		if strings.HasPrefix(d.Name(), ".tmp") {
			return nil
		}
		parent := filepath.Base(filepath.Dir(path))
		hash := parent + d.Name()
		if len(hash) == sha1HexLen {
			out = append(out, hash)
		}
		return nil
	})
	sort.Strings(out)
	return out, err
}

// writePack writes pack-<sha>.pack and pack-<sha>.idx atomically from loose objects.
// It packs a prefix of hashes (bounded by packMaxBytes) and returns the hashes
// that were actually packed.
func (s *Store) writePack(hashes []string) (*PackResult, []string, error) {
	return s.writePackFromObjs(hashes, func(hash string) (packObjType, []byte, error) {
		data, err := os.ReadFile(objectPath(s.dir, hash))
		if err != nil {
			return 0, nil, fmt.Errorf("snapshot: pack read %s: %w", hash, err)
		}
		kind, payload, err := parseLooseObject(data)
		if err != nil {
			return 0, nil, fmt.Errorf("snapshot: pack parse %s: %w", hash, err)
		}
		return kind, payload, nil
	})
}

// writePackFromObjs builds and writes a packfile + v2 idx from hashes using
// readObj to fetch each object's type and raw payload.
func (s *Store) writePackFromObjs(
	hashes []string, readObj func(hash string) (packObjType, []byte, error),
) (*PackResult, []string, error) {
	var objs []packedObj
	var buf bytes.Buffer
	const headerLen = 12
	var header [headerLen]byte
	buf.Write(header[:]) // placeholder; filled in after packing

	for _, hash := range hashes {
		if buf.Len()-headerLen >= packMaxBytes {
			break
		}
		kind, payload, err := readObj(hash)
		if err != nil {
			return nil, nil, err
		}
		offset := uint64(buf.Len()) //nolint:gosec // bounded by packMaxBytes
		if err := writePackedObject(&buf, kind, payload); err != nil {
			return nil, nil, err
		}
		crc := crc32.ChecksumIEEE(buf.Bytes()[offset:])
		objs = append(objs, packedObj{hash: hash, kind: kind, offset: offset, crc: crc})
	}
	packed := hashes[:len(objs)]

	// header: "PACK" + version 2 + count
	copy(header[0:4], packHeader)
	binary.BigEndian.PutUint32(header[4:8], 2)
	binary.BigEndian.PutUint32(header[8:12], uint32(len(objs))) //nolint:gosec // count bounded
	copy(buf.Bytes()[:headerLen], header[:])

	// trailer: SHA-1 of everything above
	sum := sha1.Sum(buf.Bytes()) //nolint:gosec // git pack trailer is SHA-1 by spec
	buf.Write(sum[:])

	packName := "pack-" + encodeHex(sum[:])
	packPath := filepath.Join(s.dir, "objects", "pack", packName+".pack")
	idxPath := filepath.Join(s.dir, "objects", "pack", packName+".idx")
	if err := os.MkdirAll(filepath.Dir(packPath), dirPerm); err != nil {
		return nil, nil, err
	}
	if err := atomicWriteFile(packPath, buf.Bytes(), true); err != nil {
		return nil, nil, err
	}

	// index: sorted by hash, fanout table + entries + trailer
	idx, err := buildPackIdx(objs, sum)
	if err != nil {
		return nil, nil, err
	}
	if err := atomicWriteFile(idxPath, idx, true); err != nil {
		return nil, nil, err
	}
	// The pack and idx must be durable before their originals go away.
	if s.dur != DurabilityFast {
		if err := syncDir(filepath.Dir(packPath)); err != nil {
			return nil, nil, err
		}
	}
	return &PackResult{
		PackFile:      packPath,
		IdxFile:       idxPath,
		ObjectsPacked: len(objs),
		BytesPacked:   int64(buf.Len()),
	}, packed, nil
}

// packObjType mirrors git pack object type codes.
type packObjType byte

// parseLooseObject decompresses a loose object file and returns its type
// code and payload (header stripped).
func parseLooseObject(raw []byte) (packObjType, []byte, error) {
	payload, err := decompress(raw)
	if err != nil {
		return 0, nil, err
	}
	before, after, ok := bytes.Cut(payload, []byte{0})
	if !ok {
		return 0, nil, errors.New("no header")
	}
	header := string(before)
	var kind packObjType
	switch {
	case strings.HasPrefix(header, "blob "):
		kind = packObjBlob
	case strings.HasPrefix(header, "tree "):
		kind = packObjTree
	case strings.HasPrefix(header, "commit "):
		kind = packObjCommit
	default:
		return 0, nil, fmt.Errorf("unknown object kind %q", header)
	}
	return kind, after, nil
}

// writePackedObject emits the type/size varint header + zlib payload.
func writePackedObject(buf *bytes.Buffer, kind packObjType, payload []byte) error {
	size := uint64(len(payload))
	// first byte: MSB continuation, bits 6-4 type, bits 3-0 size low nibble
	b := byte(kind<<packHeaderShift) | byte(size&packSizeLowMask)
	size >>= 4
	if size > 0 {
		b |= 0x80
	}
	if err := buf.WriteByte(b); err != nil {
		return err
	}
	for size > 0 {
		nb := byte(size & packSizeContMask)
		size >>= packSizeShift
		if size > 0 {
			nb |= 0x80
		}
		if err := buf.WriteByte(nb); err != nil {
			return err
		}
	}
	var zw *zlib.Writer
	if v := zlibWriterPool.Get(); v != nil {
		if w, ok := v.(*zlib.Writer); ok && w != nil {
			zw = w
			zw.Reset(buf)
		}
	}
	if zw == nil {
		var err error
		zw, err = zlib.NewWriterLevel(buf, zlib.BestSpeed)
		if err != nil {
			return err
		}
	}
	if _, err := zw.Write(payload); err != nil {
		zw.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	zw.Reset(io.Discard)
	zlibWriterPool.Put(zw)
	return nil
}

// buildPackIdx constructs the v2 pack index: magic, fanout, sorted sha1s,
// crc32s, offsets, pack checksum, idx checksum.
func buildPackIdx(objs []packedObj, packSum [sha1RawLen]byte) ([]byte, error) {
	// sort by hash
	sort.Slice(objs, func(i, j int) bool { return objs[i].hash < objs[j].hash })

	var idx bytes.Buffer
	idx.WriteString("\xfftOc") // magic
	var version [4]byte        // v2, big-endian
	binary.BigEndian.PutUint32(version[:], 2)
	idx.Write(version[:])
	fanout := make([]uint32, packIdxFanoutCount)
	for _, o := range objs {
		fanout[hexNibble(o.hash[0])<<4|hexNibble(o.hash[1])]++
	}
	total := uint32(0)
	for i := range fanout {
		total += fanout[i]
		fanout[i] = total
	}
	if err := writeUint32s(&idx, fanout); err != nil {
		return nil, err
	}
	for _, o := range objs {
		raw, err := decodeHex(o.hash)
		if err != nil {
			return nil, err
		}
		idx.Write(raw)
	}
	// crc32 of each object's byte range in the pack (computed before sorting)
	crcs := make([]uint32, len(objs))
	for i, o := range objs {
		crcs[i] = o.crc
	}
	if err := writeUint32s(&idx, crcs); err != nil {
		return nil, err
	}
	offsets := make([]uint32, len(objs))
	for i, o := range objs {
		offsets[i] = uint32(o.offset) //nolint:gosec // pack size bounded by memory
	}
	if err := writeUint32s(&idx, offsets); err != nil {
		return nil, err
	}
	idx.Write(packSum[:])
	idxSum := sha1.Sum(idx.Bytes()) //nolint:gosec // idx trailer is SHA-1 by spec
	idx.Write(idxSum[:])
	return idx.Bytes(), nil
}

// prunEmptyFanout removes now-empty two-hex fanout directories.
func (s *Store) prunEmptyFanout() {
	objRoot := filepath.Join(s.dir, "objects")
	entries, err := os.ReadDir(objRoot)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() && len(e.Name()) == 2 {
			_ = os.Remove(filepath.Join(objRoot, e.Name())) // only if empty
		}
	}
}

// hexNibble converts a hex digit character to its 4-bit value.
func hexNibble(c byte) byte {
	switch {
	case c >= '0' && c <= '9':
		return c - '0'
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10
	default:
		return 0
	}
}

// writeUint32s appends values big-endian, checking the writer's error.
func writeUint32s(w *bytes.Buffer, vals []uint32) error {
	for _, v := range vals {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		if _, err := w.Write(b[:]); err != nil {
			return err
		}
	}
	return nil
}
