// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC © Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// packReader serves object reads from a packfile via its .idx.
type packReader struct {
	packPath string
	idxPath  string

	mu        sync.Mutex
	offsets   map[string]uint64 // hash -> offset in pack
	packBytes []byte            // whole packfile loaded lazily (packs are bounded)
}

// loadPackReaders discovers pack-*.idx files under the store and returns
// readers sorted oldest-first (deterministic lookup order).
func loadPackReaders(storeDir string) ([]*packReader, error) {
	packDir := filepath.Join(storeDir, "objects", "pack")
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
	shaTab := raw[off : off+int(count)*sha1RawLen]
	off += int(count) * sha1RawLen
	// skip crc table
	const crcEntrySize = 4
	off += int(count) * crcEntrySize
	offTab := raw[off : off+int(count)*crcEntrySize]

	r := &packReader{packPath: packPath, idxPath: idxPath, offsets: make(map[string]uint64, count)}
	for i := range count {
		hash := encodeHex(shaTab[i*sha1RawLen : (i+1)*sha1RawLen])
		r.offsets[hash] = uint64(binary.BigEndian.Uint32(offTab[i*4:]))
	}
	return r, nil
}

// readObject loads one object payload (header stripped) from the pack.
func (r *packReader) readObject(hash string) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.packBytes == nil {
		data, err := os.ReadFile(r.packPath)
		if err != nil {
			return nil, err
		}
		r.packBytes = data
	}
	offset, ok := r.offsets[hash]
	if !ok {
		return nil, os.ErrNotExist
	}
	return readPackedObjectAt(r.packBytes, int64(offset)) //nolint:gosec // idx-validated offset
}

// readPackedObjectAt decodes type/size varint then inflates the payload.
func readPackedObjectAt(pack []byte, off int64) ([]byte, error) {
	if off < 0 || off >= int64(len(pack)) {
		return nil, errors.New("snapshot: pack offset out of range")
	}
	b := pack[off]
	kind := packObjType((b >> packHeaderShift) & packTypeMask)
	size := uint64(b & packSizeLowMask)
	shift := uint(packHeaderShift)
	pos := off + 1
	for b&packSizeContHigh != 0 {
		if pos >= int64(len(pack)) {
			return nil, errors.New("snapshot: truncated pack header")
		}
		b = pack[pos]
		pos++
		size |= uint64(b&packSizeContMask) << shift
		shift += 7
	}
	_ = kind // kind is encoded in the loose framing we reconstruct below
	zr, err := zlib.NewReader(bytes.NewReader(pack[pos:]))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	payload := make([]byte, 0, size)
	// read exactly `size` bytes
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
	// Reconstruct the loose-style framed payload so callers can parse the
	// "<kind> <size>\0" header uniformly with loose reads.
	var kindName string
	switch kind {
	case packObjBlob:
		kindName = "blob"
	case packObjTree:
		kindName = "tree"
	case packObjCommit:
		kindName = "commit"
	default:
		return nil, fmt.Errorf("snapshot: unsupported pack object type %d", kind)
	}
	framed := append([]byte(fmt.Sprintf("%s %d\x00", kindName, size)), payload...)
	return framed, nil
}
