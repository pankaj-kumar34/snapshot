package snapshot

import (
	"bytes"
	"runtime"

	//nolint:gosec // SHA-1 is mandated by the Git object format; not used for security.
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// objectKind identifies a Git object type.
type objectKind string

const (
	kindBlob   objectKind = "blob"
	kindTree   objectKind = "tree"
	kindCommit objectKind = "commit"
)

// modeSymlink is the git tree mode for symlink entries.
const modeSymlink = "120000"

func objectPath(dir, hash string) string {
	return filepath.Join(dir, "objects", hash[:2], hash[2:])
}

func gitHash(kind objectKind, data []byte) (string, error) {
	//nolint:gosec // Git object IDs are SHA-1 by specification.
	h := sha1.New()
	fmt.Fprintf(h, "%s %d\x00", kind, len(data))
	if _, err := h.Write(data); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// writeObject stores data as a loose Git object if not already present.
// Returns the object hash. Content is compressed with zlib.
func (s *Store) writeObject(kind objectKind, data []byte) (string, error) {
	hash, err := gitHash(kind, data)
	if err != nil {
		return "", err
	}
	return s.writeObjectWithHash(kind, data, hash)
}

// writeObjectWithHash stores data as a loose Git object using a precomputed
// hash, avoiding a second SHA-1 pass on the caller's hot path.
func (s *Store) writeObjectWithHash(kind objectKind, data []byte, hash string) (string, error) {
	if len(hash) < 2 {
		return "", fmt.Errorf("snapshot: invalid object hash %q", hash)
	}
	if s.objectExists(hash) {
		return hash, nil // dedup: already in store
	}
	dst := objectPath(s.dir, hash)
	if err := os.MkdirAll(filepath.Dir(dst), dirPerm); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-*")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	// Store the full git-framed object: "<kind> <size>\0" + payload.
	// This keeps .snapshot directly readable by git plumbing (cat-file).
	header := fmt.Appendf(nil, "%s %d\x00", kind, len(data))
	if err := compressFramedTo(tmp, header, data, s.dur); err != nil {
		tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		if os.IsExist(err) { // lost race; fine
			return hash, nil
		}
		return "", err
	}
	if s.dur == DurabilityAlways {
		if err := syncDir(filepath.Dir(dst)); err != nil {
			return "", err
		}
	}
	return hash, nil
}

// readObject loads and decompresses an object, returning its payload.
// Lookup order: loose in the store, then packfiles.
func (s *Store) readObject(hash string) ([]byte, error) {
	raw, compressed, err := s.readRawObject(hash)
	if err != nil {
		return nil, err
	}
	return stripObjectHeader(raw, compressed, hash)
}

// readFramed returns the decompressed, git-framed ("<kind> <size>\0" + payload)
// bytes of an object from wherever it lives (loose or packed).
func (s *Store) readFramed(hash string) ([]byte, error) {
	raw, compressed, err := s.readRawObject(hash)
	if err != nil {
		return nil, err
	}
	if compressed {
		return decompress(raw)
	}
	return raw, nil
}

// readRawObject finds an object: loose first, then packfiles.
// Loose data is zlib-compressed; packed data arrives inflated.
func (s *Store) readRawObject(hash string) (data []byte, compressed bool, err error) {
	if len(hash) < 2 {
		return nil, false, os.ErrNotExist
	}
	data, err = os.ReadFile(objectPath(s.dir, hash))
	if err == nil {
		return data, true, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, false, err
	}
	packed, perr := s.readFromPack(hash)
	if perr == nil {
		return packed, false, nil
	}
	return nil, false, perr
}

// stripObjectHeader decompresses (if compressed) and removes the
// "<kind> <size>\0" framing, returning the raw payload.
func stripObjectHeader(data []byte, compressed bool, hash string) ([]byte, error) {
	out := data
	if compressed {
		dec, err := decompress(out)
		if err != nil {
			return nil, err
		}
		out = dec
	}
	i := bytes.IndexByte(out, 0)
	if i < 0 {
		return nil, fmt.Errorf("snapshot: corrupt object %s", hash)
	}
	return out[i+1:], nil
}

// objectExists reports whether an object is present in the store (loose or packed).
func (s *Store) objectExists(hash string) bool {
	if len(hash) < 2 {
		return false
	}
	if _, err := os.Stat(objectPath(s.dir, hash)); err == nil {
		return true
	}
	return s.inPack(hash)
}

// readFromPack looks up hash in all known packfiles.
func (s *Store) readFromPack(hash string) ([]byte, error) {
	packs, err := s.packReaders()
	if err != nil {
		return nil, err
	}
	for _, p := range packs {
		payload, err := p.readObject(hash)
		if err == nil {
			return payload, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	return nil, os.ErrNotExist
}

// inPack reports whether hash is present in any packfile.
func (s *Store) inPack(hash string) bool {
	packs, err := s.packReaders()
	if err != nil {
		return false
	}
	for _, p := range packs {
		if _, ok := p.offsets[hash]; ok {
			return true
		}
	}
	return false
}

// packReaders lazily discovers packfiles, refreshing after Pack runs.
func (s *Store) packReaders() ([]*packReader, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.packs != nil {
		return s.packs, nil
	}
	packs, err := loadPackReaders(s.dir)
	if err != nil {
		return nil, err
	}
	s.packs = packs
	return packs, nil
}

// atomicWriteFile writes data via temp file + rename. When fsync is true, the
// temp file is fsynced before the rename publishes it.
func atomicWriteFile(path string, data []byte, fsync bool) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if fsync {
		if err := tmp.Sync(); err != nil {
			tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func compressTo(f *os.File, data []byte, dur Durability) error {
	zw, err := newZlibWriter(f, dur)
	if err != nil {
		return err
	}
	if _, err := zw.Write(data); err != nil {
		zw.Close()
		return err
	}
	return zw.Close()
}

func compressFramedTo(f *os.File, header, data []byte, dur Durability) error {
	zw, err := newZlibWriter(f, dur)
	if err != nil {
		return err
	}
	if _, err := zw.Write(header); err != nil {
		zw.Close()
		return err
	}
	if _, err := zw.Write(data); err != nil {
		zw.Close()
		return err
	}
	return zw.Close()
}

func decompress(data []byte) ([]byte, error) {
	return newZlibReader(data)
}

// streamWriter serializes snapshot writes per stream.
type streamWriter struct {
	name    string
	mu      sync.Mutex
	drained bool

	// In-memory stat cache, valid only while the stream head still equals
	// cacheHead (guarded by mu). Avoids re-parsing the on-disk cache on
	// every snapshot.
	cache     *statCache
	cacheHead string

	// Directory path -> tree hash from the last snapshot, valid while the head
	// equals treesHead; lets unchanged subtrees be reused.
	trees     map[string]string
	treesHead string

	// Cached compiled .gitignore matchers (guarded by mu): ign for Snapshot,
	// rootIgns (keyed by folderID) for SnapshotRoots.
	ign      *cachedIgnore
	rootIgns map[string]*cachedIgnore
}

// syncDir fsyncs a directory so renames/creates within it are durable.
// Windows cannot open or fsync a directory handle (access denied), and NTFS
// journals metadata, so this is a no-op there.
func syncDir(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
