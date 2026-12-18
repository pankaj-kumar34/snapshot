// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC © Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"runtime"
	//nolint:gosec // SHA-1 is mandated by the Git object format; not used for security.
	"crypto/sha1"
	"encoding/hex"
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

// altObjectPath resolves hash inside an alternate objects dir, which is
// already the "objects" root (e.g. .git/objects) — no extra "objects" segment.
func altObjectPath(altDir, hash string) string {
	return filepath.Join(altDir, hash[:2], hash[2:])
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
	if s.objectExists(hash) {
		return hash, nil // dedup: already in store or an alternate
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
	framed := make([]byte, 0, len(data)+gitHeaderMaxLen)
	framed = append(framed, fmt.Sprintf("%s %d", kind, len(data))...)
	framed = append(framed, 0)
	framed = append(framed, data...)
	if err := compressTo(tmp, framed, s.dur); err != nil {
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
// Lookup order: loose in the store, then packfiles, then registered
// alternates (e.g. the repository's .git/objects).
func (s *Store) readObject(hash string) ([]byte, error) {
	// loose first
	if data, err := os.ReadFile(objectPath(s.dir, hash)); err == nil {
		return stripObjectHeader(data, hash)
	}
	// then packfiles (payload arrives already decompressed and git-framed)
	if packed, perr := s.readFromPack(hash); perr == nil {
		return stripObjectHeader(packed, hash)
	}
	// then alternates (compressed loose format)
	for _, alt := range s.altDirs {
		if altData, aerr := os.ReadFile(altObjectPath(alt, hash)); aerr == nil {
			return stripObjectHeader(altData, hash)
		}
	}
	return nil, os.ErrNotExist
}

// stripObjectHeader decompresses (if needed) and removes the
// "<kind> <size>\0" framing, returning the raw payload.
func stripObjectHeader(data []byte, hash string) ([]byte, error) {
	// packed reads pass through decompressed framed bytes; loose/alt are zlib.
	out := data
	if len(out) > 0 && out[0] == 0x78 { // zlib magic
		dec, err := decompress(out)
		if err != nil {
			return nil, err
		}
		out = dec
	}
	i := bytesIndexByte(out, 0)
	if i < 0 {
		return nil, fmt.Errorf("snapshot: corrupt object %s", hash)
	}
	return out[i+1:], nil
}

// objectExists reports whether an object is present in the store (loose or
// packed) or any registered alternate.
func (s *Store) objectExists(hash string) bool {
	if _, err := os.Stat(objectPath(s.dir, hash)); err == nil {
		return true
	}
	if s.inPack(hash) {
		return true
	}
	for _, alt := range s.altDirs {
		if _, err := os.Stat(altObjectPath(alt, hash)); err == nil {
			return true
		}
	}
	return false
}

// readFromPack looks up hash in all known packfiles.
func (s *Store) readFromPack(hash string) ([]byte, error) {
	packs, err := s.packReaders()
	if err != nil {
		return nil, err
	}
	for _, p := range packs {
		if payload, err := p.readObject(hash); err == nil {
			return payload, nil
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

// bytesIndexByte returns the index of c in b, or -1; avoids string
// conversion allocations the mirror linter flags.
func bytesIndexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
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
