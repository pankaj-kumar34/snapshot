// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC © Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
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
	dst := objectPath(s.dir, hash)
	if _, err := os.Stat(dst); err == nil {
		return hash, nil // dedup
	}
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

// readObject loads and decompresses a loose object, returning its payload.
func (s *Store) readObject(hash string) ([]byte, error) {
	data, err := os.ReadFile(objectPath(s.dir, hash))
	if err != nil {
		return nil, err
	}
	out, err := decompress(data)
	if err != nil {
		return nil, err
	}
	// Strip the "<kind> <size>\0" header (stored full git framing).
	i := bytesIndexByte(out, 0)
	if i < 0 {
		return nil, fmt.Errorf("snapshot: corrupt object %s", hash)
	}
	return out[i+1:], nil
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
}

// syncDir fsyncs a directory so renames/creates within it are durable.
func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
