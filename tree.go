package snapshot

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Entry is one file in a tree snapshot.
type Entry struct {
	Path string // slash-separated path relative to the stream root
	Mode string // "100644" or "100755"
	Hash string // blob hash
	Size int64
	// MTime is the file modification time in nanoseconds (0 = unknown).
	// Used by the stat-cache to skip unchanged files.
	MTime int64 `json:",omitempty"`
	// CTime is the inode change time in nanoseconds (0 = platform cannot
	// report it). Every write and every utimes call advances it, so a content
	// edit that preserves size and mtime is still detected.
	CTime int64 `json:",omitempty"`
	// Ino is the inode number (0 = unknown). It catches a file replaced by a
	// rename or recreated with a backdated mtime.
	Ino uint64 `json:",omitempty"`

	// Content is populated in-memory during Snapshot for changed files only;
	// never serialized to the stat-cache.
	Content []byte `json:"-"`
}

// TreeEntry is one element of a serialized Git tree object.
type treeEntry struct {
	Mode string // "100644", "100755", or "40000" for dirs
	Name string
	Hash string
}

// writeTreeReusing builds nested tree objects from an entry list, writes them
// into the store and returns the root tree hash, with optional subtree reuse. known maps a
// directory path ("" for the root, "a/b/" otherwise) to the tree hash it had
// in the previous snapshot; any directory not in dirty and present in known is
// reused without serializing or hashing. known is updated in place with the
// hash of every directory visited so it can seed the next snapshot.
func (s *Store) writeTreeReusing(entries []Entry, known map[string]string, dirty map[string]struct{}) (string, error) {
	entries = append([]Entry(nil), entries...)
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	return s.writeTree(0, entries, known, dirty)
}

// dirtyDirs returns every directory ("" root, "a/", "a/b/") that contains at
// least one of the changed paths.
func dirtyDirs(changed map[string]struct{}) map[string]struct{} {
	out := map[string]struct{}{"": {}}
	for p := range changed {
		for i := 0; i < len(p); i++ {
			if p[i] == '/' {
				out[p[:i+1]] = struct{}{}
			}
		}
	}
	return out
}

// writeTree serializes the entries (sorted by path, all sharing the same
// directory prefix of length depth) in a single pass: entries that belong to
// the same subdirectory are contiguous, so each is handed to one recursive call.
func (s *Store) writeTree(
	depth int, entries []Entry, known map[string]string, dirty map[string]struct{},
) (string, error) {
	dir := ""
	if len(entries) > 0 {
		dir = entries[0].Path[:depth]
	}
	if known != nil {
		if h, ok := known[dir]; ok {
			if _, isDirty := dirty[dir]; !isDirty {
				return h, nil
			}
		}
	}
	var children []treeEntry
	for i := 0; i < len(entries); {
		rel := entries[i].Path[depth:]
		before, _, ok := strings.Cut(rel, "/")
		if !ok {
			children = append(children, treeEntry{Mode: entries[i].Mode, Name: rel, Hash: entries[i].Hash})
			i++
			continue
		}
		j := i + 1
		for j < len(entries) && strings.HasPrefix(entries[j].Path[depth:], before+"/") {
			j++
		}
		sub, err := s.writeTree(depth+len(before)+1, entries[i:j], known, dirty)
		if err != nil {
			return "", err
		}
		children = append(children, treeEntry{Mode: "40000", Name: before, Hash: sub})
		i = j
	}

	// Sort git-style: trees get "/" appended for ordering.
	sort.Slice(children, func(i, j int) bool {
		a, b := children[i], children[j]
		an, bn := a.Name, b.Name
		if a.Mode == "40000" {
			an += "/"
		}
		if b.Mode == "40000" {
			bn += "/"
		}
		return an < bn
	})

	var buf bytes2
	for _, c := range children {
		buf.b = append(buf.b, c.Mode...)
		buf.b = append(buf.b, ' ')
		buf.b = append(buf.b, c.Name...)
		buf.b = append(buf.b, 0)
		buf.rawHash(c.Hash)
	}
	h, err := s.writeObject(kindTree, buf.Bytes())
	if err == nil && known != nil {
		known[dir] = h
	}
	return h, err
}

// bytes2 is a minimal byte buffer used during tree serialization.
type bytes2 struct{ b []byte }

func (x *bytes2) Bytes() []byte { return x.b }

func (x *bytes2) rawHash(hex string) {
	h, err := decodeHex(hex)
	if err != nil {
		panic(err) // unreachable: hashes come from gitHash
	}
	x.b = append(x.b, h...)
}

// decodeHex decodes a 40-char hex string into 20 raw bytes.
func decodeHex(s string) ([]byte, error) {
	if len(s) != sha1HexLen {
		return nil, fmt.Errorf("snapshot: bad hash length %d", len(s))
	}
	out := make([]byte, sha1RawLen)
	for i := range 20 {
		hi, err1 := hexVal(s[2*i])
		lo, err2 := hexVal(s[2*i+1])
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("snapshot: bad hash hex %q", s)
		}
		out[i] = hi<<hexNibbleShift | lo
	}
	return out, nil
}

func hexVal(c byte) (byte, error) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', nil
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, nil
	default:
		return 0, fmt.Errorf("snapshot: invalid hex digit %q", string(rune(c)))
	}
}

// readTreeRecursive walks a tree object and returns all file entries.
func (s *Store) readTreeRecursive(hash string) ([]Entry, error) {
	return s.readTree(hash, "", false)
}

// readTreeWithSizes is readTreeRecursive but also fills Entry.Size, which
// requires reading every blob; use only when sizes are needed.
func (s *Store) readTreeWithSizes(hash string) ([]Entry, error) {
	return s.readTree(hash, "", true)
}

func (s *Store) readTree(hash, prefix string, withSize bool) ([]Entry, error) {
	data, err := s.readObject(hash)
	if err != nil {
		return nil, fmt.Errorf("snapshot: read tree %s: %w", hash, err)
	}
	var out []Entry
	for len(data) > 0 {
		sp := indexByte(data, ' ')
		if sp < 0 {
			return nil, fmt.Errorf("snapshot: corrupt tree %s", hash)
		}
		nul := indexByte(data[sp+1:], 0)
		if nul < 0 {
			return nil, fmt.Errorf("snapshot: corrupt tree %s", hash)
		}
		mode := string(data[:sp])
		name := string(data[sp+1 : sp+1+nul])
		raw := data[sp+2+nul : sp+2+nul+sha1RawLen]
		next := data[sp+2+nul+sha1RawLen:]
		data = next
		full := prefix + name
		if mode == "40000" {
			sub, err := s.readTree(encodeHex(raw), full+"/", withSize)
			if err != nil {
				return nil, err
			}
			out = append(out, sub...)
			continue
		}
		size := int64(0)
		if withSize {
			if blob, err := s.readObject(encodeHex(raw)); err == nil {
				size = int64(len(blob))
			}
		}
		out = append(out, Entry{Path: full, Mode: mode, Hash: encodeHex(raw), Size: size})
	}
	return out, nil
}

func indexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

func encodeHex(raw []byte) string {
	const hexDigits = "0123456789abcdef"
	out := make([]byte, sha1HexLen)
	for i, v := range raw {
		out[2*i] = hexDigits[v>>hexNibbleShift]
		out[2*i+1] = hexDigits[v&hexNibbleMask]
	}
	return string(out)
}

// ensure file/dir helpers exist for restore later.
var _ = filepath.Join
var _ = os.Getpid
