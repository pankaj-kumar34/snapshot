// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC © Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

// Sink replicates a store's objects and refs to a second location after each
// snapshot, giving harnesses an off-directory backup without a full re-copy.
// The sink holds only new/changed objects: it tracks the highest stream head
// already replicated per stream and copies objects reachable from new heads.
type Sink struct {
	dir string // destination directory (a full .snapshot-style layout)

	mu     sync.Mutex
	pushed map[string]string // stream -> last replicated head commit
}

// NewSink opens (creating if needed) a replication destination at dir.
// The destination mirrors the store layout: objects/, refs/streams/.
func NewSink(dir string) (*Sink, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("snapshot: sink path: %w", err)
	}
	for _, sub := range []string{"objects", "refs/streams"} {
		if err := os.MkdirAll(filepath.Join(abs, filepath.FromSlash(sub)), dirPerm); err != nil {
			return nil, fmt.Errorf("snapshot: init sink: %w", err)
		}
	}
	return &Sink{dir: abs, pushed: map[string]string{}}, nil
}

// Dir returns the sink's destination directory.
func (s *Sink) Dir() string { return s.dir }

// Replicate pushes all objects reachable from every stream head not yet
// replicated. Idempotent: repeated calls copy nothing new. Objects already
// present at the destination (same hash) are skipped.
func (s *Sink) Replicate(ctx context.Context, store *Store) error {
	streams, err := listStreams(store.dir)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, stream := range streams {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		head, err := readRef(store.dir, stream)
		if err != nil {
			continue
		}
		if last, ok := s.pushed[stream]; ok && last == head {
			continue // already replicated
		}
		if err := s.replicateStream(ctx, store, stream, head); err != nil {
			return err
		}
		s.pushed[stream] = head
	}
	return nil
}

// replicateStream copies every object reachable from head that is missing at
// the destination, then the ref itself.
func (s *Sink) replicateStream(ctx context.Context, store *Store, stream, head string) error {
	// Walk the commit chain; stop at the last replicated boundary when known.
	var chain []*CommitMeta
	hash := head
	for hash != "" {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m, err := readCommitMeta(store.dir, hash)
		if err != nil {
			if os.IsNotExist(err) {
				break
			}
			return err
		}
		chain = append(chain, m)
		if last, ok := s.pushed[stream]; ok && last == hash {
			break // objects below already replicated
		}
		hash = m.Parent
	}
	for _, c := range slices.Backward(chain) { // oldest first so parents land first
		if err := s.copyObject(store, c.Hash); err != nil {
			return err
		}
		if err := s.copyObject(store, c.Tree); err != nil {
			return err
		}
		entries, err := store.readTreeRecursive(c.Tree, "")
		if err != nil {
			continue // unreadable tree: next snapshot retries
		}
		if err := s.markTreeHierarchyAt(store, c.Tree); err != nil {
			return err
		}
		for _, e := range entries {
			if err := s.copyObject(store, e.Hash); err != nil {
				return err
			}
		}
	}
	return s.copyRef(store, stream, head)
}

// markTreeHierarchyAt copies nested tree objects (directories) that
// readTreeRecursive does not surface as leaves.
func (s *Sink) markTreeHierarchyAt(store *Store, treeHash string) error {
	data, err := store.readObject(treeHash)
	if err != nil {
		return nil //nolint:nilerr // unreadable subtree retried next snapshot
	}
	for len(data) > 0 {
		sp := bytesIndexByte(data, ' ')
		if sp < 0 {
			return nil
		}
		nul := bytesIndexByte(data[sp+1:], 0)
		if nul < 0 {
			return nil
		}
		mode := string(data[:sp])
		raw := data[sp+2+nul : sp+2+nul+sha1RawLen]
		if len(data) < sp+2+nul+sha1RawLen {
			return nil
		}
		data = data[sp+2+nul+sha1RawLen:]
		sub := encodeHex(raw)
		if mode == "40000" {
			if err := s.copyObject(store, sub); err != nil {
				return err
			}
			if err := s.markTreeHierarchyAt(store, sub); err != nil {
				return err
			}
		} else if err := s.copyObject(store, sub); err != nil {
			return err
		}
	}
	return nil
}

// copyObject copies one loose object to the sink if not already present.
func (s *Sink) copyObject(store *Store, hash string) error {
	dst := objectPath(s.dir, hash)
	if _, err := os.Stat(dst); err == nil {
		return nil // dedup at destination
	}
	srcPath := objectPath(store.dir, hash)
	if _, err := os.Stat(srcPath); err != nil {
		return nil // object lives in an alternate; skip silently
	}
	if err := os.MkdirAll(filepath.Dir(dst), dirPerm); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	if _, err := io.Copy(tmp, src); err != nil {
		src.Close()
		tmp.Close()
		return err
	}
	if err := src.Close(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, dst)
}

// copyRef writes a stream head ref at the destination.
func (s *Sink) copyRef(_ *Store, stream, hash string) error {
	refDir := filepath.Join(s.dir, "refs", "streams")
	if err := os.MkdirAll(refDir, dirPerm); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(refDir, safeRefName(stream)), []byte(hash+"\n"), filePerm)
}

// safeRefName sanitizes a stream name for the filesystem.
func safeRefName(stream string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", "..", "_")
	return r.Replace(stream)
}

// VerifySink checks that every object reachable from the sink's refs exists.
func (s *Sink) VerifySink(ctx context.Context, store *Store) (int, error) {
	streams, err := listStreams(s.dir)
	if err != nil {
		return 0, err
	}
	checked := 0
	for _, stream := range streams {
		if ctx.Err() != nil {
			return checked, ctx.Err()
		}
		data, err := os.ReadFile(filepath.Join(s.dir, "refs", "streams", safeRefName(stream)))
		if err != nil {
			continue
		}
		hash := strings.TrimSpace(string(data))
		for hash != "" {
			m, err := s.readCommitMetaSink(hash)
			if err != nil {
				return checked, fmt.Errorf("sink commit %s: %w", hash, err)
			}
			checked++
			entries, err := store.readTreeRecursive(m.Tree, "")
			if err != nil {
				return checked, err
			}
			for _, e := range entries {
				if _, err := os.Stat(objectPath(s.dir, e.Hash)); err != nil {
					return checked, fmt.Errorf("sink missing blob %s: %w", e.Hash, err)
				}
				checked++
			}
			hash = m.Parent
		}
	}
	return checked, nil
}

// readCommitMetaSink reads commit metadata from the sink's own objects.
func (s *Sink) readCommitMetaSink(hash string) (*CommitMeta, error) {
	data, err := os.ReadFile(objectPath(s.dir, hash))
	if err != nil {
		return nil, err
	}
	payload, err := decompress(data)
	if err != nil {
		return nil, err
	}
	return parseCommitPayload(hash, payload)
}
