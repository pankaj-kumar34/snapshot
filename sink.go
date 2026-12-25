package snapshot

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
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
	if err := store.checkOpen(); err != nil {
		return err
	}
	store.maint.RLock()
	defer store.maint.RUnlock()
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
		m, err := store.readCommitMetaStore(hash)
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
	visited := map[string]bool{}
	for _, c := range slices.Backward(chain) { // oldest first so parents land first
		if err := s.copyObject(store, c.Hash); err != nil {
			return err
		}
		if err := s.copyTree(store, c.Tree, visited); err != nil {
			return fmt.Errorf("snapshot: replicate %s: %w", c.Hash, err)
		}
	}
	return s.copyRef(store, stream, head)
}

// copyTree copies a tree object and everything beneath it (sub-trees and
// blobs). Any unreadable object is an error: the stream must not be marked
// replicated with a hole in it.
func (s *Sink) copyTree(store *Store, treeHash string, visited map[string]bool) error {
	if visited[treeHash] {
		return nil
	}
	visited[treeHash] = true
	if err := s.copyObject(store, treeHash); err != nil {
		return err
	}
	data, err := store.readObject(treeHash)
	if err != nil {
		return fmt.Errorf("read tree %s: %w", treeHash, err)
	}
	for len(data) > 0 {
		sp := bytesIndexByte(data, ' ')
		if sp < 0 {
			return fmt.Errorf("corrupt tree %s", treeHash)
		}
		nul := bytesIndexByte(data[sp+1:], 0)
		if nul < 0 || len(data) < sp+2+nul+sha1RawLen {
			return fmt.Errorf("corrupt tree %s", treeHash)
		}
		mode := string(data[:sp])
		child := encodeHex(data[sp+2+nul : sp+2+nul+sha1RawLen])
		data = data[sp+2+nul+sha1RawLen:]
		if mode == "40000" {
			if err := s.copyTree(store, child, visited); err != nil {
				return err
			}
		} else if err := s.copyObject(store, child); err != nil {
			return err
		}
	}
	return nil
}

// copyObject copies one object to the sink if not already present. Loose
// objects are copied byte for byte; packed and alternate-backed objects are
// re-written as loose objects so the sink is self-contained.
func (s *Sink) copyObject(store *Store, hash string) error {
	dst := objectPath(s.dir, hash)
	if _, err := os.Stat(dst); err == nil {
		return nil // dedup at destination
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

	if src, oerr := os.Open(objectPath(store.dir, hash)); oerr == nil {
		_, cerr := io.Copy(tmp, src)
		src.Close()
		if cerr != nil {
			tmp.Close()
			return cerr
		}
	} else {
		framed, rerr := store.readFramed(hash)
		if rerr != nil {
			tmp.Close()
			return fmt.Errorf("object %s: %w", hash, rerr)
		}
		if cerr := compressTo(tmp, framed, DurabilityFast); cerr != nil {
			tmp.Close()
			return cerr
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, dst)
}

// copyRef writes a stream head ref at the destination (atomically).
func (s *Sink) copyRef(_ *Store, stream, hash string) error {
	return writeRefDur(s.dir, stream, hash, DurabilityCheckpoint)
}

// VerifySink checks, using only the sink's own files, that every commit,
// tree and blob reachable from the sink's refs exists. It returns the number
// of distinct objects checked.
func (s *Sink) VerifySink(ctx context.Context, _ *Store) (int, error) {
	streams, err := listStreams(s.dir)
	if err != nil {
		return 0, err
	}
	seen := map[string]bool{}
	for _, stream := range streams {
		hash, err := readRef(s.dir, stream)
		if err != nil {
			continue
		}
		for hash != "" && !seen[hash] {
			if err := ctx.Err(); err != nil {
				return len(seen), err
			}
			m, err := s.readCommitMetaSink(hash)
			if err != nil {
				return len(seen), fmt.Errorf("sink commit %s: %w", hash, err)
			}
			seen[hash] = true
			if err := s.verifyTreeSink(m.Tree, seen); err != nil {
				return len(seen), err
			}
			hash = m.Parent
		}
	}
	return len(seen), nil
}

// verifyTreeSink walks a tree stored in the sink, requiring every entry exist.
func (s *Sink) verifyTreeSink(treeHash string, seen map[string]bool) error {
	if seen[treeHash] {
		return nil
	}
	data, err := s.readPayloadSink(treeHash)
	if err != nil {
		return fmt.Errorf("sink tree %s: %w", treeHash, err)
	}
	seen[treeHash] = true
	for len(data) > 0 {
		sp := bytesIndexByte(data, ' ')
		if sp < 0 {
			return fmt.Errorf("sink tree %s corrupt", treeHash)
		}
		nul := bytesIndexByte(data[sp+1:], 0)
		if nul < 0 || len(data) < sp+2+nul+sha1RawLen {
			return fmt.Errorf("sink tree %s corrupt", treeHash)
		}
		mode := string(data[:sp])
		child := encodeHex(data[sp+2+nul : sp+2+nul+sha1RawLen])
		data = data[sp+2+nul+sha1RawLen:]
		if mode == "40000" {
			if err := s.verifyTreeSink(child, seen); err != nil {
				return err
			}
			continue
		}
		if !seen[child] {
			data, err := s.readPayloadSink(child)
			if err != nil {
				return fmt.Errorf("sink missing or corrupt blob %s: %w", child, err)
			}
			want, err := gitHash(kindBlob, data)
			if err != nil {
				return err
			}
			if want != child {
				return fmt.Errorf("sink blob %s hash mismatch (computed %s)", child, want)
			}
			seen[child] = true
		}
	}
	return nil
}

// readPayloadSink returns an object's payload (header stripped) from the sink.
func (s *Sink) readPayloadSink(hash string) ([]byte, error) {
	data, err := os.ReadFile(objectPath(s.dir, hash))
	if err != nil {
		return nil, err
	}
	return stripObjectHeader(data, true, hash)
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
