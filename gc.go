package snapshot

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// GCOptions configures garbage collection.
type GCOptions struct {
	// KeepPerStream is ignored.
	//
	// Deprecated: GC never removes snapshots (their IDs are permanent); it only
	// deletes objects unreachable from any stream head. Use Prune to drop old
	// snapshots.
	KeepPerStream int
	// KeepDuration is ignored.
	//
	// Deprecated: see KeepPerStream.
	KeepDuration time.Duration
	// MaxStoreBytes is ignored.
	//
	// Deprecated: see KeepPerStream.
	MaxStoreBytes int64
	// DryRun reports what would be deleted without deleting.
	DryRun bool
}

// GCResult summarizes a garbage collection run.
type GCResult struct {
	SnapshotsPruned []string
	ObjectsDeleted  int
	BytesReclaimed  int64
	DryRun          bool
}

// GC deletes loose objects that are unreachable from every stream head (for
// example blobs left behind by failed snapshots or by Prune) and stale temp
// files. It never removes a snapshot or changes an ID. It excludes concurrent
// snapshots while it runs.
func (s *Store) GC(ctx context.Context, opts GCOptions) (*GCResult, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	s.maint.Lock()
	defer s.maint.Unlock()
	streams, err := listStreams(s.dir)
	if err != nil {
		return nil, err
	}
	if len(streams) == 0 {
		return &GCResult{}, nil
	}
	if err := s.collectGCChains(ctx, streams); err != nil {
		return nil, err
	}

	// Retention on linear chains: any ancestor of the head is permanent
	// without ancestry rewriting, which this GC refuses to do (see Prune
	// for the opt-in rewrite path). GC only sweeps unreachable objects.
	reachable, err := s.markReachable(ctx, streams)
	if err != nil {
		return nil, err
	}
	swp, err := sweepObjects(s.dir, reachable, opts.DryRun)
	if err != nil {
		return nil, err
	}
	return &GCResult{DryRun: opts.DryRun, ObjectsDeleted: swp.Deleted, BytesReclaimed: swp.Bytes}, nil
}

// gcChainNode tracks one commit in a stream's walk.
type gcChainNode struct {
	meta *CommitMeta
}

// collectGCChains walks each stream's history so interrupted chains are
// validated before sweeping.
func (s *Store) collectGCChains(ctx context.Context, streams []string) error {
	live := map[string]bool{}
	for _, stream := range streams {
		hash, err := readRef(s.dir, stream)
		if err != nil {
			continue
		}
		for hash != "" {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if live[hash] {
				break
			}
			m, err := s.readCommitMetaStore(hash)
			if err != nil {
				if os.IsNotExist(err) {
					break
				}
				return err
			}
			_ = gcChainNode{meta: m}
			live[hash] = true
			hash = m.Parent
		}
	}
	return nil
}

// markReachable marks every object reachable from stream heads.
func (s *Store) markReachable(ctx context.Context, streams []string) (map[string]bool, error) {
	reachable := map[string]bool{}
	var markCommit func(hash string) error
	markCommit = func(hash string) error {
		if hash == "" || reachable[hash] {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		reachable[hash] = true
		m, err := s.readCommitMetaStore(hash)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		reachable[m.Tree] = true
		if err := s.markTreeHierarchy(m.Tree, reachable); err != nil {
			return err
		}
		return markCommit(m.Parent)
	}
	for _, stream := range streams {
		if hash, err := readRef(s.dir, stream); err == nil {
			if err := markCommit(hash); err != nil {
				return nil, err
			}
		}
	}
	return reachable, nil
}

// markTreeHierarchy marks nested tree objects (directories) reachable.
// readTreeRecursive returns leaf entries only; the intermediate "src/"-style
// tree objects live inside the parent tree payload and are otherwise
// invisible to the marker, so a sweep deletes them and corrupts history.
func (s *Store) markTreeHierarchy(treeHash string, reachable map[string]bool) error {
	reachable[treeHash] = true
	data, err := s.readObject(treeHash)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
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
		raw := data[sp+2+nul : sp+2+nul+20]
		if len(data) < sp+2+nul+20 {
			return nil
		}
		data = data[sp+2+nul+20:]
		if mode == "40000" {
			if err := s.markTreeHierarchy(encodeHex(raw), reachable); err != nil {
				return err
			}
		} else {
			reachable[encodeHex(raw)] = true
		}
	}
	return nil
}

// staleTempAge is how old a ".tmp-*" file must be before GC deletes it.
const staleTempAge = time.Hour

// sweepResult carries sweep statistics.
type sweepResult struct {
	Deleted int
	Bytes   int64
}

// sweepObjects deletes loose objects not in the reachable set.
func sweepObjects(dir string, reachable map[string]bool, dryRun bool) (sweepResult, error) {
	objRoot := filepath.Join(dir, "objects")
	var res sweepResult
	err := filepath.WalkDir(objRoot, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		return sweepFile(path, d, reachable, dryRun, &res)
	})
	// prune empty fan-out dirs
	if !dryRun {
		entries, rerr := os.ReadDir(objRoot)
		if rerr == nil {
			for _, e := range entries {
				if e.IsDir() {
					_ = os.Remove(filepath.Join(objRoot, e.Name()))
				}
			}
		}
	}
	return res, err
}

// sweepFile handles one regular file under objects/.
func sweepFile(path string, d os.DirEntry, reachable map[string]bool, dryRun bool, res *sweepResult) error {
	name := d.Name()
	if strings.HasPrefix(name, ".tmp-") {
		// Temp files of in-flight writers are young; only reap stale ones.
		if info, ierr := d.Info(); ierr == nil && time.Since(info.ModTime()) > staleTempAge && !dryRun {
			_ = os.Remove(path)
		}
		return nil
	}
	hash := filepath.Base(filepath.Dir(path)) + name
	if len(hash) != sha1HexLen || reachable[hash] {
		return nil
	}
	if info, ierr := d.Info(); ierr == nil {
		res.Bytes += info.Size()
	}
	res.Deleted++
	if dryRun {
		return nil
	}

	return os.Remove(path)
}

// listStreams returns configured stream names from refs/streams.
func listStreams(dir string) ([]string, error) {
	refDir := filepath.Join(dir, "refs", "streams")
	entries, err := os.ReadDir(refDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if name, ok := decodeStreamName(e.Name()); ok {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out, nil
}

// Verify checks every object reachable from every stream (the full parent
// chain, every tree and every blob) exists and hashes correctly. Objects may
// be loose, packed or in an alternate. Returns the number of objects checked
// and the first error found.
func (s *Store) Verify(ctx context.Context) (int, error) {
	if err := s.checkOpen(); err != nil {
		return 0, err
	}
	streams, err := listStreams(s.dir)
	if err != nil {
		return 0, err
	}
	seen := map[string]bool{}
	for _, stream := range streams {
		head, err := readRef(s.dir, stream)
		if err != nil || head == "" {
			continue
		}
		if err := s.verifyChain(ctx, head, seen); err != nil {
			return len(seen), err
		}
	}
	return len(seen), nil
}

// verifyChain verifies a commit and all its ancestors. A missing ancestor is
// treated as truncated (pruned) history, but the starting head must exist.
func (s *Store) verifyChain(ctx context.Context, head string, seen map[string]bool) error {
	for hash, first := head, true; hash != "" && !seen[hash]; first = false {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !first && !s.objectExists(hash) {
			return nil
		}
		if err := s.verifyHashed(hash, kindCommit); err != nil {
			return fmt.Errorf("snapshot %s: %w", hash, err)
		}
		seen[hash] = true
		m, err := s.readCommitMetaStore(hash)
		if err != nil {
			return fmt.Errorf("snapshot %s: %w", hash, err)
		}
		if err := s.verifyTree(m.Tree, seen); err != nil {
			return err
		}
		hash = m.Parent
	}
	return nil
}

// verifyTree verifies a tree object and everything beneath it.
func (s *Store) verifyTree(hash string, seen map[string]bool) error {
	if seen[hash] {
		return nil
	}
	data, err := s.readObject(hash)
	if err != nil {
		return fmt.Errorf("object %s missing or corrupt: %w", hash, err)
	}
	if want, err := gitHash(kindTree, data); err != nil {
		return err
	} else if want != hash {
		return fmt.Errorf("object %s hash mismatch (computed %s)", hash, want)
	}
	seen[hash] = true
	for len(data) > 0 {
		sp := indexByte(data, ' ')
		if sp < 0 {
			return fmt.Errorf("snapshot: corrupt tree %s", hash)
		}
		nul := indexByte(data[sp+1:], 0)
		if nul < 0 || len(data) < sp+2+nul+sha1RawLen {
			return fmt.Errorf("snapshot: corrupt tree %s", hash)
		}
		mode := string(data[:sp])
		child := encodeHex(data[sp+2+nul : sp+2+nul+sha1RawLen])
		data = data[sp+2+nul+sha1RawLen:]
		if mode == "40000" {
			err = s.verifyTree(child, seen)
		} else if !seen[child] {
			if err = s.verifyHashed(child, kindBlob); err == nil {
				seen[child] = true
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// verifyHashed reads an object via the normal lookup path (loose, packed,
// alternates) and checks its content hashes to its name.
func (s *Store) verifyHashed(hash string, kind objectKind) error {
	data, err := s.readObject(hash)
	if err != nil {
		return fmt.Errorf("object %s missing or corrupt: %w", hash, err)
	}
	want, err := gitHash(kind, data)
	if err != nil {
		return err
	}
	if want != hash {
		return fmt.Errorf("object %s hash mismatch (computed %s)", hash, want)
	}
	return nil
}

var _ = errors.New
