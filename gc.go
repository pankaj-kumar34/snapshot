package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// GCOptions configures garbage collection.
type GCOptions struct {
	// DryRun reports what would be deleted without deleting or repacking.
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
// example blobs left behind by failed snapshots or by Prune), compacts or
// removes packfiles containing unreachable objects, and reaps stale temp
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

	// Retention on linear chains: any ancestor of the head is permanent
	// without ancestry rewriting, which this GC refuses to do (see Prune
	// for the opt-in rewrite path). GC only sweeps unreachable objects
	// (including orphans and stale .tmp-* files when no streams exist).
	reachable, err := s.markReachable(ctx, streams)
	if err != nil {
		return nil, err
	}
	swp, err := sweepObjects(s.dir, reachable, opts.DryRun)
	if err != nil {
		return nil, err
	}
	packSwp, err := s.sweepPacks(reachable, opts.DryRun)
	if err != nil {
		return nil, err
	}
	return &GCResult{
		DryRun:         opts.DryRun,
		ObjectsDeleted: swp.Deleted + packSwp.Deleted,
		BytesReclaimed: swp.Bytes + packSwp.Bytes,
	}, nil
}

// sweepPacks removes packfiles with no reachable objects and repacks packs
// that contain a mix of reachable and unreachable objects. Caller must hold
// s.maint.Lock().
func (s *Store) sweepPacks(reachable map[string]bool, dryRun bool) (sweepResult, error) {
	packs, err := s.packReaders()
	if err != nil {
		return sweepResult{}, err
	}
	var res sweepResult
	var toRemove []*packReader
	for _, p := range packs {
		keep := make([]string, 0, len(p.offsets))
		for h := range p.offsets {
			if reachable[h] {
				keep = append(keep, h)
			}
		}
		dead := len(p.offsets) - len(keep)
		if dead == 0 {
			continue
		}
		oldBytes := fileSize(p.packPath) + fileSize(p.idxPath)
		if dryRun {
			res.Deleted += dead
			if len(keep) == 0 {
				res.Bytes += oldBytes
			} else if len(p.offsets) > 0 {
				res.Bytes += oldBytes * int64(dead) / int64(len(p.offsets))
			}
			continue
		}
		var newBytes int64
		if len(keep) > 0 {
			sort.Strings(keep)
			repacked, err := s.repackFromReader(p, keep)
			if err != nil {
				return res, err
			}
			if repacked.PackFile == p.packPath {
				continue // unchanged pack
			}
			newBytes = fileSize(repacked.PackFile) + fileSize(repacked.IdxFile)
		}
		res.Deleted += dead
		if oldBytes > newBytes {
			res.Bytes += oldBytes - newBytes
		}
		toRemove = append(toRemove, p)
	}
	if len(toRemove) == 0 {
		return res, nil
	}
	return res, s.removePackReaders(toRemove)
}

func (s *Store) removePackReaders(toRemove []*packReader) error {
	s.mu.Lock()
	oldAll := s.packs
	s.packs = nil
	s.mu.Unlock()
	for _, p := range oldAll {
		p.close()
	}
	for _, p := range toRemove {
		if err := os.Remove(p.packPath); err != nil && !os.IsNotExist(err) {
			return err
		}
		if err := os.Remove(p.idxPath); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func (s *Store) repackFromReader(p *packReader, keep []string) (*PackResult, error) {
	f, size, err := p.openFile()
	if err != nil {
		return nil, err
	}
	res, packed, err := s.writePackFromObjs(keep, func(hash string) (packObjType, []byte, error) {
		off, ok := p.offsets[hash]
		if !ok {
			return 0, nil, fmt.Errorf("snapshot: missing packed object %s", hash)
		}
		return readPackedEntry(f, size, int64(off)) //nolint:gosec // idx-validated offset
	})
	if err != nil {
		return nil, err
	}
	if len(packed) != len(keep) {
		return nil, fmt.Errorf("snapshot: repack exceeded %d-byte limit (%d of %d objects)",
			packMaxBytes, len(packed), len(keep))
	}
	return res, nil
}

func fileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// markReachable marks every object reachable from stream heads.
func (s *Store) markReachable(ctx context.Context, streams []string) (map[string]bool, error) {
	reachable := map[string]bool{}
	for _, stream := range streams {
		hash, err := readRef(s.dir, stream)
		if err != nil {
			continue
		}
		for hash != "" && !reachable[hash] {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			reachable[hash] = true
			m, err := s.readCommitMetaStore(hash)
			if err != nil {
				if os.IsNotExist(err) {
					break
				}
				return nil, err
			}
			if err := s.markTreeHierarchy(m.Tree, reachable); err != nil {
				return nil, err
			}
			hash = m.Parent
		}
	}
	return reachable, nil
}

// markTreeHierarchy marks nested tree objects (directories) reachable.
// readTreeRecursive returns leaf entries only; the intermediate "src/"-style
// tree objects live inside the parent tree payload and are otherwise
// invisible to the marker, so a sweep deletes them and corrupts history.
func (s *Store) markTreeHierarchy(treeHash string, reachable map[string]bool) error {
	if reachable[treeHash] {
		return nil
	}
	reachable[treeHash] = true
	data, err := s.readObject(treeHash)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for len(data) > 0 {
		mode, _, child, next, ok := parseTreeEntry(data)
		if !ok {
			return nil
		}
		data = next
		if mode == modeTree {
			if err := s.markTreeHierarchy(child, reachable); err != nil {
				return err
			}
		} else {
			reachable[child] = true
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
	s.maint.RLock()
	defer s.maint.RUnlock()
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
		mode, _, child, next, ok := parseTreeEntry(data)
		if !ok {
			return fmt.Errorf("snapshot: corrupt tree %s", hash)
		}
		data = next
		if mode == modeTree {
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
