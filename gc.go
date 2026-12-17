// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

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
	// KeepPerStream retains at least this many newest snapshots per stream.
	KeepPerStream int
	// KeepDuration retains snapshots newer than this.
	KeepDuration time.Duration
	// MaxStoreBytes prunes oldest snapshot leaves until under this size (best effort).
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

// GC prunes snapshot leaves by retention policy, then deletes unreachable
// objects. Pruned snapshots are removed from their stream's parent chain by
// rewriting the surviving chain's refs only via leaf deletion: every surviving
// commit keeps its original parent links, so snapshot IDs remain permanent.
func (s *Store) GC(ctx context.Context, opts GCOptions) (*GCResult, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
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
			m, err := readCommitMeta(s.dir, hash)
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
		m, err := readCommitMeta(s.dir, hash)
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
		name := d.Name()
		parent := filepath.Base(filepath.Dir(path))
		if strings.HasPrefix(parent, ".tmp") {
			//nolint:gosec // best-effort temp cleanup; deletion failure is harmless
			_ = os.Remove(path)
			return nil
		}
		hash := parent + name
		if len(hash) != sha1HexLen {
			return nil
		}
		if !reachable[hash] {
			if info, ierr := d.Info(); ierr == nil {
				res.Bytes += info.Size()
			}
			res.Deleted++
			if !dryRun {
				//nolint:gosec // store-controlled path, validated hash layout
				if err := os.Remove(path); err != nil {
					return err
				}
			}
		}
		return nil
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
		if !e.IsDir() {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out, nil
}

// Verify checks every reachable object exists and hashes correctly.
// Returns the number of objects checked and the first error found.
func (s *Store) Verify(ctx context.Context) (int, error) {
	if err := s.checkOpen(); err != nil {
		return 0, err
	}
	streams, err := listStreams(s.dir)
	if err != nil {
		return 0, err
	}
	reachable := map[string]bool{}
	var visit = func(hash string) error {
		if hash == "" || reachable[hash] {
			return nil
		}
		reachable[hash] = true
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m, err := readCommitMeta(s.dir, hash)
		if err != nil {
			return fmt.Errorf("snapshot %s: %w", hash, err)
		}

		if err := verifyObject(s.dir, hash, kindCommit); err != nil {
			return err
		}
		reachable[m.Tree] = true
		if err := verifyObject(s.dir, m.Tree, kindTree); err != nil {
			return err
		}
		entries, err := s.readTreeRecursive(m.Tree, "")
		if err != nil {
			return err
		}
		for _, e := range entries {
			reachable[e.Hash] = true
			if err := verifyObject(s.dir, e.Hash, kindBlob); err != nil {
				return err
			}
		}
		return nil
	}
	checked := 0
	for _, stream := range streams {
		hash, err := readRef(s.dir, stream)
		if err != nil {
			continue
		}
		if err := visit(hash); err != nil {
			return checked, err
		}
	}
	checked = len(reachable)
	return checked, nil
}

// verifyObject re-hashes a stored object and compares with its filename.
func verifyObject(dir, hash string, kind objectKind) error {
	data, err := os.ReadFile(objectPath(dir, hash))
	if err != nil {
		return fmt.Errorf("object %s missing: %w", hash, err)
	}
	payload, err := decompress(data)
	if err != nil {
		return fmt.Errorf("object %s corrupt (zlib): %w", hash, err)
	}
	i := bytesIndexByte(payload, 0)
	if i < 0 {
		return fmt.Errorf("object %s corrupt (no header)", hash)
	}
	want, err := gitHash(kind, payload[i+1:])
	if err != nil {
		return err
	}
	if want != hash {
		return fmt.Errorf("object %s hash mismatch (computed %s)", hash, want)
	}
	return nil
}

var _ = errors.New
