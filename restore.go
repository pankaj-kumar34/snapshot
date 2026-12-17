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

// LogEntry summarizes one snapshot in a stream's history.
type LogEntry struct {
	Commit       string
	Tree         string
	Parent       string
	Stream       string
	Time         time.Time
	FilesChanged int
	BytesChanged int64
}

// Log walks a stream's history newest-first, up to limit entries (0 = all).
func (s *Store) Log(ctx context.Context, stream string, limit int) ([]LogEntry, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	head, err := readRef(s.dir, stream)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	var out []LogEntry
	hash := head
	for hash != "" {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if limit > 0 && len(out) >= limit {
			break
		}
		m, err := readCommitMeta(s.dir, hash)
		if err != nil {
			if os.IsNotExist(err) {
				break // truncated history (GC'd); stop cleanly
			}
			return nil, err
		}
		out = append(out, LogEntry{
			Commit: m.Hash,
			Tree:   m.Tree,
			Parent: m.Parent,
			Stream: m.Stream,
			Time:   m.Time,
		})
		hash = m.Parent
	}
	return out, nil
}

// DiffEntry describes one changed file between two snapshots.
type DiffEntry struct {
	Path  string
	State string // "A" added, "M" modified, "D" deleted
}

// Diff compares two snapshots by their commit ids (order-independent).
// ctx is accepted for API symmetry with other store methods.
func (s *Store) Diff(_ context.Context, a, b string) ([]DiffEntry, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	ma, err := readCommitMeta(s.dir, a)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", a, err)
	}
	mb, err := readCommitMeta(s.dir, b)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", b, err)
	}
	ea, err := s.readTreeRecursive(ma.Tree, "")
	if err != nil {
		return nil, err
	}
	eb, err := s.readTreeRecursive(mb.Tree, "")
	if err != nil {
		return nil, err
	}
	old := map[string]Entry{}
	for _, e := range ea {
		old[e.Path] = e
	}
	var out []DiffEntry
	seen := map[string]bool{}
	for _, e := range eb {
		seen[e.Path] = true
		o, ok := old[e.Path]
		if !ok {
			out = append(out, DiffEntry{Path: e.Path, State: "A"})
		} else if o.Hash != e.Hash || o.Mode != e.Mode {
			out = append(out, DiffEntry{Path: e.Path, State: "M"})
		}
	}
	for _, e := range ea {
		if !seen[e.Path] {
			out = append(out, DiffEntry{Path: e.Path, State: "D"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// RestoreOpts controls Restore behavior.
type RestoreOpts struct {
	// Mirror deletes files in the target that are not in the snapshot,
	// producing an exact copy. Without it, restore merges.
	Mirror bool
	// Force allows restoring into a non-empty target (merge or mirror).
	Force bool
}

// Restore materializes a snapshot into target.
// Restoring into the store directory itself is rejected.
func (s *Store) Restore(ctx context.Context, id, target string, opts RestoreOpts) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return fmt.Errorf("snapshot: resolve target: %w", err)
	}
	if strings.HasPrefix(absTarget, s.dir+string(filepath.Separator)) || absTarget == s.dir {
		return errors.New("snapshot: refusing to restore into the store itself")
	}
	m, err := readCommitMeta(s.dir, id)
	if err != nil {
		return fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	entries, err := s.readTreeRecursive(m.Tree, "")
	if err != nil {
		return err
	}
	if err := prepareRestoreTarget(absTarget, opts); err != nil {
		return err
	}
	if err := s.writeTreeEntries(ctx, absTarget, entries); err != nil {
		return err
	}
	if opts.Mirror {
		return mirrorDelete(absTarget, entries)
	}
	return nil
}

// prepareRestoreTarget validates/creates the restore target directory.
func prepareRestoreTarget(absTarget string, opts RestoreOpts) error {
	fi, err := os.Stat(absTarget)
	switch {
	case os.IsNotExist(err):
		return os.MkdirAll(absTarget, dirPerm)
	case err != nil:
		return err
	case !fi.IsDir():
		return errors.New("snapshot: target is not a directory")
	case !opts.Force:
		empty, derr := dirIsEmpty(absTarget)
		if derr != nil {
			return derr
		}
		if !empty {
			return errors.New("snapshot: target not empty (pass RestoreOpts.Force)")
		}
	}
	return nil
}

// writeTreeEntries materializes snapshot entries under absTarget.
func (s *Store) writeTreeEntries(ctx context.Context, absTarget string, entries []Entry) error {
	for _, e := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		dst := filepath.Join(absTarget, filepath.FromSlash(e.Path))
		if err := validateInside(absTarget, dst); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dst), dirPerm); err != nil {
			return err
		}
		data, err := s.readObject(e.Hash)
		if err != nil {
			return fmt.Errorf("snapshot: read blob %s: %w", e.Hash, err)
		}
		if e.Mode == modeSymlink {
			_ = os.Remove(dst)
			if err := os.Symlink(string(data), dst); err != nil {
				return fmt.Errorf("snapshot: symlink %s -> %s: %w", e.Path, string(data), err)
			}
			continue
		}
		if err := writeRegular(dst, e.Mode, data); err != nil {
			return err
		}
	}
	return nil
}

// writeRegular writes a regular file with the entry's git mode.
func writeRegular(dst, mode string, data []byte) error {
	perm := os.FileMode(filePerm)
	if mode == modeExecutable {
		perm = dirPerm
	}
	if err := os.WriteFile(dst, data, perm); err != nil {
		return err
	}
	if mode == modeExecutable {
		return os.Chmod(dst, dirPerm)
	}
	return nil
}

// RestorePath materializes a single file or directory from a snapshot into
// target. Useful for "undo just what the agent broke".
func (s *Store) RestorePath(ctx context.Context, id, path, target string, opts RestoreOpts) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	m, err := readCommitMeta(s.dir, id)
	if err != nil {
		return fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	all, err := s.readTreeRecursive(m.Tree, "")
	if err != nil {
		return err
	}
	prefix := strings.TrimSuffix(path, "/") + "/"
	var sel []Entry
	for _, e := range all {
		matched := path == "." || path == "" || e.Path == path ||
			(len(e.Path) > len(prefix) && e.Path[:len(prefix)] == prefix)
		if matched {
			// single file: preserve its FULL path under target so
			// restoring into the worktree overwrites in place; directory
			// contents are re-rooted under the target
			rel := e.Path
			if e.Path != path {
				rel = e.Path[len(prefix):]
			}
			sel = append(sel, Entry{Path: rel, Mode: e.Mode, Hash: e.Hash, Size: e.Size})
		}
	}
	if len(sel) == 0 {
		return fmt.Errorf("snapshot: path %q not in snapshot %s", path, id)
	}
	sub := &Store{dir: s.dir, dur: s.dur}
	err = sub.restoreEntries(ctx, sel, target, opts)
	if err != nil {
		return err
	}
	return nil
}

// restoreEntries writes pre-selected entries (already re-rooted) to target.
func (s *Store) restoreEntries(ctx context.Context, entries []Entry, target string, opts RestoreOpts) error {
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return err
	}
	if strings.HasPrefix(absTarget, s.dir+string(filepath.Separator)) || absTarget == s.dir {
		return errors.New("snapshot: refusing to restore into the store itself")
	}
	if err := os.MkdirAll(absTarget, dirPerm); err != nil {
		return err
	}
	for _, e := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		dst := filepath.Join(absTarget, filepath.FromSlash(e.Path))
		if err := validateInside(absTarget, dst); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dst), dirPerm); err != nil {
			return err
		}
		data, err := s.readObject(e.Hash)
		if err != nil {
			return fmt.Errorf("snapshot: read blob %s: %w", e.Hash, err)
		}
		mode := os.FileMode(filePerm)
		if e.Mode == modeExecutable {
			mode = dirPerm
		}
		if err := os.WriteFile(dst, data, mode); err != nil {
			return err
		}
		if e.Mode == modeExecutable {
			if err := os.Chmod(dst, dirPerm); err != nil {
				return err
			}
		}
	}
	if opts.Mirror {
		return mirrorDelete(absTarget, entries)
	}
	return nil
}

// mirrorDelete removes files (and now-empty dirs) in root not present in the snapshot.
func mirrorDelete(root string, entries []Entry) error {
	keep := map[string]bool{}
	for _, e := range entries {
		keep[e.Path] = true
	}
	// Never delete the snapshot store itself (it lives under root when
	// Harness uses <worktree>/.snapshot).
	ign := loadIgnore(root)
	var dirs []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if d.IsDir() {
			if ign.Match(relSlash, true) {
				return filepath.SkipDir // don't traverse or delete ignored dirs
			}
			dirs = append(dirs, path)
			return nil
		}
		if ign.Match(relSlash, false) {
			return nil
		}
		if !keep[relSlash] {
			//nolint:gosec // store/target-controlled path; entries came from our own tree
			return os.Remove(path)
		}
		return nil
	})
	if err != nil {
		return err
	}
	// remove empty dirs deepest-first
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })
	for _, d := range dirs {
		_ = os.Remove(d) // only succeeds if empty
	}
	return nil
}

func dirIsEmpty(path string) (bool, error) {
	d, err := os.ReadDir(path)
	if err != nil {
		return false, err
	}
	return len(d) == 0, nil
}

// validateInside ensures dst stays under root (no traversal escape).
func validateInside(root, dst string) error {
	rel, err := filepath.Rel(root, dst)
	if err != nil {
		return err
	}
	if strings.HasPrefix(rel, "..") {
		return fmt.Errorf("snapshot: path escapes target: %s", dst)
	}
	return nil
}
