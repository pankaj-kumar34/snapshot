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
		m, err := s.readCommitMetaStore(hash)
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

			FilesChanged: m.FilesChanged,
			BytesChanged: m.BytesChanged,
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
	ma, err := s.readCommitMetaStore(a)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", a, err)
	}
	mb, err := s.readCommitMetaStore(b)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", b, err)
	}
	ea, err := s.readTreeRecursive(ma.Tree)
	if err != nil {
		return nil, err
	}
	eb, err := s.readTreeRecursive(mb.Tree)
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
	if s.insideStore(absTarget) {
		return errors.New("snapshot: refusing to restore into the store itself")
	}
	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	entries, err := s.readTreeRecursive(m.Tree)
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
		return mirrorDelete(ctx, absTarget, entries)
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
	if fi, err := os.Lstat(dst); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		if err := os.Remove(dst); err != nil {
			return err
		}
	}
	if err := os.WriteFile(dst, data, perm); err != nil {
		return err
	}
	return os.Chmod(dst, perm)
}

// RestorePath materializes a single file or directory from a snapshot into
// target. Useful for "undo just what the agent broke".
func (s *Store) RestorePath(ctx context.Context, id, path, target string, opts RestoreOpts) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	all, err := s.readTreeRecursive(m.Tree)
	if err != nil {
		return err
	}
	rootMatch := path == "." || path == ""
	prefix := strings.TrimSuffix(path, "/") + "/"
	var sel []Entry
	for _, e := range all {
		inDir := !rootMatch && len(e.Path) > len(prefix) && e.Path[:len(prefix)] == prefix
		if rootMatch || e.Path == path || inDir {
			// single file: preserve its FULL path under target so
			// restoring into the worktree overwrites in place; directory
			// contents are re-rooted under the target
			rel := e.Path
			if inDir {
				rel = e.Path[len(prefix):]
			}
			sel = append(sel, Entry{Path: rel, Mode: e.Mode, Hash: e.Hash, Size: e.Size})
		}
	}
	if len(sel) == 0 {
		return fmt.Errorf("snapshot: path %q not in snapshot %s", path, id)
	}
	return s.restoreEntries(ctx, sel, target, opts)
}

// restoreEntries writes pre-selected entries (already re-rooted) to target.
func (s *Store) restoreEntries(ctx context.Context, entries []Entry, target string, opts RestoreOpts) error {
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return err
	}
	if s.insideStore(absTarget) {
		return errors.New("snapshot: refusing to restore into the store itself")
	}
	if err := prepareRestoreTarget(absTarget, opts); err != nil {
		return err
	}
	if err := s.writeTreeEntries(ctx, absTarget, entries); err != nil {
		return err
	}
	if opts.Mirror {
		return mirrorDelete(ctx, absTarget, entries)
	}
	return nil
}

// mirrorDelete removes files (and now-empty dirs) in root not present in the snapshot.
// It checks ctx on every entry so a cancelled restore stops walking instead of
// scanning the whole worktree to the end.
func mirrorDelete(ctx context.Context, root string, entries []Entry) error {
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
		if cerr := ctx.Err(); cerr != nil {
			return cerr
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
		if err := ctx.Err(); err != nil {
			return err
		}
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
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("snapshot: path escapes target: %s", dst)
	}
	return nil
}

// insideStore reports whether p is the store directory or lies within it,
// resolving symlinks on the longest existing prefix of p.
func (s *Store) insideStore(p string) bool {
	store := resolveExisting(s.dir)
	p = resolveExisting(p)
	return p == store || strings.HasPrefix(p, store+string(filepath.Separator))
}

// resolveExisting resolves symlinks in the deepest existing ancestor of p and
// re-appends the non-existent remainder.
func resolveExisting(p string) string {
	p = filepath.Clean(p)
	rest := ""
	for cur := p; ; cur = filepath.Dir(cur) {
		if r, err := filepath.EvalSymlinks(cur); err == nil {
			return filepath.Join(r, rest)
		}
		if filepath.Dir(cur) == cur {
			return p
		}
		rest = filepath.Join(filepath.Base(cur), rest)
	}
}
