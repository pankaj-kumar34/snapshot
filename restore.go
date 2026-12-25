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
	s.maint.RLock()
	defer s.maint.RUnlock()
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

// ListFiles returns all file entries in commit id, sorted by path.
func (s *Store) ListFiles(_ context.Context, id string) ([]Entry, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	s.maint.RLock()
	defer s.maint.RUnlock()
	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	entries, err := s.readTreeWithSizes(m.Tree)
	if err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	return entries, nil
}

// ReadFile returns the raw contents of path as stored in commit id by descending
// only the tree objects along path (never walking unrelated directories).
func (s *Store) ReadFile(_ context.Context, id, path string) ([]byte, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	s.maint.RLock()
	defer s.maint.RUnlock()
	clean := filepath.ToSlash(filepath.Clean(filepath.FromSlash(path)))
	if clean == "." || clean == "" || clean == ".." || strings.HasPrefix(clean, "../") {
		return nil, fmt.Errorf("snapshot: path %q not in snapshot %s: %w", path, id, ErrNotFound)
	}
	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	hash, err := s.lookupTreePath(m.Tree, strings.Split(clean, "/"))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, fmt.Errorf("snapshot: path %q not in snapshot %s: %w", path, id, ErrNotFound)
		}
		return nil, err
	}
	return s.readObject(hash)
}

// lookupTreePath descends tree objects component-by-component to find a blob hash.
func (s *Store) lookupTreePath(treeHash string, parts []string) (string, error) {
	data, err := s.readObject(treeHash)
	if err != nil {
		return "", fmt.Errorf("snapshot: read tree %s: %w", treeHash, err)
	}
	want := parts[0]
	isLeaf := len(parts) == 1
	for len(data) > 0 {
		sp := indexByte(data, ' ')
		if sp < 0 {
			return "", fmt.Errorf("snapshot: corrupt tree %s", treeHash)
		}
		nul := indexByte(data[sp+1:], 0)
		if nul < 0 || len(data) < sp+2+nul+sha1RawLen {
			return "", fmt.Errorf("snapshot: corrupt tree %s", treeHash)
		}
		mode := string(data[:sp])
		name := string(data[sp+1 : sp+1+nul])
		raw := data[sp+2+nul : sp+2+nul+sha1RawLen]
		data = data[sp+2+nul+sha1RawLen:]
		if name != want {
			continue
		}
		childHash := encodeHex(raw)
		if isLeaf {
			if mode == "40000" {
				return "", ErrNotFound
			}
			return childHash, nil
		}
		if mode != "40000" {
			return "", ErrNotFound
		}
		return s.lookupTreePath(childHash, parts[1:])
	}
	return "", ErrNotFound
}

// Diff compares two snapshots by their commit ids (order-independent).
// ctx is accepted for API symmetry with other store methods.
func (s *Store) Diff(_ context.Context, a, b string) ([]DiffEntry, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	s.maint.RLock()
	defer s.maint.RUnlock()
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
	s.maint.RLock()
	defer s.maint.RUnlock()
	s.restoring.Add(1)
	defer s.restoring.Add(-1)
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
		ign := s.checkpointIgnore(entries)
		return mirrorDelete(ctx, absTarget, entries, ign, s.dir)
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

// checkpointIgnore builds an ignoreMatcher from the checkpoint's root and
// nested .gitignore blobs (if any) plus built-in ignores, so mirror deletion
// respects only what the target checkpoint ignores.
func (s *Store) checkpointIgnore(entries []Entry) *ignoreMatcher {
	var rootLines []string
	var nested []Entry
	for _, e := range entries {
		if e.Mode == modeSymlink {
			continue
		}
		if e.Path == ".gitignore" {
			if data, err := s.readObject(e.Hash); err == nil {
				rootLines = strings.Split(string(data), "\n")
			}
		} else if strings.HasSuffix(e.Path, "/.gitignore") {
			nested = append(nested, e)
		}
	}
	ign := newIgnoreMatcher(rootLines)
	sort.Slice(nested, func(i, j int) bool { return nested[i].Path < nested[j].Path })
	for _, e := range nested {
		if data, err := s.readObject(e.Hash); err == nil {
			dirSlash := strings.TrimSuffix(e.Path, "/.gitignore")
			ign.addNested(dirSlash, strings.Split(string(data), "\n"))
		}
	}
	return ign
}

// ensureParentDirsSafe creates every parent directory component of relPath
// under absTarget, refusing symlink escapes and replacing blocking regular
// files with directories.
func ensureParentDirsSafe(absTarget, relPath string) error {
	dir := filepath.Dir(filepath.FromSlash(relPath))
	if dir == "." || dir == "" {
		return nil
	}
	cur := absTarget
	for part := range strings.SplitSeq(filepath.ToSlash(dir), "/") {
		if part == "" || part == "." {
			continue
		}
		if part == ".." {
			return fmt.Errorf("snapshot: path escapes target: %s", relPath)
		}
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		switch {
		case os.IsNotExist(err):
			if err := os.Mkdir(cur, dirPerm); err != nil {
				return err
			}
		case err != nil:
			return err
		case fi.Mode()&os.ModeSymlink != 0:
			return fmt.Errorf("snapshot: refusing to traverse symlink directory %s", cur)
		case !fi.IsDir():
			// File where a directory is needed in the checkpoint.
			if err := os.Remove(cur); err != nil {
				return err
			}
			if err := os.Mkdir(cur, dirPerm); err != nil {
				return err
			}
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
		if err := ensureParentDirsSafe(absTarget, e.Path); err != nil {
			return err
		}
		data, err := s.readObject(e.Hash)
		if err != nil {
			return fmt.Errorf("snapshot: read blob %s: %w", e.Hash, err)
		}
		// Handle directory -> file/symlink collision.
		if fi, lerr := os.Lstat(dst); lerr == nil && fi.IsDir() {
			if err := os.RemoveAll(dst); err != nil {
				return err
			}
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

// writeRegular writes a regular file atomically (temp + rename) with the
// entry's git mode.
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
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".snapshot-restore-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, perm); err != nil {
		return err
	}
	return os.Rename(tmpName, dst)
}

// RestorePath materializes a single file or directory from a snapshot into
// target. Single files preserve their relative path; directory contents are
// re-rooted under target. Mirror mode is only allowed when path is root.
func (s *Store) RestorePath(ctx context.Context, id, path, target string, opts RestoreOpts) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	s.maint.RLock()
	defer s.maint.RUnlock()
	s.restoring.Add(1)
	defer s.restoring.Add(-1)

	clean, rootMatch, err := cleanSubPath(path)
	if err != nil {
		return err
	}
	if opts.Mirror && !rootMatch {
		return errors.New("snapshot: RestoreOpts.Mirror is not supported on a sub-path (use Restore for full mirror)")
	}
	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	all, err := s.readTreeRecursive(m.Tree)
	if err != nil {
		return err
	}
	sel := selectPathEntries(all, clean, rootMatch)
	if len(sel) == 0 {
		return fmt.Errorf("snapshot: path %q not in snapshot %s", path, id)
	}
	return s.restoreEntries(ctx, sel, target, opts)
}

func selectPathEntries(all []Entry, clean string, rootMatch bool) []Entry {
	prefix := strings.TrimSuffix(clean, "/") + "/"
	var sel []Entry
	for _, e := range all {
		inDir := !rootMatch && len(e.Path) > len(prefix) && e.Path[:len(prefix)] == prefix
		if rootMatch || e.Path == clean || inDir {
			// Single file preserves its full path; directory contents are re-rooted.
			rel := e.Path
			if inDir {
				rel = e.Path[len(prefix):]
			}
			sel = append(sel, Entry{Path: rel, Mode: e.Mode, Hash: e.Hash, Size: e.Size})
		}
	}
	return sel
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
		ign := s.checkpointIgnore(entries)
		return mirrorDelete(ctx, absTarget, entries, ign, s.dir)
	}
	return nil
}

// mirrorDelete removes files (and now-empty dirs) in root not present in the snapshot.
// It checks ctx on every entry so a canceled restore stops walking instead of
// scanning the whole worktree to the end.
func mirrorDelete(ctx context.Context, root string, entries []Entry, ign *ignoreMatcher, excludeStoreDir string) error {
	_, err := mirrorDeleteCount(ctx, root, entries, ign, excludeStoreDir)
	return err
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
