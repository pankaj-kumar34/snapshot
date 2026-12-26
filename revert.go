package snapshot

import (
	"context"
	//nolint:gosec // SHA-1 is mandated by the Git object format; not used for security.
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// RevertOpts controls incremental RevertRoots behavior.
type RevertOpts struct {
	// SaveCurrent takes a safety checkpoint of the current roots before
	// reverting so the user can undo the revert via RevertResult.RedoID.
	SaveCurrent bool
	// Stream names the stream on which the safety checkpoint is saved when
	// SaveCurrent is true.
	Stream string
}

// RevertResult summarizes an incremental revert.
type RevertResult struct {
	// RedoID is the safety checkpoint captured before reverting (empty when
	// SaveCurrent was false).
	RedoID string
	// Written is the number of files/symlinks created or updated.
	Written int
	// Deleted is the number of extra files removed.
	Deleted int
	// Skipped is the number of unchanged files left untouched (mtimes preserved).
	Skipped int
}

// splitVirtualEntries groups virtual-root entries by folderID.
func splitVirtualEntries(entries []Entry) map[string][]Entry {
	out := map[string][]Entry{}
	for _, e := range entries {
		id, rel, ok := strings.Cut(e.Path, "/")
		if !ok {
			continue
		}
		cp := e
		cp.Path = rel
		out[id] = append(out[id], cp)
	}
	return out
}

// fileMatchesEntry reports whether the file/symlink currently at dst matches
// entry e in both type/mode and content hash (without modifying disk).
func (s *Store) fileMatchesEntry(dst string, e *Entry) bool {
	fi, err := os.Lstat(dst)
	if err != nil {
		return false
	}
	if e.Mode == modeSymlink {
		if fi.Mode()&os.ModeSymlink == 0 {
			return false
		}
		target, err := os.Readlink(dst)
		if err != nil {
			return false
		}
		h, err := gitHash(kindBlob, []byte(target))
		return err == nil && h == e.Hash
	}
	if !fi.Mode().IsRegular() {
		return false
	}
	wantExec := e.Mode == modeExecutable
	gotExec := fi.Mode()&execPermMask != 0
	if wantExec != gotExec {
		return false
	}
	if maxSize := s.maxFileSize(); maxSize > 0 && fi.Size() > maxSize {
		return false
	}
	if e.Size > 0 && fi.Size() != e.Size {
		return false
	}
	f, err := openNoFollow(dst)
	if err != nil {
		return false
	}
	defer f.Close()
	// Stream directly into SHA-1 with no full-file heap allocation.
	//nolint:gosec // Git object IDs are SHA-1 by specification.
	h := sha1.New()
	fmt.Fprintf(h, "%s %d\x00", kindBlob, fi.Size())
	if _, err := io.Copy(h, f); err != nil {
		return false
	}
	return hex.EncodeToString(h.Sum(nil)) == e.Hash
}

// previewFolder computes revert diffs for one folder root.
func (s *Store) previewFolder(
	ctx context.Context, folderID, absRoot string, targetEntries []Entry,
) ([]DiffEntry, error) {
	if s.insideStore(absRoot) {
		return nil, errors.New("snapshot: refusing to preview inside the store itself")
	}
	keep := make(map[string]Entry, len(targetEntries))
	var out []DiffEntry
	for i := range targetEntries {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		e := &targetEntries[i]
		keep[e.Path] = *e
		dst := filepath.Join(absRoot, filepath.FromSlash(e.Path))
		fi, lerr := os.Lstat(dst)
		if os.IsNotExist(lerr) {
			out = append(out, DiffEntry{Path: folderID + "/" + e.Path, State: "A"})
			continue
		}
		if lerr != nil || fi.IsDir() || !s.fileMatchesEntry(dst, e) {
			out = append(out, DiffEntry{Path: folderID + "/" + e.Path, State: "M"})
		}
	}
	ign := s.checkpointIgnore(targetEntries)
	extras, err := findExtraFiles(ctx, absRoot, keep, ign, s.dir)
	if err != nil {
		return nil, err
	}
	for _, rel := range extras {
		out = append(out, DiffEntry{Path: folderID + "/" + rel, State: "D"})
	}
	return out, nil
}

// PreviewRevert returns a read-only diff showing what RevertRoots would change
// to bring roots back to commit id.
// State meanings: "A" = restore/create, "M" = overwrite, "D" = delete.
// Folders not present in the checkpoint are left untouched and omitted.
func (s *Store) PreviewRevert(ctx context.Context, id string, roots map[string]string) ([]DiffEntry, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	absRoots, _, err := resolveRoots(roots)
	if err != nil {
		return nil, err
	}
	s.maint.RLock()
	defer s.maint.RUnlock()

	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	all, err := s.readTreeRecursive(m.Tree)
	if err != nil {
		return nil, err
	}
	byFolder := splitVirtualEntriesWithRoots(all, m.Roots)
	var out []DiffEntry
	for folderID, targetEntries := range byFolder {
		absRoot, ok := absRoots[folderID]
		if !ok {
			continue
		}
		diffs, err := s.previewFolder(ctx, folderID, absRoot, targetEntries)
		if err != nil {
			return nil, err
		}
		out = append(out, diffs...)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// revertFolderEntries incrementally restores entries into absRoot and updates res.
func (s *Store) revertFolderEntries(ctx context.Context, absRoot string, entries []Entry, res *RevertResult) error {
	var toWrite []Entry
	for i := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		dst := filepath.Join(absRoot, filepath.FromSlash(entries[i].Path))
		if s.fileMatchesEntry(dst, &entries[i]) {
			res.Skipped++
			continue
		}
		toWrite = append(toWrite, entries[i])
	}
	if err := s.writeTreeEntries(ctx, absRoot, toWrite); err != nil {
		return err
	}
	res.Written += len(toWrite)

	ign := s.checkpointIgnore(entries)
	deleted, err := mirrorDeleteCount(ctx, absRoot, entries, ign, s.dir)
	res.Deleted += deleted
	return err
}

// invalidateStreamCache drops in-memory stat and tree caches for stream.
func (s *Store) invalidateStreamCache(stream string) {
	if stream == "" {
		return
	}
	w := s.writerFor(stream)
	w.mu.Lock()
	w.cache, w.cacheHead = nil, ""
	w.trees, w.treesHead = nil, ""
	w.mu.Unlock()
}

// RevertRoots incrementally restores every folder present in both commit id and
// roots. Unchanged files are skipped (preserving mtimes so IDEs/dev servers
// don't rebuild). Folders added after commit id are never deleted.
func (s *Store) RevertRoots(
	ctx context.Context, id string, roots map[string]string, opts RevertOpts,
) (*RevertResult, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	absRoots, ids, err := resolveRoots(roots)
	if err != nil {
		return nil, err
	}
	for _, absRoot := range absRoots {
		if s.insideStore(absRoot) {
			return nil, errors.New("snapshot: refusing to restore into the store itself")
		}
	}

	s.maint.RLock()
	defer s.maint.RUnlock()

	res := &RevertResult{}
	if opts.SaveCurrent && opts.Stream != "" {
		safety, err := s.snapshotRootsLocked(ctx, opts.Stream, absRoots, ids, time.Now())
		if err != nil {
			return nil, fmt.Errorf("snapshot: safety checkpoint before revert: %w", err)
		}
		res.RedoID = safety.Commit
	}

	s.restoring.Add(1)
	defer s.restoring.Add(-1)

	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	all, err := s.readTreeRecursive(m.Tree)
	if err != nil {
		return nil, err
	}
	byFolder := splitVirtualEntriesWithRoots(all, m.Roots)
	for _, fid := range sortedFolderKeys(byFolder) {
		absRoot, ok := absRoots[fid]
		if !ok {
			continue
		}
		if err := s.revertFolderEntries(ctx, absRoot, byFolder[fid], res); err != nil {
			return res, err
		}
	}
	s.invalidateStreamCache(opts.Stream)
	return res, nil
}

// splitVirtualEntriesWithRoots groups virtual-root entries by folderID and
// ensures every folder recorded in metaRoots is present (even if empty).
func splitVirtualEntriesWithRoots(entries []Entry, metaRoots []string) map[string][]Entry {
	out := splitVirtualEntries(entries)
	for _, id := range metaRoots {
		if _, ok := out[id]; !ok {
			out[id] = nil
		}
	}
	return out
}

func sortedFolderKeys(m map[string][]Entry) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// cleanSubPath validates and normalizes a relative path for RevertPath/RestorePath.
func cleanSubPath(relPath string) (clean string, rootMatch bool, err error) {
	clean = filepath.ToSlash(filepath.Clean(filepath.FromSlash(relPath)))
	rootMatch = relPath == "" || clean == "."
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", false, fmt.Errorf("snapshot: path escapes target: %s", relPath)
	}
	return clean, rootMatch, nil
}

// RevertPath restores a single file or directory from a virtual-root commit
// while preserving its full relative path under the folder root.
// It never deletes files outside relPath.
func (s *Store) RevertPath(
	ctx context.Context, id, folderID, relPath string, roots map[string]string,
) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := validateFolderID(folderID); err != nil {
		return err
	}
	root, ok := roots[folderID]
	if !ok {
		return fmt.Errorf("snapshot: folder %q not in roots", folderID)
	}
	absRoot, err := resolveRoot(root)
	if err != nil {
		return err
	}
	if s.insideStore(absRoot) {
		return errors.New("snapshot: refusing to restore into the store itself")
	}
	clean, rootMatch, err := cleanSubPath(relPath)
	if err != nil {
		return err
	}

	s.maint.RLock()
	defer s.maint.RUnlock()
	s.restoring.Add(1)
	defer s.restoring.Add(-1)

	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	all, err := s.readTreeRecursive(m.Tree)
	if err != nil {
		return err
	}
	entries, ok := splitVirtualEntries(all)[folderID]
	if !ok {
		return fmt.Errorf("snapshot: folder %q not in snapshot %s", folderID, id)
	}
	sel := selectEntriesInPlace(entries, clean, rootMatch)
	if len(sel) == 0 {
		return fmt.Errorf("snapshot: path %q not in folder %q of snapshot %s", relPath, folderID, id)
	}
	return s.writeTreeEntries(ctx, absRoot, sel)
}

func selectEntriesInPlace(entries []Entry, clean string, rootMatch bool) []Entry {
	prefix := strings.TrimSuffix(clean, "/") + "/"
	var sel []Entry
	for _, e := range entries {
		inDir := !rootMatch && strings.HasPrefix(e.Path, prefix)
		if rootMatch || e.Path == clean || inDir {
			sel = append(sel, e)
		}
	}
	return sel
}

// Fork creates a new stream pointing to commit fromID (for chat branching).
// Fails if newStream already exists.
func (s *Store) Fork(_ context.Context, fromID, newStream string) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := validateStreamName(newStream); err != nil {
		return err
	}
	s.maint.Lock()
	defer s.maint.Unlock()

	if _, err := s.readCommitMetaStore(fromID); err != nil {
		return fmt.Errorf("snapshot: fork source %s: %w", fromID, err)
	}
	if _, err := readRef(s.dir, newStream); err == nil {
		return fmt.Errorf("snapshot: stream %q already exists", newStream)
	}
	return writeRefDur(s.dir, newStream, fromID, s.dur)
}

// DeleteStream removes a stream's ref and cache files so the next GC reclaims
// objects reachable only from that stream. Surviving checkpoint IDs never change.
func (s *Store) DeleteStream(stream string) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if err := validateStreamName(stream); err != nil {
		return err
	}
	s.maint.Lock()
	defer s.maint.Unlock()

	removed := false
	if err := os.Remove(refPath(s.dir, stream)); err == nil {
		removed = true
	} else if !os.IsNotExist(err) {
		return err
	}
	_ = os.Remove(cachePath(s.dir, stream))
	_ = os.Remove(stampPath(s.dir, stream))

	s.mu.Lock()
	delete(s.writers, stream)
	s.mu.Unlock()

	if !removed {
		return ErrNotFound
	}
	return nil
}

// restoreIncremental incrementally mirror-restores a single-folder commit into
// root, skipping unchanged files (preserving mtimes) and invalidating stream's
// in-memory stat cache.
func (s *Store) restoreIncremental(ctx context.Context, stream, id, root string) (*RevertResult, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	absRoot, err := resolveRoot(root)
	if err != nil {
		return nil, err
	}
	if s.insideStore(absRoot) {
		return nil, errors.New("snapshot: refusing to restore into the store itself")
	}
	s.maint.RLock()
	defer s.maint.RUnlock()
	s.restoring.Add(1)
	defer s.restoring.Add(-1)

	m, err := s.readCommitMetaStore(id)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", id, err)
	}
	entries, err := s.readTreeRecursive(m.Tree)
	if err != nil {
		return nil, err
	}
	res := &RevertResult{}
	if err := s.revertFolderEntries(ctx, absRoot, entries, res); err != nil {
		return res, err
	}
	s.invalidateStreamCache(stream)
	return res, nil
}

// findExtraFiles returns slash-separated relative paths under root that are
// not in keep and not ignored (excluding excludeStoreDir).
func findExtraFiles(
	ctx context.Context, root string, keep map[string]Entry, ign *ignoreMatcher, excludeStoreDir string,
) ([]string, error) {
	resolvedStore := storeDirIfInsideRoot(root, excludeStoreDir)
	if ign == nil {
		ign = newIgnoreMatcher(nil)
	}
	var extras []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if isInsideDir(path, d, resolvedStore) {
			return filepath.SkipDir
		}
		rel, err := filepath.Rel(root, path)
		if err != nil || rel == "." {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if d.IsDir() {
			if ign.Match(relSlash, true) {
				return filepath.SkipDir
			}
			return nil
		}
		if ign.Match(relSlash, false) {
			return nil
		}
		if _, ok := keep[relSlash]; !ok {
			extras = append(extras, relSlash)
		}
		return nil
	})
	return extras, err
}

// mirrorDeleteCount removes files (and now-empty dirs) in root not present
// in entries, returning the count of deleted files.
func mirrorDeleteCount(
	ctx context.Context, root string, entries []Entry, ign *ignoreMatcher, excludeStoreDir string,
) (int, error) {
	keep := make(map[string]Entry, len(entries))
	for _, e := range entries {
		keep[e.Path] = e
	}
	resolvedStore := storeDirIfInsideRoot(root, excludeStoreDir)
	if ign == nil {
		ign = newIgnoreMatcher(nil)
	}
	var dirs []string
	deleted := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if isInsideDir(path, d, resolvedStore) {
			return filepath.SkipDir
		}
		rel, err := filepath.Rel(root, path)
		if err != nil || rel == "." {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if ign.Match(relSlash, d.IsDir()) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			dirs = append(dirs, path)
			return nil
		}
		if _, ok := keep[relSlash]; !ok {
			//nolint:gosec // store/target-controlled path; entries came from our own tree
			if err := os.Remove(path); err != nil {
				return err
			}
			deleted++
		}
		return nil
	})
	if err != nil {
		return deleted, err
	}
	return deleted, removeEmptyDirs(ctx, dirs)
}

// storeDirIfInsideRoot returns the symlink-resolved store path only when it
// lies inside root; otherwise "" so directory walks skip per-dir EvalSymlinks.
func storeDirIfInsideRoot(root, excludeStoreDir string) string {
	if excludeStoreDir == "" {
		return ""
	}
	resolvedStore := resolveExisting(excludeStoreDir)
	resolvedRoot := resolveExisting(root)
	if resolvedStore == resolvedRoot || strings.HasPrefix(resolvedStore, resolvedRoot+string(filepath.Separator)) {
		return resolvedStore
	}
	return ""
}

func isInsideDir(path string, d fs.DirEntry, resolvedStore string) bool {
	if resolvedStore == "" || !d.IsDir() {
		return false
	}
	resolved := resolveExisting(path)
	return resolved == resolvedStore || strings.HasPrefix(resolved, resolvedStore+string(filepath.Separator))
}

func removeEmptyDirs(ctx context.Context, dirs []string) error {
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })
	for _, d := range dirs {
		if err := ctx.Err(); err != nil {
			return err
		}
		_ = os.Remove(d)
	}
	return nil
}
