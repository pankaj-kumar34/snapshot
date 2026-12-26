package snapshot

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// validateFolderID ensures a virtual root folder key is a single clean segment.
func validateFolderID(id string) error {
	if id == "" || id == "." || id == ".." {
		return fmt.Errorf("snapshot: invalid folder id %q", id)
	}
	if strings.ContainsAny(id, `/\`+"\x00") {
		return fmt.Errorf("snapshot: invalid folder id %q", id)
	}
	return nil
}

// execPermMask matches any executable bit on a POSIX file mode.
const execPermMask = 0o111

// resolveRoots validates and absolutizes all folder roots.
func resolveRoots(roots map[string]string) (abs map[string]string, ids []string, err error) {
	if len(roots) == 0 {
		return nil, nil, errors.New("snapshot: empty roots map")
	}
	abs = make(map[string]string, len(roots))
	ids = make([]string, 0, len(roots))
	for id, root := range roots {
		if err := validateFolderID(id); err != nil {
			return nil, nil, err
		}
		ar, err := resolveRoot(root)
		if err != nil {
			return nil, nil, err
		}
		abs[id] = ar
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return abs, ids, nil
}

// SnapshotRoots captures multiple workspace folders atomically as a single
// commit using a virtual root tree (<folderID>/<relPath>).
// Unlike Snapshot, when nothing changed it still returns the current head
// commit ID in Commit with Changed: false.
func (s *Store) SnapshotRoots(ctx context.Context, stream string, roots map[string]string) (*SnapshotResult, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	absRoots, ids, err := resolveRoots(roots)
	if err != nil {
		return nil, err
	}
	start := time.Now()

	s.maint.RLock()
	defer s.maint.RUnlock()
	return s.snapshotRootsLocked(ctx, stream, absRoots, ids, start)
}

// snapshotRootsLocked runs SnapshotRoots while the caller holds s.maint.RLock().
func (s *Store) snapshotRootsLocked(
	ctx context.Context, stream string, absRoots map[string]string, ids []string, start time.Time,
) (*SnapshotResult, error) {
	w := s.writerFor(stream)
	w.mu.Lock()
	defer w.mu.Unlock()

	oldEntries, cache, head, err := s.loadEntriesFor(w, stream)
	if err != nil {
		return nil, err
	}
	stamp := loadStamp(s.dir, stream)

	if w.rootIgns == nil {
		w.rootIgns = make(map[string]*cachedIgnore, len(ids))
	}
	var allEntries []Entry
	var totalSkipped int
	for _, id := range ids {
		ci := loadIgnoreCached(absRoots[id], w.rootIgns[id])
		w.rootIgns[id] = ci
		entries, skipped, err := scanRoot(absRoots[id], s.maxFileSize(), ci.matcher, s.dir)
		if err != nil {
			return nil, fmt.Errorf("snapshot: scan folder %s: %w", id, err)
		}
		totalSkipped += skipped
		for i := range entries {
			entries[i].Path = id + "/" + entries[i].Path
		}
		allEntries = append(allEntries, entries...)
	}
	sortEntries(allEntries)

	changed, err := s.captureChangedRoots(ctx, absRoots, oldEntries, allEntries, stamp)
	if err != nil {
		return nil, err
	}
	allEntries = dropVanished(allEntries)

	if head != "" && len(changed) == 0 && len(oldEntries) == len(allEntries) {
		m, merr := s.readCommitMetaStore(head)
		if merr == nil && sameSortedStrings(m.Roots, ids) {
			cache.replace(allEntries)
			//nolint:errcheck // best-effort cache save
			cache.saveIfDirty(s.dir, stream)
			advanceStamp(s.dir, stream, stamp, start.UnixNano(), cache.entries)
			w.cache, w.cacheHead = cache, head
			return &SnapshotResult{
				Commit:   head,
				Tree:     m.Tree,
				Parent:   head,
				Changed:  false,
				Skipped:  totalSkipped,
				Duration: time.Since(start),
			}, nil
		}
	}

	res, err := s.commitSnapshot(w, stream, oldEntries, allEntries, changed, totalSkipped, cache, start, ids)
	if err != nil {
		w.cache, w.cacheHead = nil, ""
		w.trees, w.treesHead = nil, ""
		return nil, err
	}
	advanceStamp(s.dir, stream, stamp, start.UnixNano(), cache.entries)
	w.cache, w.cacheHead = cache, res.Commit
	return res, nil
}

type rootReadJob struct {
	e       *Entry
	o       Entry
	root    string
	relPath string
	existed bool
}

// captureChangedRoots is captureChanged for virtual-root paths (<folderID>/<relPath>).
// Small batches run serially; larger batches use a bounded worker pool.
func (s *Store) captureChangedRoots(
	ctx context.Context, absRoots map[string]string, old, cur []Entry, stamp int64,
) (map[string]struct{}, error) {
	oldByPath := make(map[string]Entry, len(old))
	for _, e := range old {
		oldByPath[e.Path] = e
	}
	changed := map[string]struct{}{}
	var pending []rootReadJob
	for i := range cur {
		e := &cur[i]
		o, existed := oldByPath[e.Path]
		if reuseOrCapture(e, &o, existed, changed, stamp) {
			continue
		}
		folderID, relPath, ok := strings.Cut(e.Path, "/")
		if !ok {
			continue
		}
		root, rok := absRoots[folderID]
		if !rok {
			continue
		}
		pending = append(pending, rootReadJob{e: e, o: o, root: root, relPath: relPath, existed: existed})
	}
	if err := s.readRootEntriesParallel(ctx, pending); err != nil {
		return nil, err
	}
	for i := range pending {
		job := &pending[i]
		if job.e.Hash == "" {
			if job.existed {
				changed[job.e.Path] = struct{}{}
			}
			continue
		}
		if !job.existed || job.o.Hash != job.e.Hash || job.o.Mode != job.e.Mode {
			changed[job.e.Path] = struct{}{}
		}
	}
	markDeletions(old, cur, changed)
	return changed, nil
}

func (s *Store) readOneRootJob(job *rootReadJob) error {
	local := *job.e
	local.Path = job.relPath
	if err := s.readEntry(job.root, &local); err != nil {
		return err
	}
	local.Path = job.e.Path
	*job.e = local
	return nil
}

func (s *Store) readRootEntriesParallel(ctx context.Context, jobs []rootReadJob) error {
	return runParallel(ctx, jobs, s.readOneRootJob)
}

func sameSortedStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
