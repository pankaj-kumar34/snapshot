package snapshot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SnapshotResult reports the outcome of a Snapshot call.
// SnapshotResult reports the outcome of a Snapshot call.
//
//nolint:revive // exported name is part of the public API; snapshot.SnapshotResult reads fine
type SnapshotResult struct {
	// Commit is the snapshot id (Git commit hash).
	// For Snapshot, empty means nothing changed; for SnapshotRoots, it always
	// holds the valid head commit ID (check Changed instead).
	Commit string
	// Tree is the root tree hash.
	Tree string
	// Parent is the previous head commit for the stream, if any.
	Parent string
	// Changed reports whether a new commit was created.
	Changed bool
	// FilesChanged and BytesChanged summarize the diff vs the parent.
	FilesChanged int
	BytesChanged int64
	// Skipped is the count of files not captured (too large or irregular).
	Skipped int
	// Duration is how long the snapshot took.
	Duration time.Duration
}

// Snapshot captures the current state of root as a new snapshot for stream id.
// Only files whose stat changed since the last snapshot are re-read and
// re-hashed. If nothing changed, the existing head is returned unchanged.
func (s *Store) Snapshot(ctx context.Context, stream, root string) (*SnapshotResult, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	start := time.Now()

	s.maint.RLock()
	defer s.maint.RUnlock()
	w := s.writerFor(stream)
	w.mu.Lock()
	defer w.mu.Unlock()

	absRoot, err := resolveRoot(root)
	if err != nil {
		return nil, err
	}

	oldEntries, cache, head, err := s.loadEntriesFor(w, stream)
	if err != nil {
		return nil, err
	}
	stamp := loadStamp(s.dir, stream)
	w.ign = loadIgnoreCached(absRoot, w.ign)
	newEntries, skipped, err := scanRoot(absRoot, s.maxFileSize(), w.ign.matcher, s.dir)
	if err != nil {
		return nil, err
	}
	changed, err := s.captureChanged(ctx, absRoot, oldEntries, newEntries, stamp)
	if err != nil {
		return nil, err
	}
	newEntries = dropVanished(newEntries)

	if head != "" && len(changed) == 0 && len(oldEntries) == len(newEntries) {
		// Nothing changed: refresh the cached stats (mtimes may have advanced)
		// and let the racy stamp move on so re-read entries settle.
		cache.replace(newEntries)
		//nolint:errcheck // best-effort cache save; a miss only costs a full re-hash
		cache.saveIfDirty(s.dir, stream)
		advanceStamp(s.dir, stream, stamp, start.UnixNano(), cache.entries)
		w.cache, w.cacheHead = cache, head
		return &SnapshotResult{Duration: time.Since(start)}, nil
	}

	res, err := s.commitSnapshot(w, stream, oldEntries, newEntries, changed, skipped, cache, start, nil)
	if err != nil {
		w.cache, w.cacheHead = nil, ""
		w.trees, w.treesHead = nil, ""
		return nil, err
	}
	advanceStamp(s.dir, stream, stamp, start.UnixNano(), cache.entries)
	w.cache, w.cacheHead = cache, res.Commit
	return res, nil
}

// resolveRoot validates and absolutizes the snapshot root.
func resolveRoot(root string) (string, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("snapshot: resolve root: %w", err)
	}
	if fi, err := os.Stat(absRoot); err != nil || !fi.IsDir() {
		return "", fmt.Errorf("snapshot: root %q is not a directory", root)
	}
	return absRoot, nil
}

// commitSnapshot writes changed blobs, the tree, commit, and ref, then
// refreshes the stat-cache.
func (s *Store) commitSnapshot(
	w *streamWriter, stream string, oldEntries, newEntries []Entry,
	changed map[string]struct{}, skipped int, cache *statCache, start time.Time, rootIDs []string,
) (*SnapshotResult, error) {
	if err := s.writeChangedBlobs(newEntries); err != nil {
		return nil, err
	}
	entries := stripContent(newEntries)
	parent := ""
	if head, err := readRef(s.dir, stream); err == nil {
		parent = head
	}
	known, dirty := map[string]string{}, map[string]struct{}(nil)
	if w.trees != nil && parent != "" && w.treesHead == parent {
		known, dirty = w.trees, dirtyDirs(changed)
		// Evict dirty dirs upfront; any dir that still has entries is
		// re-inserted by writeTree, while deleted dirs stay evicted.
		for d := range dirty {
			delete(known, d)
		}
	}
	treeHash, err := s.writeTreeSorted(entries, known, dirty)
	if err != nil {
		w.trees, w.treesHead = nil, ""
		return nil, wrapCommitErr(err)
	}
	bc := bytesChangedOf(changed, oldEntries, entries)
	commitHash, err := s.writeCommit(stream, treeHash, parent, len(changed), bc, rootIDs)
	if err != nil {
		return nil, wrapCommitErr(err)
	}
	if err := writeRefDur(s.dir, stream, commitHash, s.dur); err != nil {
		return nil, wrapCommitErr(err)
	}
	w.trees, w.treesHead = known, commitHash
	cache.replace(entries)
	//nolint:errcheck // best-effort cache save; a miss only costs a full re-hash
	cache.saveIfDirty(s.dir, stream)
	return &SnapshotResult{
		Commit:       commitHash,
		Tree:         treeHash,
		Parent:       parent,
		Changed:      true,
		FilesChanged: len(changed),
		BytesChanged: bc,
		Skipped:      skipped,
		Duration:     time.Since(start),
	}, nil
}

// writeChangedBlobs persists every entry that captured fresh content.
func (s *Store) writeChangedBlobs(newEntries []Entry) error {
	for i := range newEntries {
		e := &newEntries[i]
		if e.Content == nil {
			continue // unchanged, blob already in store
		}
		hash, err := s.writeObjectWithHash(kindBlob, e.Content, e.Hash)
		if err != nil {
			return wrapCommitErr(err)
		}
		if hash != e.Hash {
			return errors.New("snapshot: content hash mismatch")
		}
	}
	return nil
}

func wrapCommitErr(err error) error {
	return fmt.Errorf("snapshot: commit: %w", err)
}

func bytesChangedOf(changed map[string]struct{}, old, now []Entry) int64 {
	if len(changed) == 0 {
		return 0
	}
	var sum int64
	found := make(map[string]struct{}, len(changed))
	for i := range now {
		if _, ok := changed[now[i].Path]; ok {
			sum += now[i].Size
			found[now[i].Path] = struct{}{}
			if len(found) == len(changed) {
				return sum
			}
		}
	}
	for i := range old {
		if _, ok := changed[old[i].Path]; ok {
			if _, seen := found[old[i].Path]; !seen {
				sum += old[i].Size
				found[old[i].Path] = struct{}{}
				if len(found) == len(changed) {
					return sum
				}
			}
		}
	}
	return sum
}

func (s *Store) writerFor(stream string) *streamWriter {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.writers[stream]
	if !ok {
		w = &streamWriter{name: stream}
		s.writers[stream] = w
	}
	return w
}

func (s *Store) maxFileSize() int64 { return s.maxFile }

// loadEntriesFor returns the previous entries for a stream and a usable cache.
// If the cache is missing or corrupt but a parent commit exists, entries are
// recovered by walking the parent tree (full-scan fallback).
func (s *Store) loadEntriesFor(w *streamWriter, stream string) ([]Entry, *statCache, string, error) {
	head, err := readRef(s.dir, stream)
	if err != nil {
		head = ""
	}
	cache := w.cache
	if cache == nil || head == "" || w.cacheHead != head {
		cache = loadStatCache(s.dir, stream)
		if head != "" && !cache.valid {
			m, err := s.readCommitMetaStore(head)
			if err != nil {
				return nil, cache, head, err
			}
			entries, err := s.readTreeWithSizes(m.Tree)
			if err != nil {
				return nil, cache, head, err
			}
			cache.resetWith(entries)
		}
	}
	out := make([]Entry, 0, len(cache.entries))
	for _, e := range cache.entries {
		out = append(out, e)
	}
	return out, cache, head, nil
}

// scanRoot stats every regular file under root (gitignore-aware).
// Symlinks are captured git-style (mode 120000, blob = link target).
// excludeStoreDir, if non-empty, is always skipped even if not in .gitignore.
func scanRoot(root string, maxFileSize int64, ign *ignoreMatcher, excludeStoreDir string) ([]Entry, int, error) {
	var entries []Entry
	var skipped int
	resolvedStore := storeDirIfInsideRoot(root, excludeStoreDir)
	sc := &scanContext{root: root, maxFileSize: maxFileSize, ign: ign.clone(), storeDir: resolvedStore}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrPermission) {
				return nil
			}
			return err
		}
		if sc.storeDir != "" && d.IsDir() {
			if resolved := resolveExisting(path); resolved == sc.storeDir ||
				strings.HasPrefix(resolved, sc.storeDir+string(filepath.Separator)) {
				return filepath.SkipDir
			}
		}
		rel, rerr := filepath.Rel(sc.root, path)
		if rerr != nil {
			//nolint:nilerr // skip unresolvable paths; capture is best-effort
			return nil
		}
		return sc.handleEntry(&entries, &skipped, path, d, rel)
	})
	sortEntries(entries)
	return entries, skipped, err
}

// sortEntries orders entries by path for deterministic tree serialization.
func sortEntries(entries []Entry) {
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
}

// scanContext carries scanRoot state into the walk callback.
type scanContext struct {
	root        string
	maxFileSize int64
	ign         *ignoreMatcher
	storeDir    string
}

// handleEntry classifies and captures one filesystem entry during the walk.
func (sc *scanContext) handleEntry(
	entries *[]Entry, skipped *int, path string, d fs.DirEntry, rel string,
) error {
	relSlash := filepath.ToSlash(rel)
	if relSlash != "." && sc.ign.Match(relSlash, d.IsDir()) {
		if d.IsDir() {
			return filepath.SkipDir
		}
		return nil
	}
	if d.IsDir() {
		if relSlash != "." {
			if data, err := os.ReadFile(filepath.Join(path, ".gitignore")); err == nil {
				sc.ign.addNested(relSlash, strings.Split(string(data), "\n"))
			}
		}
		return nil
	}
	info, ierr := d.Info()
	if ierr != nil {
		//nolint:nilerr // skip entries that vanish mid-walk; best-effort
		return nil
	}
	if d.Type()&fs.ModeSymlink != 0 {
		return sc.handleSymlink(entries, path, d, rel, info)
	}
	if !d.Type().IsRegular() {
		return nil
	}
	if sc.maxFileSize > 0 && info.Size() > sc.maxFileSize {
		*skipped++
		return nil
	}
	mode := modeFile
	if info.Mode()&0o111 != 0 {
		mode = modeExecutable
	}
	ctime, ino := fileIdentity(path, info)
	*entries = append(*entries, Entry{
		Path:  filepath.ToSlash(rel),
		Mode:  mode,
		Size:  info.Size(),
		MTime: info.ModTime().UnixNano(),
		CTime: ctime,
		Ino:   ino,
	})
	return nil
}

// handleSymlink captures a symlink entry git-style (mode 120000,
// blob content = link target).
func (sc *scanContext) handleSymlink(
	entries *[]Entry, path string, d fs.DirEntry, rel string, info fs.FileInfo,
) error {
	target, lerr := os.Readlink(path)
	if lerr != nil {
		//nolint:nilerr // skip dangling links vanishing mid-walk
		return nil
	}
	data := []byte(target)
	hash, herr := gitHash(kindBlob, data)
	if herr != nil {
		//nolint:nilerr // skip on hash failure; next snapshot retries
		return nil
	}
	_ = d
	ctime, ino := fileIdentity(path, info)
	*entries = append(*entries, Entry{
		Path:    filepath.ToSlash(rel),
		Mode:    modeSymlink,
		Hash:    hash,
		Size:    int64(len(target)),
		MTime:   info.ModTime().UnixNano(),
		CTime:   ctime,
		Ino:     ino,
		Content: data,
	})
	return nil
}

// captureChanged reads and hashes only files whose stat differs from old.
// Files whose size, mode, mtime, ctime and inode all match the previous
// snapshot are assumed unchanged: their cached hash is reused without reading
// content. Files whose timestamps are not older than the snapshot that cached
// them (the "racy clean" case: the file may have been rewritten inside the same
// clock tick) are always re-read.
// It mutates newEntries in place, filling Hash (and Content for changed
// files). Returns the set of changed paths.
func (s *Store) captureChanged(
	ctx context.Context, root string, old, cur []Entry, stamp int64,
) (map[string]struct{}, error) {
	oldByPath := make(map[string]Entry, len(old))
	for _, e := range old {
		oldByPath[e.Path] = e
	}
	changed := map[string]struct{}{}

	// Partition: stat-cache hits are reused inline; the rest go to the pool.
	var pending []readJob
	for i := range cur {
		e := &cur[i]
		o, existed := oldByPath[e.Path]
		if reuseOrCapture(e, &o, existed, changed, stamp) {
			continue
		}
		pending = append(pending, readJob{e: e, o: o, existed: existed})
	}
	if err := s.readEntriesParallel(ctx, root, pending); err != nil {
		return nil, err
	}
	for _, job := range pending {
		e := job.e
		if e.Hash == "" { // vanished mid-snapshot
			if job.existed {
				changed[e.Path] = struct{}{} // now a deletion
			}
			continue
		}
		if !job.existed || job.o.Hash != e.Hash || job.o.Mode != e.Mode {
			changed[e.Path] = struct{}{}
		}
	}
	markDeletions(old, cur, changed)
	return changed, nil
}

// dropVanished removes entries whose file disappeared before it could be read
// (Hash left empty by readEntry). Every successfully captured entry has a hash.
func dropVanished(entries []Entry) []Entry {
	out := entries[:0]
	for _, e := range entries {
		if e.Hash != "" {
			out = append(out, e)
		}
	}
	return out
}

// readJob pairs a pending entry with its previous state.
type readJob struct {
	e       *Entry
	o       Entry
	existed bool
}

// readEntry reads, hashes and stores one file's blob; content is not retained.
// It opens without following symlinks, re-stats via the open descriptor to
// prevent TOCTOU metadata drift or maxFileSize bypass, and updates e in place.
func (s *Store) readEntry(root string, e *Entry) error {
	full := filepath.Join(root, filepath.FromSlash(e.Path))
	f, err := openNoFollow(full)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			// File vanished between the scan and the read (concurrent
			// delete). Leave Hash empty; the caller drops the entry.
			e.Hash = ""
			return nil
		}
		return fmt.Errorf("snapshot: read %s: %w", e.Path, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("snapshot: stat %s: %w", e.Path, err)
	}
	if !info.Mode().IsRegular() {
		e.Hash = ""
		return nil
	}
	maxSize := s.maxFileSize()
	if maxSize > 0 && info.Size() > maxSize {
		e.Hash = ""
		return nil
	}
	var data []byte
	if maxSize > 0 {
		data, err = io.ReadAll(io.LimitReader(f, maxSize+1))
		if err != nil {
			return fmt.Errorf("snapshot: read %s: %w", e.Path, err)
		}
		if int64(len(data)) > maxSize {
			e.Hash = ""
			return nil
		}
	} else {
		data, err = io.ReadAll(f)
		if err != nil {
			return fmt.Errorf("snapshot: read %s: %w", e.Path, err)
		}
	}
	hash, err := gitHash(kindBlob, data)
	if err != nil {
		return err
	}
	// Persist the blob right away so only the files currently being
	// processed are held in memory (not the whole batch of changes).
	stored, err := s.writeObjectWithHash(kindBlob, data, hash)
	if err != nil {
		return wrapCommitErr(err)
	}
	if stored != hash {
		return errors.New("snapshot: content hash mismatch")
	}
	ctime, ino := fileIdentity(full, info)
	mode := modeFile
	if info.Mode()&0o111 != 0 {
		mode = modeExecutable
	}
	e.Mode = mode
	e.Size = int64(len(data))
	e.MTime = info.ModTime().UnixNano()
	e.CTime = ctime
	e.Ino = ino
	e.Hash = hash
	return nil
}

// readEntriesParallel reads+hashes entries with a bounded worker pool.
// Small batches run serially (pool overhead dominates below ~8 files).
// On error or cancellation the pool drains and the first error wins.
func (s *Store) readEntriesParallel(ctx context.Context, root string, jobs []readJob) error {
	if len(jobs) == 0 {
		return nil
	}
	if len(jobs) < parallelHashThreshold {
		return s.readEntriesSerial(ctx, root, jobs)
	}
	workers := defaultHashWorkers
	if n := runtime.NumCPU(); n < workers {
		workers = n
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	work := make(chan readJob)
	errCh := make(chan error, 1)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Go(func() {
			for j := range work {
				if ctx.Err() != nil {
					continue // drain; error reported below
				}
				if err := s.readEntry(root, j.e); err != nil {
					select {
					case errCh <- err:
						cancel()
					default:
					}
				}
			}
		})
	}
	feedDone := make(chan struct{})
	go func() {
		defer close(feedDone)
		for _, j := range jobs {
			select {
			case work <- j:
			case <-ctx.Done():
				close(work)
				return
			}
		}
		close(work)
	}()
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
	}
	<-feedDone
	return ctx.Err()
}

// reuseOrCapture short-circuits symlinks and stat-cache hits; returns true
// when the entry was fully handled. stamp is the time the cached snapshot
// started (UnixNano, 0 = unknown) and is used for the racy-clean check.
func reuseOrCapture(e, o *Entry, existed bool, changed map[string]struct{}, stamp int64) bool {
	if e.Mode != modeSymlink {
		if existed && statUnchanged(o, e) && !racyClean(o, stamp) && o.Hash != "" {
			e.Hash = o.Hash // stat-cache hit: skip the read
			return true
		}
		return false
	}
	// Symlink: scanRoot already filled Hash+Content from Readlink.
	if e.Hash == "" {
		return false
	}
	if !existed || o.Hash != e.Hash || o.Mode != e.Mode {
		changed[e.Path] = struct{}{}
	}
	return true
}

// statUnchanged reports whether every stat field in the cache identity still
// matches the freshly scanned entry. A difference in any of them means the file
// must be re-read and re-hashed.
func statUnchanged(old, cur *Entry) bool {
	return old.Size == cur.Size && old.Mode == cur.Mode && old.MTime == cur.MTime &&
		old.CTime == cur.CTime && old.Ino == cur.Ino
}

// racyClean reports whether a stat-cache hit may be stale because the file's
// timestamps are not older than the snapshot that cached it: the content could
// have been rewritten inside the same timestamp tick as the cached read.
// Such entries are re-hashed instead of trusted (git's "racy clean" rule).
func racyClean(o *Entry, stamp int64) bool {
	if stamp == 0 {
		return false // no stamp recorded
	}
	return o.MTime >= stamp || (o.CTime != 0 && o.CTime >= stamp)
}

// markDeletions records paths present before but absent now.
func markDeletions(old, cur []Entry, changed map[string]struct{}) {
	seen := make(map[string]bool, len(cur))
	for _, e := range cur {
		seen[e.Path] = true
	}
	for _, e := range old {
		if !seen[e.Path] {
			changed[e.Path] = struct{}{}
		}
	}
}

// stripContent drops in-memory file content, keeping only metadata.
func stripContent(entries []Entry) []Entry {
	out := make([]Entry, len(entries))
	copy(out, entries)
	for i := range out {
		out[i].Content = nil
	}
	return out
}

// writeCommit serializes and stores a commit object.
func (s *Store) writeCommit(
	stream, tree, parent string, filesChanged int, bytesChanged int64, rootIDs []string,
) (string, error) {
	return s.writeCommitAt(stream, tree, parent, filesChanged, bytesChanged, time.Now(), rootIDs)
}

// writeCommitAt is writeCommit with an explicit commit time (used by Prune to
// preserve the original timestamps of rewritten commits).
func (s *Store) writeCommitAt(
	stream, tree, parent string, filesChanged int, bytesChanged int64, at time.Time, rootIDs []string,
) (string, error) {
	now := at.UTC()
	var buf bytes.Buffer
	buf.WriteString("tree ")
	buf.WriteString(tree)
	buf.WriteString("\n")
	if parent != "" {
		buf.WriteString("parent ")
		buf.WriteString(parent)
		buf.WriteString("\n")
	}
	ts := now.Unix()
	fmt.Fprintf(&buf, "author snapshot <snapshot@localhost> %d +0000\n", ts)
	fmt.Fprintf(&buf, "committer snapshot <snapshot@localhost> %d +0000\n\n", ts)
	fmt.Fprintf(&buf, "snapshot\n\nSnapshot-Stream: %s\n", stream)
	fmt.Fprintf(&buf, "Snapshot-Files-Changed: %d\n", filesChanged)
	fmt.Fprintf(&buf, "Snapshot-Bytes-Changed: %d\n", bytesChanged)
	if len(rootIDs) > 0 {
		fmt.Fprintf(&buf, "Snapshot-Roots: %s\n", strings.Join(rootIDs, ","))
	}
	return s.writeObject(kindCommit, buf.Bytes())
}

// CommitMeta carries parsed commit metadata.
type CommitMeta struct {
	Hash         string
	Tree         string
	Parent       string
	Stream       string
	Time         time.Time
	FilesChanged int
	BytesChanged int64
	Roots        []string
}

// readCommitMetaStore reads commit metadata through the pack-aware object
// path (loose, then pack, then alternates).
func (s *Store) readCommitMetaStore(hash string) (*CommitMeta, error) {
	payload, err := s.readObject(hash)
	if err != nil {
		return nil, err
	}
	// readObject strips the "commit <size>\0" framing, so payload starts at
	// the header lines.
	return parseCommitPayload(hash, append([]byte("commit \x00"), payload...))
}

// parseCommitPayload decodes a full git-framed commit object.
func parseCommitPayload(hash string, framed []byte) (*CommitMeta, error) {
	payload := framed
	i := bytesIndexByte(payload, 0)
	if i >= 0 {
		payload = payload[i+1:]
	}
	m := &CommitMeta{Hash: hash, Time: time.Time{}}
	inBody := false
	for line := range strings.SplitSeq(string(payload), "\n") {
		if line == "" {
			inBody = true
			continue
		}
		if !inBody {
			switch {
			case strings.HasPrefix(line, "tree "):
				m.Tree = strings.TrimPrefix(line, "tree ")
			case strings.HasPrefix(line, "parent "):
				m.Parent = strings.TrimPrefix(line, "parent ")
			case strings.HasPrefix(line, "author "):
				m.Time = parseGitTimestamp(line)
			}
			continue
		}
		switch {
		case strings.HasPrefix(line, "Snapshot-Stream: "):
			m.Stream = strings.TrimPrefix(line, "Snapshot-Stream: ")
		case strings.HasPrefix(line, "Snapshot-Files-Changed: "):
			if n, err := strconv.Atoi(strings.TrimPrefix(line, "Snapshot-Files-Changed: ")); err == nil {
				m.FilesChanged = n
			}
		case strings.HasPrefix(line, "Snapshot-Bytes-Changed: "):
			if n, err := strconv.ParseInt(strings.TrimPrefix(line, "Snapshot-Bytes-Changed: "), 10, 64); err == nil {
				m.BytesChanged = n
			}
		case strings.HasPrefix(line, "Snapshot-Roots: "):
			raw := strings.TrimSpace(strings.TrimPrefix(line, "Snapshot-Roots: "))
			if raw != "" {
				m.Roots = strings.Split(raw, ",")
			}
		}
	}
	return m, nil
}

// readEntriesSerial processes jobs one at a time.
func (s *Store) readEntriesSerial(ctx context.Context, root string, jobs []readJob) error {
	for _, j := range jobs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.readEntry(root, j.e); err != nil {
			return err
		}
	}
	return nil
}

// parseGitTimestamp extracts the Unix seconds from a git "author name <email> ts tz" line.
func parseGitTimestamp(line string) time.Time {
	lt := strings.LastIndex(line, ">")
	if lt < 0 || lt+1 >= len(line) {
		return time.Time{}
	}
	fields := strings.Fields(line[lt+1:])
	if len(fields) == 0 {
		return time.Time{}
	}
	secs, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.Unix(secs, 0).UTC()
}
