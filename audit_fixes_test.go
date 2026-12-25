package snapshot

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestInitialStampIsWrittenOnFreshStream(t *testing.T) {
	s, work := testStore(t)
	ctx := context.Background()
	writeFile(t, work, "a.txt", "hello")
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	if stamp := loadStamp(s.dir, "main"); stamp == 0 {
		t.Fatal("expected initial racy-clean stamp to be written on fresh stream")
	}
}

func TestMissingStatCacheRecoversFromParentTree(t *testing.T) {
	s, work := testStore(t)
	ctx := context.Background()
	writeFile(t, work, "a.txt", "hello")
	r1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Commit == "" {
		t.Fatal("first snapshot must commit")
	}
	// Delete the stat-cache and drop the in-memory cache to simulate restart.
	if err := os.Remove(cachePath(s.dir, "main")); err != nil {
		t.Fatal(err)
	}
	w := s.writerFor("main")
	w.mu.Lock()
	w.cache, w.cacheHead = nil, ""
	w.mu.Unlock()

	r2, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if r2.Commit != "" {
		t.Fatalf("expected no-op after stat-cache deletion, got commit %s (files=%d)", r2.Commit, r2.FilesChanged)
	}
}

func TestRestorePathRoot(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	storeDir := filepath.Join(t.TempDir(), ".snapshot")

	s, err := Open(storeDir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	data := []byte("root-restore\n")
	writeFile(t, work, "a.txt", string(data))
	writeFile(t, work, "x", "tiny")
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}

	for _, p := range []string{"", "."} {
		out := t.TempDir()
		if err := s.RestorePath(ctx, res.Commit, p, out, RestoreOpts{}); err != nil {
			t.Fatalf("RestorePath(%q): %v", p, err)
		}
		got, err := os.ReadFile(filepath.Join(out, "a.txt"))
		if err != nil || string(got) != string(data) {
			t.Fatalf("RestorePath(%q) a.txt = %q, err=%v", p, got, err)
		}
		gotX, err := os.ReadFile(filepath.Join(out, "x"))
		if err != nil || string(gotX) != "tiny" {
			t.Fatalf("RestorePath(%q) x = %q, err=%v", p, gotX, err)
		}
	}
}

func TestRestoreReplacesSymlinkAndDowngradesMode(t *testing.T) {
	s, work := testStore(t)
	ctx := context.Background()
	writeFile(t, work, "f.txt", "safe-content")
	r1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}

	outside := filepath.Join(t.TempDir(), "victim.txt")
	if err := os.WriteFile(outside, []byte("untouched"), filePerm); err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	dst := filepath.Join(target, "f.txt")
	if err := os.Symlink(outside, dst); err != nil {
		t.Fatal(err)
	}

	if err := s.Restore(ctx, r1.Commit, target, RestoreOpts{Force: true}); err != nil {
		t.Fatal(err)
	}
	victim, err := os.ReadFile(outside)
	if err != nil {
		t.Fatal(err)
	}
	if string(victim) != "untouched" {
		t.Fatalf("symlink target was overwritten: %q", victim)
	}
	fi, err := os.Lstat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		t.Fatal("expected symlink to be replaced with regular file")
	}

	// Verify 0755 -> 0644 permission downgrade.
	if err := os.Chmod(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := s.Restore(ctx, r1.Commit, target, RestoreOpts{Force: true}); err != nil {
		t.Fatal(err)
	}
	fi, err = os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm()&0o111 != 0 {
		t.Fatalf("expected non-executable mode, got %o", fi.Mode().Perm())
	}
}

func TestTruncatedStructuresDoNotPanic(t *testing.T) {
	s, _ := testStore(t)

	// Truncated tree payload (only 5 bytes after NUL instead of 20).
	badTree := []byte("100644 a.txt\x0012345")
	treeHash, err := s.writeObject(kindTree, badTree)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.readTreeRecursive(treeHash); err == nil {
		t.Fatal("expected error reading truncated tree")
	}
	if err := s.markTreeHierarchy(treeHash, map[string]bool{}); err != nil {
		t.Fatalf("markTreeHierarchy unexpected error: %v", err)
	}

	// Truncated pack idx claiming 10 entries.
	idxPath := filepath.Join(t.TempDir(), "pack-bad.idx")
	raw := make([]byte, 8+packIdxFanoutCount*4+10)
	copy(raw[:4], "\xfftOc")
	binary.BigEndian.PutUint32(raw[4:8], 2)
	binary.BigEndian.PutUint32(raw[8+(packIdxFanoutCount-1)*4:], 10)
	if err := os.WriteFile(idxPath, raw, filePerm); err != nil {
		t.Fatal(err)
	}
	if _, err := openPackReader("missing.pack", idxPath); err == nil {
		t.Fatal("expected error for truncated pack idx")
	}

	// Short/empty hashes do not panic.
	if s.objectExists("") || s.objectExists("a") {
		t.Fatal("short hash should not exist")
	}
	if _, err := s.readObject(""); err == nil {
		t.Fatal("expected error reading empty hash")
	}
}

func TestHarnessRollbackPathEmptyStream(t *testing.T) {
	work := t.TempDir()
	h, err := NewHarness(work, HarnessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err := h.RollbackPath(context.Background(), "", "a.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestDiffLinesLCSPrefixSuffixTrim(t *testing.T) {
	oldLines := []string{"h1", "h2", "old", "t1", "t2"}
	newLines := []string{"h1", "h2", "new", "t1", "t2"}
	got := diffLinesLCS(oldLines, newLines)
	want := []LineChange{
		{Kind: ' ', Text: "h1"},
		{Kind: ' ', Text: "h2"},
		{Kind: '-', Text: "old"},
		{Kind: '+', Text: "new"},
		{Kind: ' ', Text: "t1"},
		{Kind: ' ', Text: "t2"},
	}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d (%+v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("diff[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestHarnessOptionsZeroValues(t *testing.T) {
	work := t.TempDir()
	h, err := NewHarness(work, HarnessOptions{Durability: DurabilityAlways, MaxFileSize: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if h.store.dur != DurabilityAlways {
		t.Fatalf("durability = %v, want DurabilityAlways", h.store.dur)
	}
	if h.store.maxFile != 0 {
		t.Fatalf("maxFile = %d, want 0 (unlimited)", h.store.maxFile)
	}
}

func TestIgnoreDoubleStarAndUTF8(t *testing.T) {
	m := newIgnoreMatcher([]string{"a/**/b.txt", "café.txt"})
	for _, p := range []string{"a/b.txt", "a/x/b.txt", "a/x/y/b.txt", "café.txt"} {
		if !m.Match(p, false) {
			t.Errorf("expected %q to be ignored", p)
		}
	}
	if m.Match("a/c.txt", false) {
		t.Error("expected a/c.txt not to be ignored")
	}
}

func TestWalkDirsFromRespectsRootIgnores(t *testing.T) {
	root := t.TempDir()
	nm := filepath.Join(root, "node_modules")
	sub := filepath.Join(nm, "pkg")
	if err := os.MkdirAll(sub, dirPerm); err != nil {
		t.Fatal(err)
	}
	var visited []string
	err := walkDirsFrom(root, nm, newIgnoreMatcher(nil), func(dir string) error {
		visited = append(visited, dir)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(visited) != 0 {
		t.Fatalf("expected node_modules to be skipped, visited %v", visited)
	}
}

func TestBinaryStatCacheRoundTripAndLegacyJSONL(t *testing.T) {
	s, work := testStore(t)
	ctx := context.Background()
	writeFile(t, work, "a.txt", "hello")
	writeFile(t, work, "dir/b.txt", "world")
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(cachePath(s.dir, "main"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(data, []byte(statCacheMagic)) {
		t.Fatalf("expected binary statcache magic %q, got %q", statCacheMagic, data[:min(4, len(data))])
	}
	loaded := loadStatCache(s.dir, "main")
	if !loaded.valid || len(loaded.entries) != 2 {
		t.Fatalf("loaded binary cache valid=%v len=%d", loaded.valid, len(loaded.entries))
	}

	// Verify legacy JSONL format still loads cleanly.
	legacy := `{"Path":"a.txt","Mode":"100644","Hash":"` + loaded.entries["a.txt"].Hash + `","Size":5}` + "\n"
	if err := os.WriteFile(cachePath(s.dir, "main"), []byte(legacy), filePerm); err != nil {
		t.Fatal(err)
	}
	loadedLegacy := loadStatCache(s.dir, "main")
	if !loadedLegacy.valid || len(loadedLegacy.entries) != 1 || loadedLegacy.entries["a.txt"].Size != 5 {
		t.Fatalf("legacy JSONL cache failed to load: %+v", loadedLegacy)
	}
}

func TestRestorePathEnforcesForce(t *testing.T) {
	s, work := testStore(t)
	ctx := context.Background()
	writeFile(t, work, "a.txt", "hello")
	r1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	writeFile(t, target, "existing.txt", "keep")

	if err := s.RestorePath(ctx, r1.Commit, "a.txt", target, RestoreOpts{}); err == nil {
		t.Fatal("expected RestorePath into non-empty target without Force to fail")
	}
	if err := s.RestorePath(ctx, r1.Commit, "a.txt", target, RestoreOpts{Force: true}); err != nil {
		t.Fatalf("expected RestorePath with Force to succeed: %v", err)
	}
}

