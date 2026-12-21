package snapshot

import (
	"bytes"
	"compress/zlib"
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

func TestRestorePathRootAndAlternates(t *testing.T) {
	ctx := context.Background()
	altDir := t.TempDir()
	work := t.TempDir()
	storeDir := filepath.Join(t.TempDir(), ".snapshot")

	// Seed a blob only in altDir (not in storeDir).
	altStore, err := Open(filepath.Join(t.TempDir(), ".alt"))
	if err != nil {
		t.Fatal(err)
	}
	defer altStore.Close()
	data := []byte("from-alternate\n")
	hash, err := altStore.writeObject(kindBlob, data)
	if err != nil {
		t.Fatal(err)
	}
	srcObj := objectPath(altStore.dir, hash)
	dstObj := altObjectPath(altDir, hash)
	if err := os.MkdirAll(filepath.Dir(dstObj), dirPerm); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(srcObj)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dstObj, raw, filePerm); err != nil {
		t.Fatal(err)
	}

	s, err := Open(storeDir, WithAlternates(altDir))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	writeFile(t, work, "a.txt", string(data))
	writeFile(t, work, "x", "tiny")
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(objectPath(storeDir, hash)); !os.IsNotExist(err) {
		t.Fatal("blob should live only in altDir")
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

func TestAlternatesReadFromPackfile(t *testing.T) {
	ctx := context.Background()
	altStoreDir := filepath.Join(t.TempDir(), ".alt")
	altStore, err := Open(altStoreDir)
	if err != nil {
		t.Fatal(err)
	}
	defer altStore.Close()

	// Seed >= PackThreshold loose objects so Pack produces a .pack + .idx.
	var targetHash string
	var targetData []byte
	for i := range PackThreshold + 5 {
		b := []byte("alt-packed-blob-" + string(rune('a'+(i%26))) + "-" + filepath.Base(t.TempDir()))
		h, err := altStore.writeObject(kindBlob, b)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			targetHash, targetData = h, b
		}
	}
	if _, err := altStore.Pack(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(objectPath(altStoreDir, targetHash)); !os.IsNotExist(err) {
		t.Fatal("expected loose object to be removed after packing")
	}

	s, err := Open(filepath.Join(t.TempDir(), ".snapshot"), WithAlternates(filepath.Join(altStoreDir, "objects")))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if !s.objectExists(targetHash) {
		t.Fatal("expected packed alternate object to be found")
	}
	got, err := s.readObject(targetHash)
	if err != nil {
		t.Fatalf("readObject from alt pack: %v", err)
	}
	if string(got) != string(targetData) {
		t.Fatalf("got %q, want %q", got, targetData)
	}
}

func TestApplyGitDeltaAndPackDeltas(t *testing.T) {
	base := []byte("hello world!")
	// Delta: src=12, dst=15, copy(off=0,len=6)="hello ", insert("go "), copy(off=6,len=6)="world!"
	var delta []byte
	delta = append(delta, 12, 15)
	delta = append(delta, deltaCopyFlag|0x10, 6) // copy off=0, size=6
	delta = append(delta, 3, 'g', 'o', ' ')      // insert "go "
	delta = append(delta, deltaCopyFlag|0x01|0x10, 6, 6)
	got, err := applyGitDelta(base, delta)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hello go world!" {
		t.Fatalf("delta = %q, want %q", got, "hello go world!")
	}

	// Build a synthetic pack buffer with base + OFS_DELTA + REF_DELTA.
	var pack bytes.Buffer
	writeObj := func(typ byte, payload []byte, extra []byte) int64 {
		off := int64(pack.Len())
		sz := uint64(len(payload))
		b := (typ << packHeaderShift) | byte(sz&packSizeLowMask)
		sz >>= 4
		if sz > 0 {
			b |= packSizeContHigh
		}
		pack.WriteByte(b)
		for sz > 0 {
			nb := byte(sz & packSizeContMask)
			sz >>= packSizeShift
			if sz > 0 {
				nb |= packSizeContHigh
			}
			pack.WriteByte(nb)
		}
		pack.Write(extra)
		zw := zlib.NewWriter(&pack)
		_, _ = zw.Write(payload)
		_ = zw.Close()
		return off
	}
	baseOff := writeObj(packObjBlob, base, nil)
	baseHash, err := gitHash(kindBlob, base)
	if err != nil {
		t.Fatal(err)
	}
	rawHash, err := decodeHex(baseHash)
	if err != nil {
		t.Fatal(err)
	}
	ofsRel := uint64(pack.Len() - int(baseOff))
	ofsOff := writeObj(byte(packObjOfsDelta), delta, []byte{byte(ofsRel)})
	refOff := writeObj(byte(packObjRefDelta), delta, rawHash)

	ra := bytes.NewReader(pack.Bytes())
	lookup := func(h string) (uint64, bool) {
		if h == baseHash {
			return uint64(baseOff), true
		}
		return 0, false
	}
	for _, tc := range []struct {
		name string
		off  int64
	}{
		{"ofs", ofsOff},
		{"ref", refOff},
	} {
		k, out, err := readPackedEntry(ra, int64(pack.Len()), tc.off, lookup, 0)
		if err != nil {
			t.Fatalf("%s delta: %v", tc.name, err)
		}
		if k != packObjBlob || string(out) != "hello go world!" {
			t.Fatalf("%s delta: got (%d, %q)", tc.name, k, out)
		}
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

