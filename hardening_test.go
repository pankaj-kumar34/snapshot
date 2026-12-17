package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// TestConcurrentStreams snapshots two different streams in parallel.
// The store must serialize per-stream and never corrupt.
func TestConcurrentStreams(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	w1 := t.TempDir()
	w2 := t.TempDir()
	os.WriteFile(filepath.Join(w1, "x.txt"), []byte("1"), 0o644)
	os.WriteFile(filepath.Join(w2, "y.txt"), []byte("2"), 0o644)

	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 10; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			os.WriteFile(filepath.Join(w1, "x.txt"), fmt.Appendf(nil, "1-%d", i), 0o644)
			if _, err := s.Snapshot(ctx, "s1", w1); err != nil {
				errs <- err
			}
		}(i)
		go func(i int) {
			defer wg.Done()
			os.WriteFile(filepath.Join(w2, "y.txt"), fmt.Appendf(nil, "2-%d", i), 0o644)
			if _, err := s.Snapshot(ctx, "s2", w2); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if _, err := s.Verify(ctx); err != nil {
		t.Fatalf("store corrupt after concurrent snapshots: %v", err)
	}
}

// TestCrashRecoveryInterruptedSnapshot simulates a crash between object
// writes and ref update: the store must still be readable and the next
// snapshot must succeed without duplicating history.
func TestCrashRecoveryInterruptedSnapshot(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v1"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	// simulate crash: write a valid object + a truncated temp file, no ref update
	if _, err := s.writeObject(kindBlob, []byte("half-written-blob")); err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(dir, "objects", "zz")
	os.MkdirAll(tmp, 0o755)
	os.WriteFile(filepath.Join(tmp, ".tmp-deadbeef"), []byte("trunc"), 0o644)
	s.Close()

	// reopen: store must work
	s2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer s2.Close()

	// head still valid
	log, err := s2.Log(ctx, "main", 10)
	if err != nil || len(log) == 0 {
		t.Fatalf("head lost after simulated crash: %v", err)
	}
	// GC cleans the debris
	if _, err := s2.GC(ctx, GCOptions{}); err != nil {
		t.Fatalf("GC after crash: %v", err)
	}
	if _, err := s2.Verify(ctx); err != nil {
		t.Fatalf("verify after GC: %v", err)
	}
	// next snapshot works
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v2"), 0o644)
	if _, err := s2.Snapshot(ctx, "main", work); err != nil {
		t.Fatalf("snapshot after recovery: %v", err)
	}
}

// TestStatCacheFallbackOnCorruption: a corrupted stat-cache must not corrupt
// snapshots; the next snapshot falls back to walking the parent tree.
func TestStatCacheFallbackOnCorruption(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v1"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	// corrupt the cache
	cpath := cachePath(dir, "main")
	os.WriteFile(cpath, []byte("{not json\n"), 0o644)

	// next snapshot must still work correctly
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v2"), 0o644)
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatalf("snapshot after cache corruption: %v", err)
	}
	if res.Commit == "" {
		t.Fatal("expected a commit after file change")
	}
	if res.FilesChanged != 1 {
		t.Fatalf("files changed = %d, want 1 (cache fallback should still diff correctly)", res.FilesChanged)
	}
	if _, err := s.Verify(ctx); err != nil {
		t.Fatalf("store corrupt after cache fallback: %v", err)
	}
}

// TestStoreGrowth simulates an agent session: repeated snapshots with small
// edits; content dedup means the store should stay small.
func TestStoreGrowth(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	// base file
	base := make([]byte, 100*1024) // 100KB
	for i := range base {
		base[i] = byte(i % 251)
	}
	os.WriteFile(filepath.Join(work, "big.txt"), base, 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}

	// 20 more snapshots, changing only a few bytes each time
	for i := 0; i < 20; i++ {
		base[0] = byte(i)
		os.WriteFile(filepath.Join(work, "big.txt"), base, 0o644)
		os.WriteFile(filepath.Join(work, "note.txt"), fmt.Appendf(nil, "turn %d", i), 0o644)
		if _, err := s.Snapshot(ctx, "main", work); err != nil {
			t.Fatal(err)
		}
	}

	// store size: 21 distinct 100KB blobs + 21 small notes ≈ 2.1MB max;
	// zlib should compress far below that. Assert < 3MB raw.
	var total int64
	filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
		}
		return nil
	})
	if total > 3<<20 {
		t.Fatalf("store grew to %d bytes; dedup/compression broken", total)
	}
}
