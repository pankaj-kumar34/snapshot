package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func bigWorktree(t *testing.T, work string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		writeFile(t, work, fmt.Sprintf("d%d/f%03d.txt", i%5, i), fmt.Sprintf("content %d", i))
	}
}

func TestSinkReplicatesPackedObjects(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	bigWorktree(t, work, 600)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	if pr, err := s.Pack(ctx); err != nil || pr.ObjectsPacked == 0 {
		t.Fatalf("pack: %+v %v", pr, err)
	}
	sink, err := NewSink(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Replicate(ctx, s); err != nil {
		t.Fatal(err)
	}
	n, err := sink.VerifySink(ctx, s)
	if err != nil || n < 600 {
		t.Fatalf("sink verify after pack: n=%d err=%v", n, err)
	}
}

func TestStreamNamesDoNotCollide(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "1")
	if _, err := s.Snapshot(ctx, "a/b", work); err != nil {
		t.Fatal(err)
	}
	writeFile(t, work, "a.txt", "22")
	if _, err := s.Snapshot(ctx, "a_b", work); err != nil {
		t.Fatal(err)
	}
	for stream, want := range map[string]int{"a/b": 1, "a_b": 1} {
		l, err := s.Log(ctx, stream, 0)
		if err != nil || len(l) != want {
			t.Fatalf("stream %q: %d entries (err %v), want %d", stream, len(l), err, want)
		}
	}
}

func TestPrunePreservesCommitMetadata(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	for i := 0; i < 4; i++ {
		writeFile(t, work, "a.txt", fmt.Sprintf("version-%d", i))
		if _, err := s.Snapshot(ctx, "main", work); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1100 * time.Millisecond)
	}
	before, _ := s.Log(ctx, "main", 0)
	if _, err := s.Prune(ctx, RetentionPolicy{KeepLast: 2, AllowRewrite: true}); err != nil {
		t.Fatal(err)
	}
	after, err := s.Log(ctx, "main", 0)
	if err != nil || len(after) != 2 {
		t.Fatalf("after prune: %d entries, err %v", len(after), err)
	}
	for i := range after {
		if after[i].FilesChanged != before[i].FilesChanged || after[i].BytesChanged != before[i].BytesChanged {
			t.Errorf("entry %d lost change counts: %+v vs %+v", i, after[i], before[i])
		}
		if !after[i].Time.Equal(before[i].Time) {
			t.Errorf("entry %d timestamp changed: %s -> %s", i, before[i].Time, after[i].Time)
		}
	}
}

func TestPruneKeepYoungerThanCombinesWithKeepLast(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	for i := 0; i < 4; i++ {
		writeFile(t, work, "a.txt", fmt.Sprintf("v%d", i))
		if _, err := s.Snapshot(ctx, "main", work); err != nil {
			t.Fatal(err)
		}
	}
	// KeepLast alone would keep 1; all four are younger than an hour.
	if _, err := s.Prune(ctx, RetentionPolicy{KeepLast: 1, KeepYoungerThan: time.Hour, AllowRewrite: true}); err != nil {
		t.Fatal(err)
	}
	if l, _ := s.Log(ctx, "main", 0); len(l) != 4 {
		t.Fatalf("kept %d snapshots, want 4 (all younger than the cutoff)", len(l))
	}
}

func TestGCReapsOnlyStaleTempFiles(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "x")
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(s.dir, "objects", "ab")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	stale, young := filepath.Join(dir, ".tmp-stale"), filepath.Join(dir, ".tmp-young")
	for _, p := range []string{stale, young} {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-3 * time.Hour)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GC(ctx, GCOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Error("stale temp file should be removed")
	}
	if _, err := os.Stat(young); err != nil {
		t.Error("young temp file must be kept (may belong to an in-flight writer)")
	}
}

func TestSnapshotAfterPackWithCorruptStatCache(t *testing.T) {
	ctx := context.Background()
	dir, work := t.TempDir(), t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	bigWorktree(t, work, 600)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pack(ctx); err != nil {
		t.Fatal(err)
	}
	s.Close()
	cache := filepath.Join(dir, "cache", "main.statcache")
	if err := os.WriteFile(cache, []byte("{not json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	writeFile(t, work, "d0/f000.txt", "changed")
	r, err := s2.Snapshot(ctx, "main", work)
	if err != nil || r.FilesChanged != 1 {
		t.Fatalf("snapshot with packed history and corrupt cache: %+v %v", r, err)
	}
}

func TestChangedSinceComparesAgainstGivenCheckpoint(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	h, err := NewHarness(work, HarnessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	writeFile(t, work, "a.txt", "1")
	cp1, err := h.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, work, "a.txt", "2")
	if _, err := h.Checkpoint(ctx); err != nil { // someone else snapshots in between
		t.Fatal(err)
	}
	changed, _, err := h.ChangedSince(ctx, cp1.ID)
	if err != nil || !changed {
		t.Fatalf("worktree differs from cp1, got changed=%v err=%v", changed, err)
	}
}

// Snapshots and GC/Prune run concurrently; no snapshot may lose its blobs.
func TestGCAndPruneDoNotCorruptConcurrentSnapshots(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "keep.txt", "stable")
	var wg sync.WaitGroup
	stop := make(chan struct{})
	errc := make(chan error, 3)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			writeFile(t, work, fmt.Sprintf("f%d.txt", i%7), fmt.Sprintf("payload-%d", i))
			if _, err := s.Snapshot(ctx, "main", work); err != nil {
				errc <- err
				break
			}
		}
		close(stop)
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := s.GC(ctx, GCOptions{}); err != nil {
				errc <- err
				return
			}
			if _, err := s.Prune(ctx, RetentionPolicy{KeepLast: 5, AllowRewrite: true}); err != nil {
				errc <- err
				return
			}
		}
	}()
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Fatal(err)
	}
	if _, err := s.Verify(ctx); err != nil {
		t.Fatalf("store corrupted by concurrent maintenance: %v", err)
	}
}
