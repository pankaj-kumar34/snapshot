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

// Snapshots and GC run concurrently; no snapshot may lose its blobs.
func TestGCDoesNotCorruptConcurrentSnapshots(t *testing.T) {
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
