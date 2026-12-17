package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWatchCapturesChanges(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	evCh := s.Events()
	go func() {
		_ = s.Watch(ctx, "main", work, WatchOpts{Debounce: 50 * time.Millisecond, MinInterval: 100 * time.Millisecond})
	}()

	// wait for watcher to start, then write a file
	time.Sleep(300 * time.Millisecond)
	p := filepath.Join(work, "w.txt")
	os.WriteFile(p, []byte("watched"), 0o644)

	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-evCh:
			if ev.Kind == EventSnapshotCommitted && ev.Stream == "main" {
				// confirm the snapshot exists in the log
				log, err := s.Log(context.Background(), "main", 10)
				if err != nil {
					t.Fatal(err)
				}
				if len(log) == 0 {
					t.Fatal("watcher committed but log empty")
				}
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for watcher snapshot")
		}
	}
}

func TestWatchQuietTreeDoesNothing(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	evCh := s.Events()
	go func() { _ = s.Watch(ctx, "main", work, WatchOpts{Debounce: 50 * time.Millisecond}) }()

	// watch for committed events while touching nothing
	select {
	case ev := <-evCh:
		if ev.Kind == EventSnapshotCommitted {
			t.Fatal("quiet tree should not commit")
		}
	case <-time.After(700 * time.Millisecond):
		// expected: nothing happened
	}
}

func TestHasChanged(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v1"), 0o644)
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}

	// unchanged: the cheapest correct answer is false via full snapshot no-op
	res2, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Commit != "" {
		t.Fatal("expected no-op")
	}
	_ = res
}
