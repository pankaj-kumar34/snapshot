package snapshot

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestPhase5SinkPersistsPushedState(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	s, err := Open(filepath.Join(work, ".snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	writeFile(t, work, "a.txt", "v1")
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}

	sinkDir := filepath.Join(work, "backup")
	sink1, err := NewSink(sinkDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink1.Replicate(ctx, s); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(sinkDir, sinkStateFile)); err != nil {
		t.Fatalf("expected persisted %s: %v", sinkStateFile, err)
	}

	// Reopening the sink must load the persisted stream->head state.
	sink2, err := NewSink(sinkDir)
	if err != nil {
		t.Fatal(err)
	}
	if got := sink2.pushed["main"]; got != res.Commit {
		t.Fatalf("reloaded pushed[main] = %q, want %q", got, res.Commit)
	}
	if _, err := sink2.VerifySink(ctx); err != nil {
		t.Fatalf("VerifySink after reload: %v", err)
	}
}

func TestPhase5GCPacksCompactionAndRemoval(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)

	// Keep stream has 1 small commit.
	writeFile(t, work, "keep.txt", "alive")
	if _, err := s.Snapshot(ctx, "keep", work); err != nil {
		t.Fatal(err)
	}

	// Drop stream generates enough unique objects to exceed PackThreshold.
	for i := range PackThreshold + 5 {
		writeFile(t, work, "drop.txt", fmt.Sprintf("gen-%d", i))
		if _, err := s.Snapshot(ctx, "drop", work); err != nil {
			t.Fatal(err)
		}
	}

	packRes, err := s.Pack(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if packRes.ObjectsPacked == 0 {
		t.Fatal("expected objects to be packed")
	}

	if err := s.DeleteStream("drop"); err != nil {
		t.Fatal(err)
	}

	// Dry run reports reclaimable packed objects without modifying packs.
	dry, err := s.GC(ctx, GCOptions{DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if dry.ObjectsDeleted == 0 {
		t.Fatal("expected GC dry-run to report unreachable packed objects")
	}
	if _, err := os.Stat(packRes.PackFile); err != nil {
		t.Fatalf("dry-run must not remove packfile: %v", err)
	}

	// Real GC repacks only reachable objects from the packfile.
	gcRes, err := s.GC(ctx, GCOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if gcRes.ObjectsDeleted == 0 {
		t.Fatal("expected GC to reclaim unreachable packed objects")
	}
	if _, err := os.Stat(packRes.PackFile); !os.IsNotExist(err) {
		t.Fatal("expected superseded packfile to be removed")
	}
	if _, err := s.Verify(ctx); err != nil {
		t.Fatalf("store verify failed after pack compaction: %v", err)
	}

	// Verify compacted pack with git plumbing.
	idxFiles, err := filepath.Glob(filepath.Join(s.dir, "objects", "pack", "pack-*.idx"))
	if err != nil || len(idxFiles) == 0 {
		t.Fatalf("expected compacted pack idx, got %v (err=%v)", idxFiles, err)
	}
	if out, err := exec.Command("git", "verify-pack", "-v", idxFiles[0]).CombinedOutput(); err != nil {
		t.Fatalf("git verify-pack failed on compacted pack: %v\n%s", err, out)
	}

	// Deleting the last stream removes the pack completely on next GC.
	if err := s.DeleteStream("keep"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GC(ctx, GCOptions{}); err != nil {
		t.Fatal(err)
	}
	remaining, _ := filepath.Glob(filepath.Join(s.dir, "objects", "pack", "pack-*"))
	if len(remaining) != 0 {
		t.Fatalf("expected all packfiles removed after deleting all streams, got %v", remaining)
	}
}
