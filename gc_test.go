package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestGCSweepsUnreachableObjects(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	// snapshot 1 with content
	p := filepath.Join(work, "a.txt")
	os.WriteFile(p, []byte("v1"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}

	// orphan object: write a blob that no snapshot references
	orphanHash, err := s.writeObject(kindBlob, []byte("orphan-data"))
	if err != nil {
		t.Fatal(err)
	}

	res, err := s.GC(ctx, GCOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res.ObjectsDeleted == 0 {
		t.Fatal("expected orphan to be swept")
	}
	if _, err := os.Stat(objectPath(dir, orphanHash)); !os.IsNotExist(err) {
		t.Fatal("orphan object should be deleted")
	}
	// live object must survive: head's tree+commit still readable
	streams, _ := listStreams(dir)
	head, _ := readRef(dir, streams[0])
	if _, err := os.ReadFile(objectPath(dir, head)); err != nil {
		t.Fatal("live commit was swept", err)
	}
}

func TestVerifyPassesOnHealthyStore(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("hello"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	n, err := s.Verify(ctx)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if n < 3 { // commit + tree + blob
		t.Fatalf("checked %d objects, want >= 3", n)
	}
}

func TestVerifyDetectsCorruption(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("hello"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}

	// corrupt the blob by rewriting its file
	streams, _ := listStreams(dir)
	if len(streams) == 0 {
		t.Fatal("no streams")
	}
	head, _ := readRef(dir, streams[0])
	m, _ := readCommitMeta(dir, head)
	entries, _ := s.readTreeRecursive(m.Tree, "")
	if len(entries) == 0 {
		t.Fatal("no entries")
	}
	obj := objectPath(dir, entries[0].Hash)
	os.WriteFile(obj, []byte("garbage"), 0o644)

	if _, err := s.Verify(ctx); err == nil {
		t.Fatal("verify should detect corruption")
	} else if !strings.Contains(err.Error(), "corrupt") && !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestGCDryRunDeletesNothing(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v1"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	orphan, _ := s.writeObject(kindBlob, []byte("orphan"))

	res, err := s.GC(ctx, GCOptions{DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.ObjectsDeleted == 0 {
		t.Fatal("dry run should still count")
	}
	if _, err := os.Stat(objectPath(dir, orphan)); err != nil {
		t.Fatal("dry run must not delete")
	}
	_ = time.Now
}
