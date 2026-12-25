package snapshot

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRestoreFileToDirAndDirToFileCollisions(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)

	// C1: "item" is a regular file, "pkg/a.go" is inside a directory.
	writeFile(t, work, "item", "file-content")
	writeFile(t, work, "pkg/a.go", "package pkg\n")
	c1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}

	// Agent swaps "item" into a directory and "pkg" into a file.
	if err := os.Remove(filepath.Join(work, "item")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, work, "item/nested.txt", "nested")
	if err := os.RemoveAll(filepath.Join(work, "pkg")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, work, "pkg", "now-a-file")

	// Rollback to C1 must succeed cleanly despite both type collisions.
	if err := s.Restore(ctx, c1.Commit, work, RestoreOpts{Mirror: true, Force: true}); err != nil {
		t.Fatalf("Restore across file<->dir collisions failed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(work, "item"))
	if err != nil || string(got) != "file-content" {
		t.Fatalf("item = %q, err=%v", got, err)
	}
	gotPkg, err := os.ReadFile(filepath.Join(work, "pkg/a.go"))
	if err != nil || string(gotPkg) != "package pkg\n" {
		t.Fatalf("pkg/a.go = %q, err=%v", gotPkg, err)
	}
}

func TestRestoreRefusesIntermediateSymlinkEscape(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "src/app.go", "safe")
	c1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}

	outside := t.TempDir()
	target := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(target, "src")); err != nil {
		t.Fatal(err)
	}

	if err := s.Restore(ctx, c1.Commit, target, RestoreOpts{Force: true}); err == nil {
		t.Fatal("expected Restore to refuse traversing symlink directory")
	}
	if _, err := os.Stat(filepath.Join(outside, "app.go")); !os.IsNotExist(err) {
		t.Fatal("Restore escaped through intermediate symlink!")
	}
}

func TestRestoreMirrorUsesCheckpointGitignore(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "keep.txt", "keep")
	c1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}

	// Agent creates .gitignore ignoring generated/ and writes generated/leak.txt.
	writeFile(t, work, ".gitignore", "generated/\n")
	writeFile(t, work, "generated/leak.txt", "should-be-deleted")

	if err := s.Restore(ctx, c1.Commit, work, RestoreOpts{Mirror: true, Force: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(work, "generated/leak.txt")); !os.IsNotExist(err) {
		t.Fatal("agent-created ignored file survived mirror rollback")
	}
}

func TestCustomStoreDirInsideWorktreeIsProtected(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	storeDir := filepath.Join(work, ".agent-snaps")
	s, err := Open(storeDir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	writeFile(t, work, "hello.txt", "hi")
	c1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, work, "extra.txt", "bye")
	if err := s.Restore(ctx, c1.Commit, work, RestoreOpts{Mirror: true, Force: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(storeDir, "HEAD")); err != nil {
		t.Fatalf("custom store dir was damaged by mirror restore: %v", err)
	}
	if _, err := os.Stat(filepath.Join(work, "extra.txt")); !os.IsNotExist(err) {
		t.Fatal("extra.txt should have been deleted")
	}
}

func TestRestorePathRejectsMirrorOnSubpath(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "a")
	writeFile(t, work, "b.txt", "b")
	c1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RestorePath(ctx, c1.Commit, "a.txt", work, RestoreOpts{Mirror: true, Force: true}); err == nil {
		t.Fatal("expected Mirror on sub-path RestorePath to be rejected")
	}
}

func TestIgnoreMiddleSlashIsAnchored(t *testing.T) {
	m := newIgnoreMatcher([]string{"foo/bar.txt"})
	if !m.Match("foo/bar.txt", false) {
		t.Error("expected foo/bar.txt to match")
	}
	if m.Match("sub/foo/bar.txt", false) {
		t.Error("expected sub/foo/bar.txt NOT to match root-anchored foo/bar.txt")
	}
}

func TestRacyCleanChecksMTimeWithoutCTime(t *testing.T) {
	e := &Entry{MTime: 100, CTime: 0}
	if !racyClean(e, 100) {
		t.Fatal("expected racyClean to flag MTime >= stamp even when CTime == 0")
	}
	if racyClean(e, 101) {
		t.Fatal("expected racyClean to return false when MTime < stamp and CTime == 0")
	}
}

func TestGCEmptyStoreSweepsOrphans(t *testing.T) {
	ctx := context.Background()
	s, _ := Open(t.TempDir())
	defer s.Close()

	if _, err := s.writeObject(kindBlob, []byte("orphan")); err != nil {
		t.Fatal(err)
	}
	res, err := s.GC(ctx, GCOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res.ObjectsDeleted != 1 {
		t.Fatalf("expected 1 orphan deleted on empty store, got %d", res.ObjectsDeleted)
	}
}

func TestMultiRootsSnapshotPreviewIncrementalRevertForkAndDelete(t *testing.T) {
	ctx := context.Background()
	storeDir := filepath.Join(t.TempDir(), "app-store")
	fe := t.TempDir()
	be := t.TempDir()
	docs := t.TempDir()

	s, err := Open(storeDir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	writeFile(t, fe, "index.html", "<h1>v1</h1>")
	writeFile(t, fe, "shared.txt", "same-across-roots")
	writeFile(t, be, "main.go", "package main\n")
	writeFile(t, be, "shared.txt", "same-across-roots")

	roots := map[string]string{"fe": fe, "be": be}
	r1, err := s.SnapshotRoots(ctx, "chat-1", roots)
	if err != nil {
		t.Fatal(err)
	}
	if !r1.Changed || r1.Commit == "" {
		t.Fatalf("first snapshot should commit: %+v", r1)
	}

	// No-op turn still returns the valid head ID with Changed == false.
	rNoop, err := s.SnapshotRoots(ctx, "chat-1", roots)
	if err != nil {
		t.Fatal(err)
	}
	if rNoop.Changed || rNoop.Commit != r1.Commit {
		t.Fatalf("no-op = %+v, want Changed=false Commit=%s", rNoop, r1.Commit)
	}

	// Record mtime of untouched file to verify incremental revert preserves it.
	untouchedPath := filepath.Join(be, "main.go")
	fiBefore, err := os.Stat(untouchedPath)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(15 * time.Millisecond)

	// Agent edits fe/index.html, adds fe/new.js, and adds a new folder "docs".
	writeFile(t, fe, "index.html", "<h1>v2</h1>")
	writeFile(t, fe, "new.js", "console.log('hi')")
	writeFile(t, docs, "guide.md", "# guide")

	rootsWithDocs := map[string]string{"fe": fe, "be": be, "docs": docs}
	preview, err := s.PreviewRevert(ctx, r1.Commit, rootsWithDocs)
	if err != nil {
		t.Fatal(err)
	}
	if len(preview) != 2 {
		t.Fatalf("preview = %+v, want 2 changes (fe/index.html M, fe/new.js D)", preview)
	}

	// Revert with SaveCurrent=true -> returns RedoID, skips unchanged files, leaves docs alone.
	rev, err := s.RevertRoots(ctx, r1.Commit, rootsWithDocs, RevertOpts{SaveCurrent: true, Stream: "chat-1"})
	if err != nil {
		t.Fatal(err)
	}
	if rev.RedoID == "" || rev.RedoID == r1.Commit {
		t.Fatalf("expected distinct RedoID, got %q", rev.RedoID)
	}
	if rev.Written != 1 || rev.Deleted != 1 || rev.Skipped < 3 {
		t.Fatalf("unexpected revert stats: %+v", rev)
	}
	fiAfter, err := os.Stat(untouchedPath)
	if err != nil {
		t.Fatal(err)
	}
	if !fiAfter.ModTime().Equal(fiBefore.ModTime()) {
		t.Fatalf("unchanged file mtime changed: %v -> %v", fiBefore.ModTime(), fiAfter.ModTime())
	}
	// Newly added folder "docs" must not be deleted by reverting to r1.
	if _, err := os.Stat(filepath.Join(docs, "guide.md")); err != nil {
		t.Fatalf("docs/guide.md should not be removed: %v", err)
	}

	// Undo the revert via RedoID!
	if _, err := s.RevertRoots(ctx, rev.RedoID, rootsWithDocs, RevertOpts{}); err != nil {
		t.Fatal(err)
	}
	gotV2, err := os.ReadFile(filepath.Join(fe, "index.html"))
	if err != nil || string(gotV2) != "<h1>v2</h1>" {
		t.Fatalf("redo failed: %q, err=%v", gotV2, err)
	}

	// RevertPath preserves full relative path for a directory.
	writeFile(t, fe, "sub/a.txt", "v1-a")
	writeFile(t, fe, "sub/b.txt", "v1-b")
	rSub, err := s.SnapshotRoots(ctx, "chat-1", roots)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, fe, "sub/a.txt", "broken-a")
	if err := s.RevertPath(ctx, rSub.Commit, "fe", "sub", roots); err != nil {
		t.Fatal(err)
	}
	gotSubA, err := os.ReadFile(filepath.Join(fe, "sub/a.txt"))
	if err != nil || string(gotSubA) != "v1-a" {
		t.Fatalf("RevertPath dir failed: %q, err=%v", gotSubA, err)
	}
	if _, err := os.Stat(filepath.Join(fe, "a.txt")); !os.IsNotExist(err) {
		t.Fatal("RevertPath directory dumped a.txt at root instead of sub/a.txt")
	}

	// Fork + DeleteStream + GC preserves surviving IDs.
	if err := s.Fork(ctx, r1.Commit, "chat-branch"); err != nil {
		t.Fatal(err)
	}
	if err := s.Fork(ctx, r1.Commit, "chat-branch"); err == nil {
		t.Fatal("expected duplicate Fork to fail")
	}
	if err := s.DeleteStream("chat-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteStream("chat-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound deleting missing stream, got %v", err)
	}
	if _, err := s.GC(ctx, GCOptions{}); err != nil {
		t.Fatal(err)
	}
	// Branch stream and its commit r1 remain completely valid after GC.
	if _, err := s.Verify(ctx); err != nil {
		t.Fatalf("Verify after Fork+DeleteStream+GC failed: %v", err)
	}
}

func TestNestedGitignoreAndParallelSnapshotRoots(t *testing.T) {
	ctx := context.Background()
	s, _ := Open(t.TempDir())
	defer s.Close()

	work := t.TempDir()
	// Root keeps *.log ignored, nested app/.gitignore ignores generated/ and un-ignores keep.log.
	writeFile(t, work, ".gitignore", "*.log\n")
	writeFile(t, work, "root.log", "ignored-at-root")
	writeFile(t, work, "app/.gitignore", "generated/\n!keep.log\n")
	writeFile(t, work, "app/generated/out.js", "ignored-in-app")
	writeFile(t, work, "app/keep.log", "unignored-in-app")

	// Add >= parallelHashThreshold files to exercise the parallel worker pool.
	for i := range parallelHashThreshold + 4 {
		writeFile(t, work, "app/src/file_"+string(rune('a'+i))+".txt", "data")
	}

	res, err := s.SnapshotRoots(ctx, "mono", map[string]string{"w": work})
	if err != nil {
		t.Fatal(err)
	}
	files, err := s.ListFiles(ctx, res.Commit)
	if err != nil {
		t.Fatal(err)
	}
	present := map[string]bool{}
	for _, f := range files {
		present[f.Path] = true
	}
	if present["w/root.log"] {
		t.Error("expected w/root.log to be ignored")
	}
	if present["w/app/generated/out.js"] {
		t.Error("expected w/app/generated/out.js to be ignored by nested .gitignore")
	}
	if !present["w/app/keep.log"] {
		t.Error("expected w/app/keep.log to be un-ignored by nested .gitignore")
	}
	if !present["w/app/src/file_a.txt"] {
		t.Error("expected parallel-hashed file to be present")
	}

	// ReadFile direct lookup.
	got, err := s.ReadFile(ctx, res.Commit, "w/app/keep.log")
	if err != nil || string(got) != "unignored-in-app" {
		t.Fatalf("ReadFile = %q, err=%v", got, err)
	}
	if _, err := s.ReadFile(ctx, res.Commit, "w/app/src"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadFile on dir should return ErrNotFound, got %v", err)
	}

	// PreviewRevert & RevertRoots must respect nested .gitignore (not delete app/generated/out.js).
	preview, err := s.PreviewRevert(ctx, res.Commit, map[string]string{"w": work})
	if err != nil {
		t.Fatal(err)
	}
	if len(preview) != 0 {
		t.Fatalf("expected empty preview with nested .gitignore, got %+v", preview)
	}
	if _, err := s.RevertRoots(ctx, res.Commit, map[string]string{"w": work}, RevertOpts{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(work, "app/generated/out.js")); err != nil {
		t.Fatalf("nested-.gitignore file was deleted on revert: %v", err)
	}
}

func TestEmptyFolderBaselineAndRollback(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	storeDir := filepath.Join(t.TempDir(), ".snapshot")

	h, err := NewHarness(work, HarnessOptions{StoreDir: storeDir})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	// First checkpoint of an empty folder must still create a real root commit.
	cp1, err := h.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cp1.ID == "" || !cp1.IsNew {
		t.Fatalf("empty folder baseline: got %+v, want non-empty ID and IsNew=true", cp1)
	}

	// Second checkpoint of the still-empty folder returns the same ID with IsNew=false.
	cp2, err := h.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cp2.ID != cp1.ID || cp2.IsNew {
		t.Fatalf("second empty checkpoint: got %+v, want ID=%s IsNew=false", cp2, cp1.ID)
	}

	// First turn creates a file; undoing back to cp1 must empty the folder.
	writeFile(t, work, "new.txt", "created in turn 1")
	after, err := h.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !after.IsNew || after.ID == cp1.ID {
		t.Fatalf("expected new commit after creating file, got %+v", after)
	}

	if err := h.Rollback(ctx, cp1.ID); err != nil {
		t.Fatalf("Rollback to empty baseline failed: %v", err)
	}
	entries, err := os.ReadDir(work)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected empty folder after rollback, got %v", entries)
	}
}

func TestSnapshotRootsWithEmptyFolder(t *testing.T) {
	ctx := context.Background()
	s, _ := Open(t.TempDir())
	defer s.Close()

	emptyRoot := t.TempDir()
	nonEmptyRoot := t.TempDir()
	extraRoot := t.TempDir()
	writeFile(t, nonEmptyRoot, "keep.txt", "v1")
	writeFile(t, extraRoot, "later.txt", "do not delete")

	roots := map[string]string{"empty": emptyRoot, "main": nonEmptyRoot}
	r1, err := s.SnapshotRoots(ctx, "chat-empty", roots)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Commit == "" || !r1.Changed {
		t.Fatalf("first SnapshotRoots: got %+v", r1)
	}

	// Second snapshot with no changes returns the same ID and Changed=false.
	r2, err := s.SnapshotRoots(ctx, "chat-empty", roots)
	if err != nil {
		t.Fatal(err)
	}
	if r2.Commit != r1.Commit || r2.Changed {
		t.Fatalf("second SnapshotRoots: got %+v, want Commit=%s Changed=false", r2, r1.Commit)
	}

	// Create a file in the previously-empty root.
	writeFile(t, emptyRoot, "new.txt", "hello")
	allRoots := map[string]string{"empty": emptyRoot, "main": nonEmptyRoot, "extra": extraRoot}
	preview, err := s.PreviewRevert(ctx, r1.Commit, allRoots)
	if err != nil {
		t.Fatal(err)
	}
	if len(preview) != 1 || preview[0].Path != "empty/new.txt" || preview[0].State != "D" {
		t.Fatalf("unexpected preview: %+v", preview)
	}

	if _, err := s.RevertRoots(ctx, r1.Commit, allRoots, RevertOpts{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(emptyRoot, "new.txt")); !os.IsNotExist(err) {
		t.Fatal("expected empty/new.txt to be deleted on revert")
	}
	// Root added after r1 must remain untouched.
	if _, err := os.Stat(filepath.Join(extraRoot, "later.txt")); err != nil {
		t.Fatalf("extra/later.txt should not be deleted: %v", err)
	}
}
