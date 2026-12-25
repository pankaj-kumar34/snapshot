package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestPreservedMtimeEditIsCaptured is the regression test for the stat-cache
// false negative: a same-size edit whose mtime is preserved (what cp -p, tar
// -x, rsync -a and git checkout of an older blob all do) must still be captured.
// ctime always advances on a write or utimes call, so it catches the edit.
func TestPreservedMtimeEditIsCaptured(t *testing.T) {
	s, work := testStore(t)
	ctx := context.Background()
	p := filepath.Join(work, "config.txt")
	if err := os.WriteFile(p, []byte("enabled=true\n"), filePerm); err != nil {
		t.Fatal(err)
	}
	r1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Commit == "" {
		t.Fatal("first snapshot must commit")
	}

	// Same size, one byte different, mtime restored exactly.
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("enabled=truX\n"), filePerm); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(p, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}

	r2, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if r2.Commit == "" {
		t.Fatal("edit with preserved size+mtime was missed (stat-cache false negative)")
	}
	if r2.FilesChanged != 1 {
		t.Fatalf("files changed = %d, want 1", r2.FilesChanged)
	}

	// The new content must be what a restore produces.
	out := t.TempDir()
	if err := s.Restore(ctx, r2.Commit, out, RestoreOpts{}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(out, "config.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "enabled=truX\n" {
		t.Fatalf("restored content = %q, want %q", got, "enabled=truX\n")
	}
}

// TestRacyCleanIsRehashed covers git's racy-clean rule: a file whose timestamps
// are not older than the snapshot that cached it may have changed inside the
// same clock tick, so its cached hash must not be trusted.
func TestRacyCleanIsRehashed(t *testing.T) {
	s, work := testStore(t)
	_ = s
	writeFile(t, work, "a.txt", "v1")

	// A file younger than the stamp is racy: it must be re-read even though its
	// size, mode, mtime, ctime and inode are all unchanged.
	entries, _, err := scanRoot(work, 0, loadIgnore(work), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	// Stamped after the file was written -> not racy.
	future := entries[0].MTime + int64(time.Hour)
	if racyClean(&entries[0], future) {
		t.Error("file older than the stamp must not be racy")
	}
	// Stamped before the file -> racy.
	past := entries[0].MTime - int64(time.Hour)
	if !racyClean(&entries[0], past) {
		t.Error("file not older than the stamp must be racy")
	}
	// Equal timestamps are racy too (same tick).
	if !racyClean(&entries[0], entries[0].MTime) {
		t.Error("file with the same timestamp as the stamp must be racy")
	}
	// No stamp recorded disables the rule.
	if racyClean(&entries[0], 0) {
		t.Error("missing stamp must not be treated as racy")
	}
}

// TestRacyEntriesSettle verifies the racy rule does not cost forever: once a
// snapshot has run with a later timestamp, the entry is stable and reused.
func TestRacyEntriesSettle(t *testing.T) {
	s, work := testStore(t)
	ctx := context.Background()

	for i := 0; i < 20; i++ {
		writeFile(t, work, fileName(i), "payload")
	}
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	// Give the clock room, then confirm a no-op snapshot reads nothing.
	time.Sleep(5 * time.Millisecond)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}

	entries, _, err := scanRoot(work, 0, loadIgnore(work), "")
	if err != nil {
		t.Fatal(err)
	}
	old, _, _, err := s.loadEntriesFor(s.writerFor("main"), "main")
	if err != nil {
		t.Fatal(err)
	}
	changed, err := s.captureChanged(ctx, work, old, entries, loadStamp(s.dir, "main"))
	if err != nil {
		t.Fatal(err)
	}
	if len(changed) != 0 {
		t.Fatalf("settled entries reported as changed: %d", len(changed))
	}
}

func fileName(i int) string {
	return fmt.Sprintf("f%d.txt", i)
}

// TestNoopSnapshotDoesNotRewriteCache guards the cost of the stamp: a
// steady-state no-op snapshot must not rewrite the index file.
func TestNoopSnapshotDoesNotRewriteCache(t *testing.T) {
	s, work := testStore(t)
	ctx := context.Background()
	for i := 0; i < 20; i++ {
		writeFile(t, work, fileName(i), "payload")
	}
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	// Let the clock advance past every cached entry so nothing is racy.
	time.Sleep(5 * time.Millisecond)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(cachePath(s.dir, "main"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(cachePath(s.dir, "main"))
	if err != nil {
		t.Fatal(err)
	}
	if !before.ModTime().Equal(after.ModTime()) || before.Size() != after.Size() {
		t.Errorf("no-op snapshot rewrote the stat-cache (mtime %d -> %d, size %d -> %d)",
			before.ModTime().UnixNano(), after.ModTime().UnixNano(), before.Size(), after.Size())
	}
}
