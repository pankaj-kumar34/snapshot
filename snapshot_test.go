package snapshot

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	work := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, work
}

func writeFile(t *testing.T, root, rel, content string) {
	t.Helper()
	p := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(p), dirPerm); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), filePerm); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRestoreRoundTrip(t *testing.T) {
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "hello")
	writeFile(t, work, "sub/b.txt", "world")

	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res.Commit == "" {
		t.Fatal("expected commit id")
	}
	if res.FilesChanged != 2 {
		t.Fatalf("files changed = %d, want 2", res.FilesChanged)
	}

	// empty restore target
	target := t.TempDir()
	if err := s.Restore(context.Background(), res.Commit, target, RestoreOpts{}); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(target + "/sub/b.txt")
	if string(got) != "world" {
		t.Fatalf("restore mismatch: %q", got)
	}

	// second snapshot with a change
	writeFile(t, work, "a.txt", "hello v2")
	res2, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Parent != res.Commit {
		t.Fatalf("parent = %s, want %s", res2.Parent, res.Commit)
	}
	if res2.FilesChanged != 1 {
		t.Fatalf("files changed = %d, want 1", res2.FilesChanged)
	}

	// unchanged snapshot is a no-op
	res3, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res3.Commit != "" {
		t.Fatalf("expected no new commit, got %s", res3.Commit)
	}

	// log
	log, err := s.Log(context.Background(), "main", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(log) != 2 {
		t.Fatalf("log len = %d, want 2", len(log))
	}
	if log[0].Commit != res2.Commit || log[1].Commit != res.Commit {
		t.Fatal("log order wrong")
	}

	// diff
	d, err := s.Diff(context.Background(), res.Commit, res2.Commit)
	if err != nil {
		t.Fatal(err)
	}
	if len(d) != 1 || d[0].State != "M" || d[0].Path != "a.txt" {
		t.Fatalf("diff = %+v", d)
	}
}

func TestRestoreMirrorDeletesExtras(t *testing.T) {
	s, work := testStore(t)
	writeFile(t, work, "keep.txt", "x")
	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}

	target := t.TempDir()
	writeFile(t, target, "extra.txt", "y")
	writeFile(t, target, "keep.txt", "stale")

	if err := s.Restore(context.Background(), res.Commit, target, RestoreOpts{Mirror: true, Force: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(target + "/extra.txt"); !os.IsNotExist(err) {
		t.Fatal("extra.txt should have been deleted by mirror restore")
	}
	got, _ := os.ReadFile(target + "/keep.txt")
	if string(got) != "x" {
		t.Fatalf("keep.txt = %q", got)
	}
}

func TestMirrorDeleteStopsOnCancelledContext(t *testing.T) {
	root := t.TempDir()
	for i := 0; i < 50; i++ {
		writeFile(t, root, fmt.Sprintf("extra%d.txt", i), "y")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mirrorDelete(ctx, root, nil, nil, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	left, _ := os.ReadDir(root)
	if len(left) != 50 {
		t.Fatalf("cancelled mirror delete removed files: %d left, want 50", len(left))
	}
}

func TestIncrementalSnapshotIsCheaper(t *testing.T) {
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "one")
	if _, err := s.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}
	writeFile(t, work, "a.txt", "two")
	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res.FilesChanged != 1 || res.Commit == "" {
		t.Fatalf("unexpected result %+v", res)
	}
}

func TestLogEntryTimeParsedFromCommit(t *testing.T) {
	framed := []byte(
		"commit 42\x00tree t\nparent p\nauthor snapshot <snapshot@localhost> 1700000000 +0000\n" +
			"committer snapshot <snapshot@localhost> 1700000000 +0000\n\nsnapshot\n\n" +
			"Snapshot-Stream: main\nSnapshot-Files-Changed: 1\n",
	)
	m, err := parseCommitPayload("42", framed)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Unix(1700000000, 0).UTC()
	if !m.Time.Equal(want) {
		t.Fatalf("Time = %v, want %v", m.Time, want)
	}
}

func TestLogEntryTimeMalformedCommitIsZero(t *testing.T) {
	framed := []byte("commit 42\x00tree t\nauthor snapshot <snapshot@localhost> notanumber +0000\n")
	m, err := parseCommitPayload("42", framed)
	if err != nil {
		t.Fatal(err)
	}
	if !m.Time.IsZero() {
		t.Fatalf("Time = %v, want zero", m.Time)
	}
}
