package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestSymlinkCaptureAndRestore(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "real.txt"), []byte("content"), 0o644)
	if err := os.Symlink("real.txt", filepath.Join(work, "link.txt")); err != nil {
		t.Skip("symlinks unavailable")
	}
	// absolute-target link
	if err := os.Symlink(work+"/real.txt", filepath.Join(work, "abs-link")); err != nil {
		t.Fatal(err)
	}

	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res.Commit == "" {
		t.Fatal("expected commit")
	}

	// git must see the symlink as mode 120000
	m, _ := readCommitMeta(dir, res.Commit)
	entries, err := s.readTreeRecursive(m.Tree)
	if err != nil {
		t.Fatal(err)
	}
	modes := map[string]string{}
	for _, e := range entries {
		modes[e.Path] = e.Mode
	}
	if modes["link.txt"] != "120000" || modes["abs-link"] != "120000" {
		t.Fatalf("symlink modes wrong: %v", modes)
	}

	// restore to fresh dir; links must be recreated
	target := t.TempDir()
	if err := s.Restore(ctx, res.Commit, target, RestoreOpts{}); err != nil {
		t.Fatal(err)
	}
	got, err := os.Readlink(filepath.Join(target, "link.txt"))
	if err != nil {
		t.Fatalf("link.txt not a symlink after restore: %v", err)
	}
	if got != "real.txt" {
		t.Fatalf("link target = %q, want real.txt", got)
	}
	gotAbs, _ := os.Readlink(filepath.Join(target, "abs-link"))
	if filepath.Clean(gotAbs) != filepath.Clean(work+"/real.txt") { // Windows returns backslashes
		t.Fatalf("abs link target = %q", gotAbs)
	}
	// the regular file restored normally
	if b, err := os.ReadFile(filepath.Join(target, "real.txt")); err != nil || string(b) != "content" {
		t.Fatalf("real.txt restore: %v %q", err, b)
	}
}

func TestSymlinkRetargetDetected(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("x"), 0o644)
	if err := os.Symlink("a.txt", filepath.Join(work, "l.txt")); err != nil {
		t.Skip("symlinks unavailable")
	}
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	// retarget the link
	os.Remove(filepath.Join(work, "l.txt"))
	os.Symlink(filepath.Join(work, "a.txt"), filepath.Join(work, "l.txt"))
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res.FilesChanged != 1 {
		t.Fatalf("retarget should count as 1 change, got %d", res.FilesChanged)
	}
}
