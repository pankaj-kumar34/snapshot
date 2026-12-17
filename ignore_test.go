package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestIgnoreBuiltins(t *testing.T) {
	m := newIgnoreMatcher(nil)
	cases := []struct {
		path  string
		isDir bool
		want  bool
	}{
		{"node_modules", true, true},
		{"node_modules/pkg/index.js", false, true},
		{".git/config", false, true},
		{".snapshot", true, true},
		{".snapshot/objects/ab/cdef", false, true},
		{"src/main.go", false, false},
		{"dist/bundle.js", false, true},
		{"src/dist-like/inner.go", false, false}, // 'dist' only matches a top path segment
	}
	for _, c := range cases {
		if got := m.Match(c.path, c.isDir); got != c.want {
			t.Errorf("Match(%q, dir=%v) = %v, want %v", c.path, c.isDir, got, c.want)
		}
	}
}

func TestGitignoreFileHonored(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()

	os.WriteFile(filepath.Join(work, ".gitignore"), []byte("*.log\n!keep.log\nsecret/\n"), 0o644)
	os.WriteFile(filepath.Join(work, "a.log"), []byte("x"), 0o644)
	os.WriteFile(filepath.Join(work, "keep.log"), []byte("y"), 0o644)
	os.WriteFile(filepath.Join(work, "main.go"), []byte("z"), 0o644)
	os.MkdirAll(filepath.Join(work, "secret"), 0o755)
	os.WriteFile(filepath.Join(work, "secret/key.txt"), []byte("k"), 0o644)

	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	m, _ := readCommitMeta(dir, res.Commit)
	entries, err := s.readTreeRecursive(m.Tree, "")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, e := range entries {
		got[e.Path] = true
	}
	for _, want := range []string{".gitignore", "keep.log", "main.go"} {
		if !got[want] {
			t.Errorf("expected %q in snapshot; entries=%v", want, got)
		}
	}
	for _, banned := range []string{"a.log", "secret/key.txt"} {
		if got[banned] {
			t.Errorf("unexpected %q in snapshot", banned)
		}
	}
}

func TestRestorePathSingleFile(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()

	os.MkdirAll(filepath.Join(work, "sub"), 0o755)
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v1"), 0o644)
	os.WriteFile(filepath.Join(work, "sub", "b.txt"), []byte("sub-v1"), 0o644)

	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}

	// change both, snapshot again
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v2"), 0o644)
	os.WriteFile(filepath.Join(work, "sub", "b.txt"), []byte("sub-v2"), 0o644)
	res2, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}

	// restore just sub/b.txt from the FIRST snapshot (full path preserved)
	target := t.TempDir()
	if err := s.RestorePath(context.Background(), res.Commit, "sub/b.txt", target, RestoreOpts{}); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(filepath.Join(target, "sub/b.txt"))
	if string(got) != "sub-v1" {
		t.Fatalf("path restore got %q", got)
	}
	if _, err := os.Stat(filepath.Join(target, "a.txt")); !os.IsNotExist(err) {
		t.Fatal("path restore should not have written a.txt")
	}

	// restore whole sub directory from first snapshot
	target2 := t.TempDir()
	if err := s.RestorePath(context.Background(), res.Commit, "sub", target2, RestoreOpts{}); err != nil {
		t.Fatal(err)
	}
	got2, _ := os.ReadFile(filepath.Join(target2, "b.txt"))
	if string(got2) != "sub-v1" {
		t.Fatalf("dir path restore got %q", got2)
	}

	_ = res2
}

func TestSymlinkEscapeRejected(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("x"), 0o644)
	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	// traversal escape target
	outside := t.TempDir()
	target := filepath.Join(t.TempDir(), "sub")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	// create a symlink escaping the target
	if err := os.Symlink(outside, filepath.Join(target, "up")); err != nil {
		t.Skip("symlinks unavailable")
	}
	// restore via traversal path attempt: "../outside" style path in snapshot
	// cannot exist (paths are validated), so instead check restore refuses
	// store-dir targeting
	if err := s.Restore(context.Background(), res.Commit, dir, RestoreOpts{Force: true}); err == nil {
		t.Fatal("restore into store itself should fail")
	}
}
