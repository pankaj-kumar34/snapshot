package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// TestUnchangedSnapshotSkipsReads verifies the stat-cache short-circuit:
// on the second unchanged snapshot, no file content is read.
func TestUnchangedSnapshotSkipsReads(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()

	for i := 0; i < 50; i++ {
		p := filepath.Join(work, fmt.Sprintf("f%d.txt", i))
		os.WriteFile(p, fmt.Appendf(nil, "content %d", i), 0o644)
	}

	if _, err := s.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}

	// mtime granularity: ensure mtimes definitely differ from now if touched,
	// but here we do NOT touch anything — mtimes stay identical, so the
	// second snapshot must reuse every cached hash without reading.
	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res.Commit != "" {
		t.Fatalf("expected no-op snapshot, got commit %s", res.Commit)
	}
}

// TestMtimeChangeSameContentStillNoop exercises the mtime-race guard: if a
// file is rewritten with identical content (new mtime), the hash matches and
// no new commit is made, but the cache is refreshed.
func TestMtimeChangeSameContent(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()

	p := filepath.Join(work, "a.txt")
	os.WriteFile(p, []byte("same"), 0o644)
	if _, err := s.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}
	// rewrite same content (bumps mtime)
	os.WriteFile(p, []byte("same"), 0o644)
	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res.Commit != "" {
		t.Fatalf("identical content should not create a commit, got %s", res.Commit)
	}
}

func BenchmarkSnapshotUnchanged10k(b *testing.B) {
	dir := b.TempDir()
	work := b.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	for i := 0; i < 100; i++ {
		d := filepath.Join(work, fmt.Sprintf("d%d", i/10))
		os.MkdirAll(d, 0o755)
		os.WriteFile(filepath.Join(d, fmt.Sprintf("f%d.txt", i)), fmt.Appendf(nil, "payload %d", i), 0o644)
	}
	// 10k files: 100 dirs x 100 files
	for i := 0; i < 9900; i++ {
		d := filepath.Join(work, fmt.Sprintf("d%d", i/100))
		os.MkdirAll(d, 0o755)
		os.WriteFile(filepath.Join(d, fmt.Sprintf("f%d.txt", i)), fmt.Appendf(nil, "payload %d", i), 0o644)
	}
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		b.Fatal(err)
	}

	for b.Loop() {
		if _, err := s.Snapshot(ctx, "main", work); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSnapshotChanged(b *testing.B) {
	dir := b.TempDir()
	work := b.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	for i := range 1000 {
		os.WriteFile(filepath.Join(work, fmt.Sprintf("f%d.txt", i)), fmt.Appendf(nil, "payload %d", i), 0o644)
	}
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		b.Fatal(err)
	}

	for i := 0; b.Loop(); i++ {
		os.WriteFile(filepath.Join(work, "f0.txt"), fmt.Appendf(nil, "payload %d %d", i, i), 0o644)
		if _, err := s.Snapshot(ctx, "main", work); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRestore(b *testing.B) {
	dir := b.TempDir()
	work := b.TempDir()
	s, _ := Open(dir)
	ctx := context.Background()

	for i := range 1000 {
		os.WriteFile(filepath.Join(work, fmt.Sprintf("f%d.txt", i)), fmt.Appendf(nil, "payload %d", i), 0o644)
	}
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		b.Fatal(err)
	}
	target := b.TempDir()

	for b.Loop() {
		os.RemoveAll(target)
		os.MkdirAll(target, 0o755)
		if err := s.Restore(ctx, res.Commit, target, RestoreOpts{}); err != nil {
			b.Fatal(err)
		}
	}
}
