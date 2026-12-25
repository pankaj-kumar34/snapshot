package snapshot

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestLogReportsChangeCounts(t *testing.T) {
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "hello")
	writeFile(t, work, "b.txt", "world")
	if _, err := s.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}
	log, err := s.Log(context.Background(), "main", 0)
	if err != nil || len(log) != 1 {
		t.Fatalf("log: %v %v", log, err)
	}
	if log[0].FilesChanged != 2 || log[0].BytesChanged != 10 {
		t.Fatalf("counts = %d/%d, want 2/10", log[0].FilesChanged, log[0].BytesChanged)
	}
}

func TestRestorePathPreservesSymlink(t *testing.T) {
	s, work := testStore(t)
	writeFile(t, work, "d/real.txt", "x")
	if err := os.Symlink("real.txt", filepath.Join(work, "d", "link")); err != nil {
		t.Skip("symlinks unsupported")
	}
	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	if err := s.RestorePath(context.Background(), res.Commit, "d", out, RestoreOpts{}); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(filepath.Join(out, "link"))
	if err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("link not a symlink: %v %v", fi, err)
	}
}

func TestValidateInsideAllowsDotDotPrefixName(t *testing.T) {
	root := t.TempDir()
	if err := validateInside(root, filepath.Join(root, "..foo")); err != nil {
		t.Fatal(err)
	}
	if err := validateInside(root, filepath.Join(root, "..", "x")); err == nil {
		t.Fatal("expected escape error")
	}
}

func TestRestoreRefusesSymlinkIntoStore(t *testing.T) {
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "x")
	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(s.Dir(), link); err != nil {
		t.Skip("symlinks unsupported")
	}
	if err := s.Restore(context.Background(), res.Commit, link, RestoreOpts{Force: true}); err == nil {
		t.Fatal("expected refusal")
	}
	if err := s.RestorePath(context.Background(), res.Commit, "a.txt", filepath.Join(link, "sub"), RestoreOpts{}); err == nil {
		t.Fatal("expected refusal")
	}
}

func TestInMemoryCacheInvalidatedWhenHeadMoves(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "one")
	r1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, work, "a.txt", "two!")
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	// Move the head behind the in-memory cache's back.
	if err := writeRefDur(s.dir, "main", r1.Commit, DurabilityFast); err != nil {
		t.Fatal(err)
	}
	w := s.writerFor("main")
	before := w.cache
	if before == nil {
		t.Fatal("expected in-memory cache after snapshot")
	}
	if _, cache, _, err := s.loadEntriesFor(w, "main"); err != nil || cache == before {
		t.Fatalf("cache must be reloaded when head moved (err=%v)", err)
	}
}

func TestSubtreeReuseMatchesFullRebuild(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	for _, f := range []string{"a/x.txt", "a/b/y.txt", "c/z.txt", "top.txt"} {
		writeFile(t, work, f, f)
	}
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	steps := []func(){
		func() { writeFile(t, work, "a/b/y.txt", "changed") },
		func() { writeFile(t, work, "c/new/n.txt", "new") },
		func() { _ = os.Remove(filepath.Join(work, "c", "z.txt")) },
		func() { _ = os.RemoveAll(filepath.Join(work, "a", "b")) },
		func() { writeFile(t, work, "a/b/y.txt", "back") },
	}
	for i, step := range steps {
		step()
		r, err := s.Snapshot(ctx, "main", work)
		if err != nil {
			t.Fatal(err)
		}
		entries, _, err := scanRoot(work, 0, loadIgnore(work), "")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.captureAll(t, work, entries); err != nil {
			t.Fatal(err)
		}
		want, err := s.writeTreeSorted(entries, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if r.Tree != want {
			t.Fatalf("step %d: reused tree %s != full rebuild %s", i, r.Tree, want)
		}
	}
}

// captureAll fills hashes for freshly scanned entries.
func (s *Store) captureAll(t *testing.T, root string, entries []Entry) error {
	t.Helper()
	for i := range entries {
		if entries[i].Mode == modeSymlink {
			continue
		}
		if err := s.readEntry(root, &entries[i]); err != nil {
			return err
		}
	}
	return nil
}

func TestOpenWritesGitHead(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b, err := os.ReadFile(filepath.Join(dir, "HEAD"))
	if err != nil || string(b) != "ref: refs/streams/main\n" {
		t.Fatalf("HEAD = %q, %v", b, err)
	}
}

func verifyFixture(t *testing.T) (*Store, string, []string) {
	t.Helper()
	s, work := testStore(t)
	var commits []string
	writeFile(t, work, "d/sub/a.txt", "one")
	writeFile(t, work, "b.txt", "keep")
	for _, body := range []string{"one", "two", "three"} {
		writeFile(t, work, "d/sub/a.txt", body)
		r, err := s.Snapshot(context.Background(), "main", work)
		if err != nil {
			t.Fatal(err)
		}
		commits = append(commits, r.Commit)
	}
	return s, work, commits
}

func TestVerifyChecksOlderSnapshots(t *testing.T) {
	s, _, commits := verifyFixture(t)
	old, _ := s.readCommitMetaStore(commits[0])
	entries, _ := s.readTreeRecursive(old.Tree)
	for _, e := range entries {
		if e.Path == "d/sub/a.txt" {
			if err := os.WriteFile(objectPath(s.dir, e.Hash), []byte("garbage"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := s.Verify(context.Background()); err == nil {
		t.Fatal("expected corruption in an older snapshot to be detected")
	}
}

// subtreeHash returns the hash of the top-level "d" directory tree of a commit.
func subtreeHash(t *testing.T, s *Store, commit string) string {
	t.Helper()
	m, _ := s.readCommitMetaStore(commit)
	root, _ := s.readObject(m.Tree)
	i := bytes.Index(root, []byte("d\x00"))
	if i < 0 {
		t.Fatal("no d entry")
	}
	return encodeHex(root[i+2 : i+2+sha1RawLen])
}

// A sub-tree replaced by a different but perfectly readable tree object must
// be caught by hash verification (it is not merely unreadable).
func TestVerifyChecksSubtrees(t *testing.T) {
	s, _, commits := verifyFixture(t)
	good := subtreeHash(t, s, commits[2])
	other := subtreeHash(t, s, commits[0])
	if good == other {
		t.Fatal("fixture subtrees should differ")
	}
	data, err := os.ReadFile(objectPath(s.dir, other))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(objectPath(s.dir, good), data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Verify(context.Background()); err == nil {
		t.Fatal("expected sub-tree hash mismatch to be detected")
	}
}

func TestVerifyPassesAfterPack(t *testing.T) {
	s, work := testStore(t)
	for i := 0; i < 600; i++ {
		writeFile(t, work, fmt.Sprintf("f%03d.txt", i), fmt.Sprintf("content %d", i))
	}
	if _, err := s.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}
	before, err := s.Verify(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	pr, err := s.Pack(context.Background())
	if err != nil || pr.ObjectsPacked == 0 {
		t.Fatalf("pack: %+v %v", pr, err)
	}
	after, err := s.Verify(context.Background())
	if err != nil || after != before {
		t.Fatalf("verify after pack: n=%d (before %d) err=%v", after, before, err)
	}
}
