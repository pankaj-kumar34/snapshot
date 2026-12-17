package snapshot

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestPackAndReadBack(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()

	// create enough objects to exceed PackThreshold: alternate content changes
	for i := 0; i < PackThreshold+10; i++ {
		os.WriteFile(filepath.Join(work, "f.txt"), []byte("payload generation "+string(rune('A'+i%26))+string(rune('a'+i%26))), filePerm)
		if _, err := s.Snapshot(ctx, "main", work); err != nil {
			t.Fatal(err)
		}
	}
	looseBefore := countLoose(t, dir)
	looseInternal, _ := s.listLooseObjects(ctx)
	t.Logf("countLoose=%d listLoose=%d", looseBefore, len(looseInternal))
	if looseBefore < PackThreshold {
		t.Fatalf("expected >= %d loose objects, got %d", PackThreshold, looseBefore)
	}

	res, err := s.Pack(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObjectsPacked == 0 {
		t.Fatal("nothing packed")
	}
	if _, err := os.Stat(res.PackFile); err != nil {
		t.Fatalf("pack file missing: %v", err)
	}
	if _, err := os.Stat(res.IdxFile); err != nil {
		t.Fatalf("idx file missing: %v", err)
	}

	looseAfter := countLoose(t, dir)
	if looseAfter >= looseBefore {
		t.Fatalf("loose count did not drop: %d -> %d", looseBefore, looseAfter)
	}

	// history must still be fully readable from the pack
	log, err := s.Log(ctx, "main", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(log) < PackThreshold {
		t.Fatalf("log lost entries after pack: %d", len(log))
	}
	for _, l := range log {
		m, err := s.readCommitMetaStore(l.Commit)
		if err != nil {
			t.Fatalf("commit %s unreadable after pack: %v", l.Commit[:8], err)
		}
		entries, err := s.readTreeRecursive(m.Tree, "")
		if err != nil {
			t.Fatalf("tree %s unreadable after pack: %v", m.Tree[:8], err)
		}
		for _, e := range entries {
			if _, err := s.readObject(e.Hash); err != nil {
				t.Fatalf("blob %s unreadable after pack: %v", e.Hash[:8], err)
			}
		}
	}

	// next snapshot works after packing (stat-cache path intact)
	os.WriteFile(filepath.Join(work, "f.txt"), []byte("post-pack"), filePerm)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
}

func TestPackVerifyWithGitPlumbing(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()

	for i := 0; i < PackThreshold+5; i++ {
		os.WriteFile(filepath.Join(work, "f.txt"), []byte("v"+string(rune('a'+i%26))), filePerm)
		if _, err := s.Snapshot(ctx, "main", work); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Pack(ctx); err != nil {
		t.Fatal(err)
	}

	// git must accept the pack: verify-pack
	out, err := exec.Command("git", "verify-pack", "-v", findIdx(t, dir)).CombinedOutput()
	if err != nil {
		t.Fatalf("git verify-pack failed: %v\n%s", err, out)
	}
}

func findIdx(t *testing.T, dir string) string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "objects", "pack", "pack-*.idx"))
	if err != nil || len(matches) == 0 {
		t.Fatal("no pack idx found")
	}
	return matches[0]
}

func TestPackBelowThresholdNoop(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("one"), filePerm)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	res, err := s.Pack(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.ObjectsPacked != 0 || res.PackFile != "" {
		t.Fatalf("pack below threshold should be a no-op, got %+v", res)
	}
}

func TestPackDeduplicatesViaAlternates(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	// git repo so some blobs land in .git/objects
	run := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("git", append([]string{"-C", work}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	run("init", "-q", "-b", "main")
	os.WriteFile(filepath.Join(work, "seed.txt"), []byte("seed"), filePerm)
	run("add", "seed.txt")
	cmd := exec.Command("git", "-C", work, "commit", "-m", "seed")
	cmd.Env = append(cmd.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("commit: %v\n%s", err, out)
	}

	s, err := Open(dir, WithAlternates(filepath.Join(work, ".git", "objects")))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()

	for i := 0; i < PackThreshold+5; i++ {
		os.WriteFile(filepath.Join(work, "f.txt"), []byte("v"+string(rune('a'+i%26))), filePerm)
		if _, err := s.Snapshot(ctx, "main", work); err != nil {
			t.Fatal(err)
		}
	}
	// Pack must tolerate objects living in alternates (they are skipped:
	// listLooseObjects only sees loose store objects).
	if _, err := s.Pack(ctx); err != nil {
		t.Fatal(err)
	}
	// history readable
	log, err := s.Log(ctx, "main", 0)
	if err != nil || len(log) == 0 {
		t.Fatalf("log after pack: %v len=%d", err, len(log))
	}
	_ = strings.TrimSpace
}

func countLoose(t *testing.T, dir string) int {
	t.Helper()
	n := 0
	filepath.WalkDir(filepath.Join(dir, "objects"), func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if filepath.Base(filepath.Dir(path)) == "pack" {
			return nil
		}
		parent := filepath.Base(filepath.Dir(path))
		if len(parent)+len(d.Name()) == sha1HexLen {
			n++
		}
		return nil
	})
	return n
}
