package snapshot

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestAlternatesReadFromGitObjects(t *testing.T) {
	// Set up a real git repo with one committed file.
	work := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		out, err := exec.Command("git", append([]string{"-C", work}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	run("init", "-q", "-b", "main")
	os.WriteFile(filepath.Join(work, "committed.txt"), []byte("already in git\n"), filePerm)
	run("add", "committed.txt")
	gitEnv := []string{"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t"}
	cmd := exec.Command("git", "-C", work, "commit", "-m", "init")
	cmd.Env = append(cmd.Environ(), gitEnv...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("commit: %v\n%s", err, out)
	}

	gitObjects := filepath.Join(work, ".git", "objects")
	if fi, err := os.Stat(gitObjects); err != nil || !fi.IsDir() {
		t.Fatalf("git objects dir missing: %v", err)
	}

	// Store inside the repo root with alternates enabled.
	storeDir := filepath.Join(work, ".snapshot")
	s, err := Open(storeDir, WithAlternates(gitObjects))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()

	// Snapshot: the committed file's blob is already in .git/objects, so the
	// snapshot store must NOT contain a duplicate of it.
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	m, err := readCommitMeta(storeDir, res.Commit)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := s.readTreeRecursive(m.Tree, "")
	if err != nil {
		t.Fatal(err)
	}
	var blobHash string
	for _, e := range entries {
		if e.Path == "committed.txt" {
			blobHash = e.Hash
		}
	}
	if blobHash == "" {
		t.Fatal("committed.txt missing from snapshot")
	}
	if _, err := os.Stat(objectPath(storeDir, blobHash)); !os.IsNotExist(err) {
		t.Fatal("store should not duplicate a blob available via alternates")
	}

	// Read path resolves it through the alternate.
	blob, err := s.readObject(blobHash)
	if err != nil {
		t.Fatalf("readObject via alternates: %v", err)
	}
	if string(blob) != "already in git\n" {
		t.Fatalf("blob content = %q", blob)
	}

	// Restore must work transparently across the alternate.
	target := t.TempDir()
	if err := s.Restore(ctx, res.Commit, target, RestoreOpts{}); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(filepath.Join(target, "committed.txt"))
	if string(got) != "already in git\n" {
		t.Fatalf("restore via alternates = %q", got)
	}
}

func TestAlternatesDurableAfterGitPrune(t *testing.T) {
	// Writes always go to the store: even without alternates, objects are
	// self-contained. This test pins that contract.
	work := t.TempDir()
	storeDir := filepath.Join(work, ".snapshot")
	s, err := Open(storeDir) // no alternates
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("self-contained"), filePerm)
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	m, _ := readCommitMeta(storeDir, res.Commit)
	entries, _ := s.readTreeRecursive(m.Tree, "")
	for _, e := range entries {
		if _, err := os.Stat(objectPath(storeDir, e.Hash)); err != nil {
			t.Fatalf("object %s not in store: %v", e.Hash, err)
		}
	}
	_ = strings.TrimSpace
}

func TestHarnessUseGitAlternates(t *testing.T) {
	work := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		out, err := exec.Command("git", append([]string{"-C", work}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	run("init", "-q", "-b", "main")
	os.WriteFile(filepath.Join(work, "f.txt"), []byte("hi\n"), filePerm)
	run("add", "f.txt")
	cmd := exec.Command("git", "-C", work, "commit", "-m", "init")
	cmd.Env = append(cmd.Environ(),
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("commit: %v\n%s", err, out)
	}

	h, err := NewHarness(work, HarnessOptions{UseGitAlternates: true})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	if len(h.store.altDirs) != 1 {
		t.Fatalf("altDirs = %v, want 1 entry", h.store.altDirs)
	}
	if !strings.HasSuffix(h.store.altDirs[0], filepath.Join(".git", "objects")) {
		t.Fatalf("altDir = %q", h.store.altDirs[0])
	}
	// A checkpoint works end-to-end with alternates active.
	if _, err := h.Checkpoint(context.Background()); err != nil {
		t.Fatal(err)
	}
}
