package snapshot

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestGitPlumbingInteroperability(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()

	os.MkdirAll(filepath.Join(work, "sub"), 0o755)
	os.WriteFile(work+"/hello.txt", []byte("hello git\n"), 0o644)
	os.WriteFile(work+"/sub/world.txt", []byte("world\n"), 0o644)

	res, err := s.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}

	git := func(args ...string) string {
		gitDir := dir
		// Provide minimal git-repo structure so plumbing accepts the dir.
		head := filepath.Join(gitDir, "HEAD")
		if _, err := os.Stat(head); os.IsNotExist(err) {
			os.WriteFile(head, []byte("ref: refs/streams/main\n"), 0o644)
		}
		out, err := exec.Command("git", append([]string{"--git-dir", gitDir}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return string(out)
	}

	typ := git("cat-file", "-t", res.Commit)
	if want := "commit\n"; typ != want {
		t.Fatalf("cat-file -t = %q, want %q", typ, want)
	}

	ls := git("ls-tree", "-r", res.Commit)
	for _, want := range []string{"hello.txt", "sub/world.txt"} {
		if !contains(ls, want) {
			t.Fatalf("ls-tree = %q, want containing %q", ls, want)
		}
	}

	cat := git("cat-file", "blob", res.Commit+":sub/world.txt")
	if cat != "world\n" {
		t.Fatalf("cat-file blob = %q", cat)
	}

	// log via git
	lg := git("log", "--format=%H %s", "refs/streams/main")
	if len(lg) == 0 {
		t.Fatal("git log found nothing")
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(s) > 0 && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
