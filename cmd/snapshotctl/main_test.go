package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func write(t *testing.T, root, rel, body string) {
	t.Helper()
	p := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestCommands(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	work, store := filepath.Join(base, "work"), filepath.Join(base, ".snapshot")
	write(t, work, "a.txt", "one\n")
	write(t, work, "sub/b.txt", "bee\n")

	do := func(args ...string) {
		t.Helper()
		if err := run(ctx, store, "main", args); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
	}

	do("snap", work)
	do("snap", work) // no-op
	write(t, work, "a.txt", "two\n")
	write(t, work, "c.txt", "see\n")
	do("snap", work)

	for _, args := range [][]string{
		{"streams"},
		{"log"},
		{"log", "-n", "1"},
		{"stats"},
		{"verify"},
		{"diff", "HEAD~1", "HEAD"},
		{"diff", "-lines", "HEAD~1", "HEAD"},
		{"ls", "HEAD"},
		{"cat", "HEAD~1", "a.txt"},
		{"gc", "-dry-run"},
		{"pack"},
		{"verify"},
	} {
		do(args...)
	}

	out := filepath.Join(base, "out")
	do("restore", "HEAD~1", out)
	if b, _ := os.ReadFile(filepath.Join(out, "a.txt")); string(b) != "one\n" {
		t.Fatalf("restore content = %q", b)
	}
	do("restore", "-mirror", "-force", "HEAD", out)
	if _, err := os.Stat(filepath.Join(out, "c.txt")); err != nil {
		t.Fatalf("mirror restore missing c.txt: %v", err)
	}
	do("restore-path", "-force", "HEAD~1", "a.txt", out)
	if b, _ := os.ReadFile(filepath.Join(out, "a.txt")); string(b) != "one\n" {
		t.Fatalf("restore-path content = %q", b)
	}
	do("prune", "-keep", "1")
}

func TestCommandErrors(t *testing.T) {
	ctx := context.Background()
	store := filepath.Join(t.TempDir(), ".snapshot")
	for _, args := range [][]string{
		{"bogus"},
		{"snap"},
		{"watch"},
		{"diff", "x"},
		{"ls"},
		{"cat", "HEAD"},
		{"restore", "HEAD"},
		{"restore-path", "HEAD", "a"},
		{"prune"},
		{"log", "-n", "x"},
		{"diff", "HEAD", "HEAD~1"}, // empty store: unresolvable refs
	} {
		if err := run(ctx, store, "main", args); err == nil {
			t.Errorf("%v: expected an error", args)
		}
	}
}

func TestResolve(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	work, store := filepath.Join(base, "w"), filepath.Join(base, ".snapshot")
	write(t, work, "a.txt", "1")
	if err := run(ctx, store, "main", []string{"snap", work}); err != nil {
		t.Fatal(err)
	}
	write(t, work, "a.txt", "22")
	if err := run(ctx, store, "main", []string{"snap", work}); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, store, "main", []string{"diff", "HEAD~9", "HEAD"}); err == nil {
		t.Error("HEAD~9 should not resolve")
	}
	if err := run(ctx, store, "main", []string{"diff", "HEADx", "HEAD"}); err == nil {
		t.Error("malformed HEAD ref should fail")
	}
	if err := run(ctx, store, "main", []string{"diff", "zzzz", "HEAD"}); err == nil {
		t.Error("unknown prefix should fail")
	}
}

func TestDemo(t *testing.T) {
	if err := demo(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestShort(t *testing.T) {
	if short("0123456789abcdef") != "0123456789" || short("abc") != "abc" {
		t.Fatal("short")
	}
}
