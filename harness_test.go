package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestHarnessFullLifecycle(t *testing.T) {
	ctx := context.Background()
	// Simulated agent session: temp worktree acts as the project dir.
	work := t.TempDir()

	h, err := NewHarness(work, HarnessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	write := func(name, content string) {
		p := filepath.Join(work, name)
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, []byte(content), 0o644)
	}

	// Turn 1: agent writes files; harness checkpoints after the turn.
	write("src/app.go", "package main\n")
	write("src/util.go", "package util\n")
	cp1, err := h.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cp1.ID == "" || cp1.Changed != 2 {
		t.Fatalf("cp1: %+v", cp1)
	}

	// Turn 2: agent breaks a file and adds junk.
	write("src/app.go", "package main\nfunc broken() {")
	write("junk.log", "accidental garbage")
	cp2, err := h.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cp2.ID == "" {
		t.Fatal("cp2 should have a commit")
	}

	// cheap pre-turn guard
	changed, cp3, err := h.ChangedSince(ctx, cp2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if changed || cp3.IsNew || cp3.ID != cp2.ID {
		t.Fatalf("no changes since cp2, guard should report false with head ID: changed=%v cp3=%+v", changed, cp3)
	}

	// agent output review: line diff between turns
	diffs, err := h.DiffLines(ctx, cp1.ID, cp2.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(diffs) == 0 {
		t.Fatal("expected diffs between turns")
	}

	// agent ruined everything: full rollback to turn 1
	if err := h.Rollback(ctx, cp1.ID); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(work, "src/app.go"))
	if string(b) != "package main\n" {
		t.Fatalf("rollback did not restore app.go: %q", b)
	}
	if _, err := os.Stat(filepath.Join(work, "junk.log")); !os.IsNotExist(err) {
		t.Fatal("mirror rollback should delete junk.log")
	}

	// surgical rollback: only one file
	write("src/app.go", "package main\nfunc broken() {")
	write("src/util.go", "package util\nfunc fine() {}\n")
	if _, err := h.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.RollbackPath(ctx, cp1.ID, "src/app.go"); err != nil {
		t.Fatal(err)
	}
	b, _ = os.ReadFile(filepath.Join(work, "src/app.go"))
	if string(b) != "package main\n" {
		t.Fatalf("path rollback failed: %q", b)
	}
	// util.go untouched by path rollback
	b, _ = os.ReadFile(filepath.Join(work, "src/util.go"))
	if string(b) != "package util\nfunc fine() {}\n" {
		t.Fatalf("path rollback clobbered util.go: %q", b)
	}

	// history + prune at session end
	hist, err := h.History(ctx, 10)
	if err != nil || len(hist) < 3 {
		t.Fatalf("history: %v len=%d", err, len(hist))
	}
	pr, err := h.Prune(ctx, RetentionPolicy{KeepLast: 2, AllowRewrite: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(pr.Pruned) == 0 {
		t.Fatal("prune should have removed old snapshots")
	}
	if _, err := h.Verify(ctx); err != nil {
		t.Fatalf("verify after prune: %v", err)
	}
}

func TestHarnessRollbackNoID(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	h, err := NewHarness(work, HarnessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	// rollback with empty ID on empty history -> ErrNotFound
	if err := h.Rollback(ctx, ""); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v1"), 0o644)
	cp, _ := h.Checkpoint(ctx)
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v2"), 0o644)

	// empty ID = most recent snapshot
	if err := h.Rollback(ctx, ""); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(filepath.Join(work, "a.txt"))
	if string(b) != "v1" {
		t.Fatalf("rollback to latest: %q", b)
	}
	_ = cp
}
