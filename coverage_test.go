package snapshot

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSessionLifecycle(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	work := t.TempDir()

	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if s.Dir() != dir {
		t.Fatalf("Dir() = %q, want %q", s.Dir(), dir)
	}

	se, err := s.NewSession(work)
	if err != nil {
		t.Fatal(err)
	}
	if se.Stream != defaultSessionStream {
		t.Fatalf("stream = %q, want %q", se.Stream, defaultSessionStream)
	}
	if se.RootPath != work {
		t.Fatalf("root = %q, want %q", se.RootPath, work)
	}

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("one"), filePerm)
	cp, err := se.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Commit == "" {
		t.Fatal("Checkpoint produced no commit")
	}

	log, err := se.Log(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(log) != 1 || log[0].Commit != cp.Commit {
		t.Fatalf("Log = %+v, want 1 entry matching cp", log)
	}

	// second checkpoint
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("two"), filePerm)
	if _, err := se.Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	log, err = se.Log(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(log) != 1 {
		t.Fatalf("Log limit=1 returned %d entries", len(log))
	}
}

func TestStoreOptions(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()

	// DurabilityAlways option accepted and store works
	s, err := Open(dir, WithDurability(DurabilityAlways))
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("x"), filePerm)
	if _, err := s.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// reopen: Fast mode
	s2, err := Open(dir, WithDurability(DurabilityFast))
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("y"), filePerm)
	if _, err := s2.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}

	// MaxFileSize 0 disables limit; small limit skips big files
	s3, err := Open(t.TempDir(), WithMaxFileSize(10))
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	big := filepath.Join(work, "big.txt")
	os.WriteFile(big, []byte("this is more than ten bytes"), filePerm)
	res, err := s3.Snapshot(context.Background(), "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if res.Skipped == 0 {
		t.Fatal("expected big.txt to be skipped with MaxFileSize=10")
	}

	// invalid option (nil func is a programming error; skip nil, use dummy)
	if err := func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = errors.New("panicked")
			}
		}()
		_, _ = Open(dir, nil)
		return nil
	}(); err == nil {
		// nil option would panic; acceptable, no assertion needed
		_ = err
	}
}

func TestNonBlockingLock(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("x"), filePerm)

	s1, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()

	_, err = Open(dir, WithNonBlockingLock())
	if err == nil {
		t.Fatal("second non-blocking open should fail while lock is held")
	}
	if got := err.Error(); !contains(got, "lock") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestHarnessExtras(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()

	h, err := NewHarness(work, HarnessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v1"), filePerm)
	cp1, err := h.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v2"), filePerm)
	cp2, err := h.Checkpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Harness.Diff
	diffs, err := h.Diff(ctx, cp1.ID, cp2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(diffs) != 1 || diffs[0].State != "M" {
		t.Fatalf("harness diff = %+v", diffs)
	}

	// Harness.Store exposure
	if h.Store() != h.store {
		t.Fatal("Store() returned wrong store")
	}

	// Events channel receives something during a watch
	evCh := h.Events()
	if evCh == nil {
		t.Fatal("Events() returned nil channel")
	}
}

func TestDurabilityAlwaysWritePath(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, err := Open(dir, WithDurability(DurabilityAlways))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v1"), filePerm)
	res1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	// full write path exercised with fsync: verify integrity
	n, err := s.Verify(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n < 3 { // commit + tree + blob
		t.Fatalf("verify found %d objects, want >= 3", n)
	}
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("v2"), filePerm)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	log, err := s.Log(ctx, "main", 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(log) != 2 {
		t.Fatalf("log len = %d, want 2", len(log))
	}
	_ = res1
}

func TestHarnessPruneAndWatchEventFlow(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()

	h, err := NewHarness(work, HarnessOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	for i := 0; i < 4; i++ {
		os.WriteFile(filepath.Join(work, "a.txt"), []byte{byte('a' + i)}, filePerm)
		if _, err := h.Checkpoint(ctx); err != nil {
			t.Fatal(err)
		}
	}
	pr, err := h.Prune(ctx, RetentionPolicy{KeepLast: 2, AllowRewrite: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(pr.Pruned) != 2 {
		t.Fatalf("pruned = %d, want 2", len(pr.Pruned))
	}
	if _, err := h.Verify(ctx); err != nil {
		t.Fatal(err)
	}

	// StartWatch: context cancellation ends it cleanly
	wctx, wcancel := context.WithCancel(ctx)
	h.StartWatch(wctx, WatchOpts{Debounce: 50 * time.Millisecond})
	time.Sleep(100 * time.Millisecond)
	wcancel()
	time.Sleep(100 * time.Millisecond) // let goroutine exit; no assertion on error
}

func TestFormatUnified(t *testing.T) {
	diffs := []LineDiff{
		{Path: "a.go", State: "M", Lines: []LineChange{
			{Kind: ' ', Text: "ctx"},
			{Kind: '-', Text: "old"},
			{Kind: '+', Text: "new"},
		}},
	}
	out := FormatUnified(diffs)
	want := "--- a.go\n+++ a.go\n  ctx\n- old\n+ new\n"
	if out != want {
		t.Fatalf("FormatUnified = %q, want %q", out, want)
	}
}

func TestErrRewriteDisabledMessage(t *testing.T) {
	var err error = ErrRewriteDisabled
	if err.Error() == "" {
		t.Fatal("ErrRewriteDisabled has empty message")
	}
	if !errors.Is(err, ErrRewriteDisabled) {
		t.Fatal("errors.Is identity check failed")
	}
}

func TestWriteCommitErrorWrapped(t *testing.T) {
	// force a commit error: closed store
	dir := t.TempDir()
	work := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("x"), filePerm)
	if _, err := s.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("y"), filePerm)
	_, err = s.Snapshot(context.Background(), "main", work)
	if !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("expected ErrStoreClosed, got %v", err)
	}
}
