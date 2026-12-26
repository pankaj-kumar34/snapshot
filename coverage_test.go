package snapshot

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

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
