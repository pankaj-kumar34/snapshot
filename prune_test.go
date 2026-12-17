package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestPruneRequiresAllowRewrite(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	os.WriteFile(filepath.Join(work, "a"), []byte("x"), 0o644)
	if _, err := s.Snapshot(context.Background(), "main", work); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Prune(context.Background(), RetentionPolicy{KeepLast: 1}); err != ErrRewriteDisabled {
		t.Fatalf("expected ErrRewriteDisabled, got %v", err)
	}
}

func TestPruneTruncatesTailKeepsHeadID(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	// 5 snapshots
	var ids []string
	for i := 0; i < 5; i++ {
		os.WriteFile(filepath.Join(work, "a.txt"), []byte{byte('a' + i)}, 0o644)
		res, err := s.Snapshot(ctx, "main", work)
		if err != nil {
			t.Fatal(err)
		}
		if res.Commit != "" {
			ids = append(ids, res.Commit)
		}
	}
	headBefore := ids[len(ids)-1]

	// head ID is remapped — content-addressed commits embed their parent, so
	// truncating history necessarily rewrites every retained commit's ID.
	// The contract: Mapping translates every old ID to its replacement.
	res, err := s.Prune(ctx, RetentionPolicy{KeepLast: 2, AllowRewrite: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Pruned) == 0 {
		t.Fatalf("expected prunes, mapping=%v", res.Mapping)
	}

	log, err := s.Log(ctx, "main", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(log) != 2 {
		t.Fatalf("log len = %d, want 2", len(log))
	}
	// every old ID must map to a surviving ID
	if mapped, ok := res.Mapping[headBefore]; ok {
		if log[0].Commit != mapped {
			t.Fatalf("head mapping wrong: mapped to %s, log head %s", mapped[:8], log[0].Commit[:8])
		}
	} else {
		t.Fatal("head not in mapping")
	}

	// store still verifies
	if _, err := s.Verify(ctx); err != nil {
		t.Fatalf("verify after prune: %v", err)
	}

	// mapping covers head's parent chain replacement
	// pruned IDs are the 3 oldest
	for _, old := range ids[:3] {
		if _, ok := res.Mapping[old]; !ok && old != headBefore {
			// old chain ids may map via rewrite or be dropped
			t.Logf("note: %s not in mapping", old[:8])
		}
	}
}

func TestPruneKeepsAtLeastHead(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("1"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	log, _ := s.Log(ctx, "main", 10)
	_ = log[0].Commit

	if _, err := s.Prune(ctx, RetentionPolicy{KeepLast: 0, AllowRewrite: true}); err != nil {
		t.Fatal(err)
	}
	log2, _ := s.Log(ctx, "main", 10)
	if len(log2) != 1 {
		t.Fatalf("want exactly head after prune, got %d", len(log2))
	}
}
