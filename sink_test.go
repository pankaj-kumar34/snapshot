package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestSinkReplicateAndVerify(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	storeDir := filepath.Join(work, ".snapshot")
	sinkDir := filepath.Join(work, "backup")

	s, err := Open(storeDir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// three snapshots
	var heads []string
	if err := os.MkdirAll(filepath.Join(work, "sub"), dirPerm); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := os.WriteFile(filepath.Join(work, "a.txt"), []byte{byte('a' + i)}, filePerm); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(work, "sub", "b.txt"), []byte{byte('x' + i)}, filePerm); err != nil {
			t.Fatal(err)
		}
		res, err := s.Snapshot(ctx, "main", work)
		if err != nil {
			t.Fatal(err)
		}
		if res.Commit != "" {
			heads = append(heads, res.Commit)
		}
	}

	sink, err := NewSink(sinkDir)
	if err != nil {
		t.Fatal(err)
	}
	if sink.Dir() != sinkDir {
		t.Fatalf("sink dir = %q", sink.Dir())
	}

	// replicate everything
	if err := sink.Replicate(ctx, s); err != nil {
		t.Fatal(err)
	}
	n, err := sink.VerifySink(ctx)
	if err != nil {
		t.Fatalf("sink verify: %v", err)
	}
	if n == 0 {
		t.Fatal("sink empty after replicate")
	}

	// idempotent: second replicate copies nothing (no error, still verifies)
	if err := sink.Replicate(ctx, s); err != nil {
		t.Fatal(err)
	}
	if _, err := sink.VerifySink(ctx); err != nil {
		t.Fatal(err)
	}

	// one more snapshot, incremental replicate
	os.WriteFile(filepath.Join(work, "a.txt"), []byte("fourth"), filePerm)
	res4, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Replicate(ctx, s); err != nil {
		t.Fatal(err)
	}
	if _, err := sink.VerifySink(ctx); err != nil {
		t.Fatal(err)
	}
	_ = res4

	// the sink's own ref chain is complete: read the head ref from the sink
	refData, err := os.ReadFile(filepath.Join(sinkDir, "refs", "streams", "main"))
	if err != nil {
		t.Fatal(err)
	}
	log, lerr := s.Log(ctx, "main", 1)
	if lerr != nil || len(log) == 0 {
		t.Fatalf("log: %v", lerr)
	}
	if string(refData[:len(log[0].Commit)]) != log[0].Commit {
		t.Fatalf("sink head ref = %q, want %q", refData, log[0].Commit)
	}
}

func TestSinkIncrementalSkipsKnown(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	storeDir := filepath.Join(work, ".snapshot")
	s, _ := Open(storeDir)
	defer s.Close()
	sink, err := NewSink(filepath.Join(work, "backup"))
	if err != nil {
		t.Fatal(err)
	}

	os.WriteFile(filepath.Join(work, "a.txt"), []byte("1"), filePerm)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	if err := sink.Replicate(ctx, s); err != nil {
		t.Fatal(err)
	}
	before := countFiles(t, filepath.Join(sinkDir2(work, sink)))
	if before == 0 {
		t.Fatal("nothing replicated")
	}
	// replicate again with no changes: file count unchanged
	if err := sink.Replicate(ctx, s); err != nil {
		t.Fatal(err)
	}
	if after := countFiles(t, filepath.Join(sinkDir2(work, sink))); after != before {
		t.Fatalf("idempotent replicate changed file count %d -> %d", before, after)
	}
}

func sinkDir2(work string, sink *Sink) string { return sink.Dir() }

func countFiles(t *testing.T, root string) int {
	t.Helper()
	n := 0
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			n++
		}
		return nil
	})
	return n
}
