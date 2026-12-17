package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDiffLines(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "code.go"), []byte("func a() {}\nfunc b() {}\n"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(work, "code.go"), []byte("func a() {}\nfunc b2() {}\nfunc c() {}\n"), 0o644)
	os.WriteFile(filepath.Join(work, "new.txt"), []byte("hello\n"), 0o644)
	res2, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	// need previous commit id
	log, _ := s.Log(ctx, "main", 2)
	prev, cur := log[1].Commit, log[0].Commit
	_ = res2

	diffs, err := s.DiffLines(ctx, prev, cur, 0)
	if err != nil {
		t.Fatal(err)
	}
	byPath := map[string]LineDiff{}
	for _, d := range diffs {
		byPath[d.Path] = d
	}

	d, ok := byPath["code.go"]
	if !ok || d.State != "M" {
		t.Fatalf("code.go diff missing: %v", byPath)
	}
	var got strings.Builder
	for _, lc := range d.Lines {
		got.WriteByte(lc.Kind)
	}
	if got.String() != " -+-+"[1:] && got.String() != " -++-"[1:] && got.String() != " -++"[1:] {
		// accept any order that preserves: one context, one '-' for b(), '+' for b2/c
		minus, plus, ctxCount := 0, 0, 0
		for _, lc := range d.Lines {
			switch lc.Kind {
			case '-':
				minus++
			case '+':
				plus++
			case ' ':
				ctxCount++
			}
		}
		if minus != 1 || plus != 2 || ctxCount != 1 {
			t.Fatalf("unexpected line diff: %s", FormatUnified(diffs))
		}
	}

	n, ok := byPath["new.txt"]
	if !ok || n.State != "A" {
		t.Fatalf("new.txt diff missing: %v", byPath)
	}
	if len(n.Lines) != 1 || n.Lines[0].Kind != '+' || n.Lines[0].Text != "hello" {
		t.Fatalf("new.txt lines: %+v", n.Lines)
	}
}

func TestDiffLinesBinary(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	os.WriteFile(filepath.Join(work, "img.bin"), []byte("PNG\x00data1"), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(work, "img.bin"), []byte("PNG\x00data2"), 0o644)
	res2, _ := s.Snapshot(ctx, "main", work)
	log, _ := s.Log(ctx, "main", 2)

	diffs, err := s.DiffLines(ctx, log[1].Commit, log[0].Commit, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(diffs) != 1 {
		t.Fatalf("expected 1 diff, got %d", len(diffs))
	}
	if diffs[0].Lines[0].Text != "Binary file differs" {
		t.Fatalf("expected binary marker, got %+v", diffs[0].Lines)
	}
	_ = res2
}

func TestDiffLinesLimit(t *testing.T) {
	dir := t.TempDir()
	work := t.TempDir()
	s, _ := Open(dir)
	defer s.Close()
	ctx := context.Background()

	body := ""
	for i := 0; i < 100; i++ {
		body += "line\n"
	}
	os.WriteFile(filepath.Join(work, "f.txt"), []byte(body), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	body2 := ""
	for i := 0; i < 100; i++ {
		body2 += "changed\n"
	}
	os.WriteFile(filepath.Join(work, "f.txt"), []byte(body2), 0o644)
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	log, _ := s.Log(ctx, "main", 2)

	diffs, err := s.DiffLines(ctx, log[1].Commit, log[0].Commit, 10)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, d := range diffs {
		total += len(d.Lines)
	}
	if total > 10 {
		t.Fatalf("limit not honored: %d lines", total)
	}
}
