package snapshot

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestPhase1ReadRawObjectPropagatesNonNotExistError(t *testing.T) {
	s, _ := testStore(t)
	// Place a directory where a loose object file should live: os.ReadFile
	// fails with EISDIR (non-NotExist) across Unix platforms, even as root.
	badHash := strings.Repeat("ab", 20)
	badPath := objectPath(s.dir, badHash)
	if err := os.MkdirAll(badPath, dirPerm); err != nil {
		t.Fatal(err)
	}
	_, _, err := s.readRawObject(badHash)
	if err == nil {
		t.Fatal("expected error reading directory as loose object")
	}
	if errors.Is(err, os.ErrNotExist) {
		t.Fatalf("readRawObject masked non-NotExist error as ErrNotExist: %v", err)
	}
}

func TestPhase1DecodeBinaryStatCacheRejectsBadCountAndTrailing(t *testing.T) {
	// Bogus huge count must fail cleanly instead of panicking/OOMing.
	var bad bytes.Buffer
	bad.WriteString(statCacheMagic)
	bad.Write(binary.BigEndian.AppendUint32(nil, 0xFFFFFFFF))
	c := &statCache{}
	if decodeBinaryStatCache(bad.Bytes(), c) {
		t.Fatal("expected bogus count to fail decode")
	}

	// Valid empty cache plus one trailing byte must be rejected.
	valid := encodeBinaryStatCache(map[string]Entry{})
	if !decodeBinaryStatCache(valid, c) {
		t.Fatal("expected empty cache to decode")
	}
	withTrailing := append(append([]byte{}, valid...), 0x42)
	if decodeBinaryStatCache(withTrailing, c) {
		t.Fatal("expected trailing byte to fail decode")
	}
}

func TestPhase1AnyRacyWithoutCTime(t *testing.T) {
	const stamp = int64(1000)
	entries := map[string]Entry{
		"a.txt": {Path: "a.txt", MTime: 1000, CTime: 0},
	}
	if !anyRacy(entries, stamp) {
		t.Fatal("expected entry with CTime=0 and MTime>=stamp to be racy (matching racyClean)")
	}
	if !racyClean(&Entry{MTime: 1000, CTime: 0}, stamp) {
		t.Fatal("expected racyClean to agree")
	}
}

func TestPhase1ReadTreeWithSizesPropagatesMissingBlob(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "hello\n")
	if _, err := s.Snapshot(ctx, "main", work); err != nil {
		t.Fatal(err)
	}
	writeFile(t, work, "a.txt", "world\n")
	r2, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := s.readTreeRecursive(r2.Tree)
	if err != nil || len(entries) != 1 {
		t.Fatalf("readTreeRecursive: %v (%d)", err, len(entries))
	}
	if err := os.Remove(objectPath(s.dir, entries[0].Hash)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.readTreeWithSizes(r2.Tree); err == nil {
		t.Fatal("expected readTreeWithSizes to return error on missing blob")
	}
}
