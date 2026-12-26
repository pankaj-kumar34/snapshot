package snapshot

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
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

func TestPhase1BuildPackIdxUnsortedInput(t *testing.T) {
	// Construct two objects in reverse hash order so sorting swaps their offsets.
	payloadA := []byte("object-a")
	payloadB := []byte("object-b-longer-payload")
	hashHi := strings.Repeat("ff", 20)
	hashLo := strings.Repeat("01", 20)

	var buf bytes.Buffer
	buf.Write(make([]byte, 12)) // PACK header placeholder

	offHi := uint64(buf.Len())
	if err := writePackedObject(&buf, packObjBlob, payloadA); err != nil {
		t.Fatal(err)
	}
	crcHi := crc32.ChecksumIEEE(buf.Bytes()[offHi:])

	offLo := uint64(buf.Len())
	if err := writePackedObject(&buf, packObjBlob, payloadB); err != nil {
		t.Fatal(err)
	}
	crcLo := crc32.ChecksumIEEE(buf.Bytes()[offLo:])

	var sum [sha1RawLen]byte
	objs := []packedObj{
		{hash: hashHi, kind: packObjBlob, offset: offHi, crc: crcHi},
		{hash: hashLo, kind: packObjBlob, offset: offLo, crc: crcLo},
	}
	idx, err := buildPackIdx(objs, sum)
	if err != nil {
		t.Fatalf("buildPackIdx panicked or failed on unsorted input: %v", err)
	}
	// Layout: magic(4) + ver(4) + fanout(256*4) + shas(2*20) + crcs(2*4) + ...
	crcOff := 8 + packIdxFanoutCount*4 + len(objs)*sha1RawLen
	gotLo := binary.BigEndian.Uint32(idx[crcOff : crcOff+4])
	gotHi := binary.BigEndian.Uint32(idx[crcOff+4 : crcOff+8])
	if gotLo != crcLo || gotHi != crcHi {
		t.Fatalf("CRCs = (%#x, %#x), want (%#x, %#x)", gotLo, gotHi, crcLo, crcHi)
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

func TestPhase1PackReadRejectsShiftOverflowAndExtraBytes(t *testing.T) {
	// Header with 12 continuation bytes exceeds 64-bit size shift.
	badHdr := bytes.Repeat([]byte{0x80}, 12)
	badHdr = append(badHdr, 0x01)
	if _, _, _, err := readPackEntryHeader(bytes.NewReader(badHdr), int64(len(badHdr)), 0); err == nil {
		t.Fatal("expected varint shift overflow error")
	}

	// Inflate a payload whose compressed stream is longer than declared size.
	var zbuf bytes.Buffer
	zw := zlib.NewWriter(&zbuf)
	if _, err := zw.Write([]byte("hello world")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	zbytes := zbuf.Bytes()
	if _, err := inflateExact(bytes.NewReader(zbytes), int64(len(zbytes)), 0, 5); err == nil {
		t.Fatal("expected error when inflated payload exceeds declared size")
	}
}

func TestPhase1SinkVerifyDetectsCorruptCommitAndTree(t *testing.T) {
	ctx := context.Background()
	work := t.TempDir()
	s, err := Open(filepath.Join(work, ".snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	writeFile(t, work, "a.txt", "v1")
	res, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		t.Fatal(err)
	}

	sink, err := NewSink(filepath.Join(work, "backup"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Replicate(ctx, s); err != nil {
		t.Fatal(err)
	}

	// Corrupt the tree object with valid zlib-compressed framed bytes.
	rewriteLoose := func(hash string, kind objectKind, payload []byte) {
		t.Helper()
		var zbuf bytes.Buffer
		zw := zlib.NewWriter(&zbuf)
		framed := append(append([]byte{}, []byte(string(kind)+" ")...), []byte("1\x00")...)
		framed = append(framed, payload...)
		if _, err := zw.Write(framed); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(objectPath(sink.Dir(), hash), zbuf.Bytes(), filePerm); err != nil {
			t.Fatal(err)
		}
	}

	treePath := objectPath(sink.Dir(), res.Tree)
	origTree, err := os.ReadFile(treePath)
	if err != nil {
		t.Fatal(err)
	}
	rewriteLoose(res.Tree, kindTree, []byte("x"))
	if _, err := sink.VerifySink(ctx); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("expected tree hash mismatch, got %v", err)
	}
	if err := os.WriteFile(treePath, origTree, filePerm); err != nil {
		t.Fatal(err)
	}

	// Corrupt the commit object with valid zlib-compressed framed bytes.
	rewriteLoose(res.Commit, kindCommit, []byte("x"))
	if _, err := sink.VerifySink(ctx); err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("expected commit hash mismatch, got %v", err)
	}
}

func TestPhase1ReadTreeWithSizesAndDiffLinesPropagateMissingBlob(t *testing.T) {
	ctx := context.Background()
	s, work := testStore(t)
	writeFile(t, work, "a.txt", "hello\n")
	r1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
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
	if _, err := s.DiffLines(ctx, r1.Commit, r2.Commit, 0); err == nil {
		t.Fatal("expected DiffLines to return error on missing blob")
	}
}
