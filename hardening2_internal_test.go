package snapshot

import (
	"bytes"
	"os"
	"testing"
)

func TestStreamNameEncodingRoundTrip(t *testing.T) {
	for _, name := range []string{
		"main", "agent-1", "a/b", "a_b", "a\\b", "a..b", ".", "..", ".hidden", "trail.", "trail ",
		"100%", "%2F", "a:b*c?d\"e<f>g|h", "ünï", "tab\tname",
	} {
		enc := encodeStreamName(name)
		if enc == "" || enc == "." || enc == ".." {
			t.Errorf("%q encodes to unsafe %q", name, enc)
		}
		for _, c := range []byte(enc) {
			if c == '/' || c == '\\' {
				t.Errorf("%q encodes with path separator: %q", name, enc)
			}
		}
		dec, ok := decodeStreamName(enc)
		if !ok || dec != name {
			t.Errorf("round trip %q -> %q -> %q (ok=%v)", name, enc, dec, ok)
		}
	}
	if encodeStreamName("main") != "main" {
		t.Error("ordinary names must be unchanged")
	}
	for _, bad := range []string{".tmp-123", "a%2", "a%zz", "a%2f"} {
		if _, ok := decodeStreamName(bad); ok {
			t.Errorf("%q should not decode", bad)
		}
	}
}

// readCommitMeta reads a loose commit straight from a store directory.
func readCommitMeta(dir, hash string) (*CommitMeta, error) {
	data, err := os.ReadFile(objectPath(dir, hash))
	if err != nil {
		return nil, err
	}
	payload, err := newZlibReader(data)
	if err != nil {
		return nil, err
	}
	if i := bytes.IndexByte(payload, 0); i >= 0 {
		payload = payload[i+1:]
	}
	return parseCommitBody(hash, payload), nil
}
