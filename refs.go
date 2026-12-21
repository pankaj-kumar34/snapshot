package snapshot

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// writeRefDur stores a stream head atomically. Unless dur is DurabilityFast the
// temp file is fsynced before the rename, so a crash cannot leave an empty ref.
func writeRefDur(dir, stream, hash string, dur Durability) error {
	if err := validateStreamName(stream); err != nil {
		return err
	}
	path := refPath(dir, stream)
	if err := os.MkdirAll(filepath.Dir(path), dirPerm); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(hash + "\n"); err != nil {
		tmp.Close()
		return err
	}
	if dur != DurabilityFast {
		if err := tmp.Sync(); err != nil {
			tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	if dur != DurabilityFast {
		return syncDir(filepath.Dir(path))
	}
	return nil
}

// readRef loads a stream head commit hash. Returns ErrNotFound if unset.
func readRef(dir, stream string) (string, error) {
	if err := validateStreamName(stream); err != nil {
		return "", err
	}
	data, err := os.ReadFile(refPath(dir, stream))
	if err != nil {
		if os.IsNotExist(err) {
			return "", ErrNotFound
		}
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

func refPath(dir, stream string) string {
	return filepath.Join(dir, "refs", "streams", encodeStreamName(stream))
}

const hexUpper = "0123456789ABCDEF"

// encodeStreamName maps a stream name to a filesystem-safe file name. The
// mapping is injective (distinct streams never share a file): '%' and every
// byte that is unsafe on common filesystems is percent-encoded, as is a
// leading '.' and a trailing '.' or ' ' (so "." and ".." can never occur).
// Ordinary names such as "main" or "agent-1" are unchanged.
func encodeStreamName(name string) string {
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		c := name[i]
		unsafe := c < 0x20 || c == 0x7f || strings.IndexByte(`%/\:*?"<>|`, c) >= 0 ||
			(i == 0 && c == '.') || (i == len(name)-1 && (c == '.' || c == ' '))
		if unsafe {
			b.WriteByte('%')
			b.WriteByte(hexUpper[c>>4])
			b.WriteByte(hexUpper[c&0xf])
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

// decodeStreamName reverses encodeStreamName. ok is false for file names
// that are not valid encodings (stray files, temp files).
func decodeStreamName(file string) (string, bool) {
	var b strings.Builder
	for i := 0; i < len(file); i++ {
		if file[i] != '%' {
			b.WriteByte(file[i])
			continue
		}
		if i+2 >= len(file) {
			return "", false
		}
		hi, lo := strings.IndexByte(hexUpper, file[i+1]), strings.IndexByte(hexUpper, file[i+2])
		if hi < 0 || lo < 0 {
			return "", false
		}
		b.WriteByte(byte(hi<<4 | lo)) //nolint:gosec // hi and lo are < 16
		i += 2
	}
	name := b.String()
	if encodeStreamName(name) != file {
		return "", false // non-canonical (e.g. stray ".tmp-*" files)
	}
	return name, true
}

func validateStreamName(stream string) error {
	if stream == "" {
		return errors.New("snapshot: empty stream name")
	}
	if strings.ContainsAny(stream, "\x00") {
		return errors.New("snapshot: invalid stream name")
	}
	return nil
}

var _ = fmt.Sprintf
