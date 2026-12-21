package snapshot

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	statCacheMagic   = "SC1\x00"
	statCacheModeReg = 0
	statCacheModeExe = 1
	statCacheModeSym = 2
	statCacheModeRaw = 3
)

// statCache is the per-stream incremental index: for each file, the last
// captured stat + blob hash. Persisted as JSONL in .snapshot/cache/.
//
// Alongside it lives a tiny "<stream>.stamp" file naming the start time of the
// snapshot that last validated the entries. An entry whose timestamps are not
// older than that stamp is "racy clean": its content may have been rewritten
// inside the same clock tick as the read that cached it, so the hash is not
// trusted and the file is re-read on the next snapshot.
type statCache struct {
	entries map[string]Entry
	valid   bool // false = corrupt/missing; snapshot falls back to tree walk
	dirty   bool
}

func cachePath(dir, stream string) string {
	return filepath.Join(dir, "cache", encodeStreamName(stream)+".statcache")
}

// stampPath is the sidecar holding the validating snapshot's start time.
func stampPath(dir, stream string) string {
	return filepath.Join(dir, "cache", encodeStreamName(stream)+".stamp")
}

func loadStatCache(dir, stream string) *statCache {
	c := &statCache{entries: map[string]Entry{}, valid: true}
	data, err := os.ReadFile(cachePath(dir, stream))
	if err != nil {
		c.valid = false
		return c
	}
	if bytes.HasPrefix(data, []byte(statCacheMagic)) {
		if !decodeBinaryStatCache(data, c) {
			c.valid = false
			c.entries = map[string]Entry{}
		}
		return c
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var e Entry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			c.valid = false
			c.entries = map[string]Entry{}
			return c
		}
		c.entries[e.Path] = e
	}
	return c
}

func decodeBinaryStatCache(data []byte, c *statCache) bool {
	if len(data) < len(statCacheMagic)+4 {
		return false
	}
	pos := len(statCacheMagic)
	count := binary.BigEndian.Uint32(data[pos : pos+4])
	pos += 4
	entries := make(map[string]Entry, count)
	for range count {
		e, next, ok := decodeStatEntry(data, pos)
		if !ok {
			return false
		}
		entries[e.Path] = e
		pos = next
	}
	c.entries = entries
	return true
}

func decodeStatEntry(data []byte, pos int) (Entry, int, bool) {
	if pos+2 > len(data) {
		return Entry{}, 0, false
	}
	pathLen := int(binary.BigEndian.Uint16(data[pos : pos+2]))
	pos += 2
	if pos+pathLen+1 > len(data) {
		return Entry{}, 0, false
	}
	path := string(data[pos : pos+pathLen])
	pos += pathLen
	modeCode := data[pos]
	pos++
	var mode string
	switch modeCode {
	case statCacheModeReg:
		mode = modeFile
	case statCacheModeExe:
		mode = modeExecutable
	case statCacheModeSym:
		mode = modeSymlink
	case statCacheModeRaw:
		if pos+1 > len(data) {
			return Entry{}, 0, false
		}
		ml := int(data[pos])
		pos++
		if pos+ml > len(data) {
			return Entry{}, 0, false
		}
		mode = string(data[pos : pos+ml])
		pos += ml
	default:
		return Entry{}, 0, false
	}
	if pos+1 > len(data) {
		return Entry{}, 0, false
	}
	hasHash := data[pos]
	pos++
	var hash string
	if hasHash == 1 {
		if pos+sha1RawLen > len(data) {
			return Entry{}, 0, false
		}
		hash = encodeHex(data[pos : pos+sha1RawLen])
		pos += sha1RawLen
	}
	const statFieldBytes = 32 // Size + MTime + CTime + Ino
	if pos+statFieldBytes > len(data) {
		return Entry{}, 0, false
	}
	e := Entry{
		Path:  path,
		Mode:  mode,
		Hash:  hash,
		Size:  int64(binary.BigEndian.Uint64(data[pos : pos+8])),     //nolint:gosec // exact round-trip
		MTime: int64(binary.BigEndian.Uint64(data[pos+8 : pos+16])),  //nolint:gosec // exact round-trip
		CTime: int64(binary.BigEndian.Uint64(data[pos+16 : pos+24])), //nolint:gosec // exact round-trip
		Ino:   binary.BigEndian.Uint64(data[pos+24 : pos+32]),
	}
	return e, pos + statFieldBytes, true
}

func (c *statCache) resetWith(entries []Entry) {
	c.replace(entries)
}

// replace installs a fresh entry set. It marks the cache dirty only when an
// entry actually differs, so a no-op snapshot (which revalidates stats without
// changing any) does not rewrite the whole index file.
func (c *statCache) replace(entries []Entry) {
	next := make(map[string]Entry, len(entries))
	for _, e := range entries {
		next[e.Path] = e
	}
	if !c.sameEntries(next) {
		c.dirty = true
	}
	c.entries = next
	c.valid = true
}

// sameEntries reports whether next holds exactly the entries already cached.
func (c *statCache) sameEntries(next map[string]Entry) bool {
	if len(next) != len(c.entries) {
		return false
	}
	for path, e := range next {
		old, ok := c.entries[path]
		if !ok || !sameStatEntry(&old, &e) {
			return false
		}
	}
	return true
}

// sameStatEntry compares the persisted fields of two entries.
func sameStatEntry(a, b *Entry) bool {
	return a.Hash == b.Hash && a.Mode == b.Mode && a.Size == b.Size &&
		a.MTime == b.MTime && a.CTime == b.CTime && a.Ino == b.Ino
}

// saveIfDirty atomically persists the cache when it changed.
func (c *statCache) saveIfDirty(dir, stream string) error {
	if !c.dirty || !c.valid {
		return nil
	}
	path := cachePath(dir, stream)
	if err := os.MkdirAll(filepath.Dir(path), dirPerm); err != nil {
		return err
	}
	buf := encodeBinaryStatCache(c.entries)
	if err := atomicWriteBytes(path, buf); err != nil {
		return err
	}
	c.dirty = false
	return nil
}

func encodeBinaryStatCache(entries map[string]Entry) []byte {
	var buf []byte
	buf = append(buf, statCacheMagic...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(entries))) //nolint:gosec // repo entry count fits uint32
	for _, e := range entries {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(e.Path))) //nolint:gosec // path length bounded by OS
		buf = append(buf, e.Path...)
		switch e.Mode {
		case modeFile:
			buf = append(buf, statCacheModeReg)
		case modeExecutable:
			buf = append(buf, statCacheModeExe)
		case modeSymlink:
			buf = append(buf, statCacheModeSym)
		default:
			buf = append(buf, statCacheModeRaw, byte(len(e.Mode))) //nolint:gosec // git mode strings are <= 6 bytes
			buf = append(buf, e.Mode...)
		}
		if raw, err := decodeHex(e.Hash); err == nil {
			buf = append(buf, 1)
			buf = append(buf, raw...)
		} else {
			buf = append(buf, 0)
		}
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.Size))  //nolint:gosec // bit-exact round-trip of Entry.Size
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.MTime)) //nolint:gosec // bit-exact round-trip of Entry.MTime
		buf = binary.BigEndian.AppendUint64(buf, uint64(e.CTime)) //nolint:gosec // bit-exact round-trip of Entry.CTime
		buf = binary.BigEndian.AppendUint64(buf, e.Ino)
	}
	return buf
}

// atomicWriteBytes writes content via temp file + rename.
func atomicWriteBytes(path string, content []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// atomicWriteString writes content via temp file + rename.
func atomicWriteString(path, content string) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// loadStamp reads the validating snapshot's start time (UnixNano). A missing or
// unreadable stamp yields 0, which disables the racy-clean rule for this cache.
func loadStamp(dir, stream string) int64 {
	data, err := os.ReadFile(stampPath(dir, stream))
	if err != nil {
		return 0
	}
	ns, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0
	}
	return ns
}

// advanceStamp persists a new validating snapshot time, but only when it would
// actually change a decision: that is, when some cached entry is not older than
// the previous stamp and would otherwise be re-read forever. A steady-state
// no-op snapshot therefore writes nothing.
func advanceStamp(dir, stream string, prev, now int64, entries map[string]Entry) {
	if now <= prev {
		return
	}
	if prev != 0 && !anyRacy(entries, prev) {
		return // every entry is already older than prev; the stamp is moot
	}
	if prev == 0 && len(entries) == 0 {
		return
	}
	if err := os.MkdirAll(filepath.Join(dir, "cache"), dirPerm); err != nil {
		return
	}
	//nolint:errcheck // best-effort: a lost stamp only costs a future re-read
	_ = atomicWriteString(stampPath(dir, stream), strconv.FormatInt(now, 10)+"\n")
}

// anyRacy reports whether any entry's timestamps are not older than stamp.
func anyRacy(entries map[string]Entry, stamp int64) bool {
	if stamp == 0 {
		return false
	}
	for _, e := range entries {
		if e.CTime == 0 {
			continue // platform has no ctime; racy rule cannot apply
		}
		if e.MTime >= stamp || e.CTime >= stamp {
			return true
		}
	}
	return false
}
