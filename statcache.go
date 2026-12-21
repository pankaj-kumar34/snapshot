package snapshot

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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
		if !os.IsNotExist(err) {
			c.valid = false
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
	var buf strings.Builder
	for _, e := range c.entries {
		b, err := json.Marshal(e)
		if err != nil {
			return err
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := atomicWriteString(path, buf.String()); err != nil {
		return err
	}
	c.dirty = false
	return nil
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
	if !anyRacy(entries, prev) {
		return // every entry is already older than prev; the stamp is moot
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
