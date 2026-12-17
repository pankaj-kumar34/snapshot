// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// statCache is the per-stream incremental index: for each file, the last
// captured stat + blob hash. Persisted as JSONL in .snapshot/cache/.
type statCache struct {
	entries map[string]Entry
	valid   bool // false = corrupt/missing; snapshot falls back to tree walk
	dirty   bool
}

func cachePath(dir, stream string) string {
	safe := strings.NewReplacer("/", "_", "\\", "_", "..", "_").Replace(stream)
	return filepath.Join(dir, "cache", safe+".statcache")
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
	c.entries = make(map[string]Entry, len(entries))
	for _, e := range entries {
		c.entries[e.Path] = e
	}
	c.valid = true
	c.dirty = true
}

func (c *statCache) replace(entries []Entry) {
	c.entries = make(map[string]Entry, len(entries))
	for _, e := range entries {
		c.entries[e.Path] = e
	}
	c.valid = true
	c.dirty = true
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
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.WriteString(buf.String()); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	c.dirty = false
	return nil
}

var _ = fmt.Sprintf
