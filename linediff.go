package snapshot

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
)

// LineDiff is the line-level difference for one changed file between two
// snapshots.
type LineDiff struct {
	Path  string
	State string // "A", "M", "D"
	Lines []LineChange
}

// LineChange is one hunk line.
type LineChange struct {
	Kind byte // '+' added, '-' removed, ' ' context
	Text string
}

// DiffLines produces a unified-style line diff for changed files between two
// snapshots. Unchanged files are skipped. Binary files (containing a NUL byte
// in the first 8KB) produce a single "Binary file" marker line.
// limit caps the total number of emitted lines (0 = unlimited).
func (s *Store) DiffLines(ctx context.Context, a, b string, limit int) ([]LineDiff, error) {
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	s.maint.RLock()
	defer s.maint.RUnlock()
	trees, err := s.loadDiffTrees(a, b)
	if err != nil {
		return nil, err
	}
	pathDiffs := diffMaps(trees.a, trees.b)
	out := make([]LineDiff, 0, len(pathDiffs))
	emitted := 0
	for _, pd := range pathDiffs {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if limit > 0 && emitted >= limit {
			break
		}
		ld, err := s.buildLineDiff(trees, pd, limit-emitted)
		if err != nil {
			return nil, err
		}
		out = append(out, ld)
		emitted += len(ld.Lines)
	}
	return out, nil
}

// diffMaps computes sorted path-level diffs between two tree entry maps.
func diffMaps(a, b map[string]Entry) []DiffEntry {
	var out []DiffEntry
	for path, e := range b {
		o, ok := a[path]
		if !ok {
			out = append(out, DiffEntry{Path: path, State: "A"})
		} else if o.Hash != e.Hash || o.Mode != e.Mode {
			out = append(out, DiffEntry{Path: path, State: "M"})
		}
	}
	for path := range a {
		if _, ok := b[path]; !ok {
			out = append(out, DiffEntry{Path: path, State: "D"})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

// diffTrees maps path -> entry for both sides of a diff.
type diffTrees struct {
	a, b map[string]Entry
}

// loadDiffTrees reads both snapshot trees for a line diff.
func (s *Store) loadDiffTrees(a, b string) (*diffTrees, error) {
	ma, err := s.readCommitMetaStore(a)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", a, err)
	}
	mb, err := s.readCommitMetaStore(b)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve %s: %w", b, err)
	}
	ea, err := s.readTreeRecursive(ma.Tree)
	if err != nil {
		return nil, err
	}
	eb, err := s.readTreeRecursive(mb.Tree)
	if err != nil {
		return nil, err
	}
	t := &diffTrees{
		a: make(map[string]Entry, len(ea)),
		b: make(map[string]Entry, len(eb)),
	}
	for _, e := range ea {
		t.a[e.Path] = e
	}
	for _, e := range eb {
		t.b[e.Path] = e
	}
	return t, nil
}

// buildLineDiff produces the line diff for one changed path, capped at
// maxLines (0 = unlimited).
func (s *Store) buildLineDiff(t *diffTrees, pd DiffEntry, maxLines int) (LineDiff, error) {
	ld := LineDiff{Path: pd.Path, State: pd.State}
	ea, eb := t.a[pd.Path], t.b[pd.Path]
	oldBlob, err := s.entryBlob(&ea)
	if err != nil {
		return LineDiff{}, fmt.Errorf("snapshot: diff %s: %w", pd.Path, err)
	}
	newBlob, err := s.entryBlob(&eb)
	if err != nil {
		return LineDiff{}, fmt.Errorf("snapshot: diff %s: %w", pd.Path, err)
	}
	if isBinaryBytes(oldBlob) || isBinaryBytes(newBlob) {
		ld.Lines = []LineChange{{Kind: ' ', Text: "Binary file differs"}}
		return ld, nil
	}
	ld.Lines = diffLinesLCS(splitLines(oldBlob), splitLines(newBlob))
	if maxLines > 0 && len(ld.Lines) > maxLines {
		ld.Lines = ld.Lines[:maxLines]
	}
	return ld, nil
}

// entryBlob reads one entry's raw blob bytes.
func (s *Store) entryBlob(e *Entry) ([]byte, error) {
	if e.Hash == "" {
		return nil, nil
	}
	return s.readObject(e.Hash)
}

func splitLines(data []byte) []string {
	if len(data) == 0 {
		return nil
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	return lines
}

const binaryProbeBytes = 8192

func isBinaryBytes(data []byte) bool {
	if len(data) > binaryProbeBytes {
		data = data[:binaryProbeBytes]
	}
	return bytes.IndexByte(data, 0) >= 0
}

// diffLinesLCS computes a line diff using LCS-based matching (Myers-lite:
// dynamic programming LCS is fine for harness-scale files). Common prefix and
// suffix lines are trimmed first to keep the DP table small.
func diffLinesLCS(oldLines, newLines []string) []LineChange {
	prefix := 0
	for prefix < len(oldLines) && prefix < len(newLines) && oldLines[prefix] == newLines[prefix] {
		prefix++
	}
	oldEnd, newEnd := len(oldLines), len(newLines)
	for oldEnd > prefix && newEnd > prefix && oldLines[oldEnd-1] == newLines[newEnd-1] {
		oldEnd--
		newEnd--
	}

	midOld := oldLines[prefix:oldEnd]
	midNew := newLines[prefix:newEnd]
	n, m := len(midOld), len(midNew)

	out := make([]LineChange, 0, len(oldLines)+len(newLines)-prefix-(len(oldLines)-oldEnd))
	for i := 0; i < prefix; i++ {
		out = append(out, LineChange{Kind: ' ', Text: oldLines[i]})
	}

	// guard: cap the DP table (files > ~5k differing lines fall back to replace)
	if n*m > maxLCSTable {
		for _, l := range midOld {
			out = append(out, LineChange{Kind: '-', Text: l})
		}
		for _, l := range midNew {
			out = append(out, LineChange{Kind: '+', Text: l})
		}
	} else if n > 0 || m > 0 {
		out = append(out, lcsChanges(midOld, midNew)...)
	}

	for i := oldEnd; i < len(oldLines); i++ {
		out = append(out, LineChange{Kind: ' ', Text: oldLines[i]})
	}
	return out
}

// lcsChanges builds the edit script for two line slices using a flat LCS DP table.
func lcsChanges(oldLines, newLines []string) []LineChange {
	n, m := len(oldLines), len(newLines)
	stride := m + 1
	dp := make([]int, (n+1)*stride)
	for i := n - 1; i >= 0; i-- {
		row := i * stride
		nextRow := row + stride
		for j := m - 1; j >= 0; j-- {
			if oldLines[i] == newLines[j] {
				dp[row+j] = dp[nextRow+j+1] + 1
			} else if dp[nextRow+j] >= dp[row+j+1] {
				dp[row+j] = dp[nextRow+j]
			} else {
				dp[row+j] = dp[row+j+1]
			}
		}
	}
	var out []LineChange
	i, j := 0, 0
	for i < n && j < m {
		row := i * stride
		nextRow := row + stride
		switch {
		case oldLines[i] == newLines[j]:
			out = append(out, LineChange{Kind: ' ', Text: oldLines[i]})
			i++
			j++
		case dp[nextRow+j] >= dp[row+j+1]:
			out = append(out, LineChange{Kind: '-', Text: oldLines[i]})
			i++
		default:
			out = append(out, LineChange{Kind: '+', Text: newLines[j]})
			j++
		}
	}
	for ; i < n; i++ {
		out = append(out, LineChange{Kind: '-', Text: oldLines[i]})
	}
	for ; j < m; j++ {
		out = append(out, LineChange{Kind: '+', Text: newLines[j]})
	}
	return out
}

// FormatUnified renders LineDiffs as a unified-diff-like string.
func FormatUnified(diffs []LineDiff) string {
	var buf bytes.Buffer
	for _, d := range diffs {
		fmt.Fprintf(&buf, "--- %s\n+++ %s\n", d.Path, d.Path)
		for _, lc := range d.Lines {
			buf.WriteByte(lc.Kind)
			buf.WriteByte(' ')
			buf.WriteString(lc.Text)
			buf.WriteByte('\n')
		}
	}
	return buf.String()
}
