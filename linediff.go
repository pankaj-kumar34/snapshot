// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"bytes"
	"context"
	"fmt"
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
	pathDiffs, err := s.Diff(ctx, a, b)
	if err != nil {
		return nil, err
	}
	trees, err := s.loadDiffTrees(a, b)
	if err != nil {
		return nil, err
	}
	out := make([]LineDiff, 0, len(pathDiffs))
	emitted := 0
	for _, pd := range pathDiffs {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if limit > 0 && emitted >= limit {
			break
		}
		ld := s.buildLineDiff(trees, pd, limit-emitted)
		out = append(out, ld)
		emitted += len(ld.Lines)
	}
	return out, nil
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
	t := &diffTrees{a: map[string]Entry{}, b: map[string]Entry{}}
	if ea, err := s.readTreeRecursive(ma.Tree, ""); err == nil {
		for _, e := range ea {
			t.a[e.Path] = e
		}
	}
	if eb, err := s.readTreeRecursive(mb.Tree, ""); err == nil {
		for _, e := range eb {
			t.b[e.Path] = e
		}
	}
	return t, nil
}

// buildLineDiff produces the line diff for one changed path, capped at
// maxLines (0 = unlimited).
func (s *Store) buildLineDiff(t *diffTrees, pd DiffEntry, maxLines int) LineDiff {
	ld := LineDiff{Path: pd.Path, State: pd.State}
	ea, eb := t.a[pd.Path], t.b[pd.Path]
	oldLines := s.entryLines(&ea)
	newLines := s.entryLines(&eb)
	if isBinary(oldLines) || isBinary(newLines) {
		ld.Lines = []LineChange{{Kind: ' ', Text: "Binary file differs"}}
		return ld
	}
	ld.Lines = diffLinesLCS(oldLines, newLines)
	if maxLines > 0 && len(ld.Lines) > maxLines {
		ld.Lines = ld.Lines[:maxLines]
	}
	return ld
}

// entryLines decompresses one entry's blob into lines; unreadable blobs
// yield no lines.
func (s *Store) entryLines(e *Entry) []string {
	if e.Hash == "" {
		return nil
	}
	blob, err := s.readObject(e.Hash)
	if err != nil {
		return nil
	}
	return splitLines(blob)
}

func splitLines(data []byte) []string {
	if len(data) == 0 {
		return nil
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	return lines
}

func isBinary(lines []string) bool {
	for _, l := range lines {
		if strings.IndexByte(l, 0) >= 0 {
			return true
		}
	}
	return false
}

// diffLinesLCS computes a line diff using LCS-based matching (Myers-lite:
// dynamic programming LCS is fine for harness-scale files).
func diffLinesLCS(oldLines, newLines []string) []LineChange {
	n, m := len(oldLines), len(newLines)
	// guard: cap the DP table (files > ~5k lines fall back to whole-file replace)
	if n*m > maxLCSTable {
		out := make([]LineChange, 0, n+m)
		for _, l := range oldLines {
			out = append(out, LineChange{Kind: '-', Text: l})
		}
		for _, l := range newLines {
			out = append(out, LineChange{Kind: '+', Text: l})
		}
		return out
	}
	// LCS length table
	dp := make([][]int, n+1)
	for i := range dp {
		dp[i] = make([]int, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if oldLines[i] == newLines[j] {
				dp[i][j] = dp[i+1][j+1] + 1
			} else if dp[i+1][j] >= dp[i][j+1] {
				dp[i][j] = dp[i+1][j]
			} else {
				dp[i][j] = dp[i][j+1]
			}
		}
	}
	// walk
	var out []LineChange
	i, j := 0, 0
	for i < n && j < m {
		switch {
		case oldLines[i] == newLines[j]:
			out = append(out, LineChange{Kind: ' ', Text: oldLines[i]})
			i++
			j++
		case dp[i+1][j] >= dp[i][j+1]:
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
