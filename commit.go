package snapshot

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// writeCommit serializes and stores a commit object.
func (s *Store) writeCommit(
	stream, tree, parent string, filesChanged int, bytesChanged int64, rootIDs []string,
) (string, error) {
	return s.writeCommitAt(stream, tree, parent, filesChanged, bytesChanged, time.Now(), rootIDs)
}

// writeCommitAt is writeCommit with an explicit commit time (used by Prune to
// preserve the original timestamps of rewritten commits).
func (s *Store) writeCommitAt(
	stream, tree, parent string, filesChanged int, bytesChanged int64, at time.Time, rootIDs []string,
) (string, error) {
	now := at.UTC()
	var buf bytes.Buffer
	buf.WriteString("tree ")
	buf.WriteString(tree)
	buf.WriteString("\n")
	if parent != "" {
		buf.WriteString("parent ")
		buf.WriteString(parent)
		buf.WriteString("\n")
	}
	ts := now.Unix()
	fmt.Fprintf(&buf, "author snapshot <snapshot@localhost> %d +0000\n", ts)
	fmt.Fprintf(&buf, "committer snapshot <snapshot@localhost> %d +0000\n\n", ts)
	fmt.Fprintf(&buf, "snapshot\n\nSnapshot-Stream: %s\n", stream)
	fmt.Fprintf(&buf, "Snapshot-Files-Changed: %d\n", filesChanged)
	fmt.Fprintf(&buf, "Snapshot-Bytes-Changed: %d\n", bytesChanged)
	if len(rootIDs) > 0 {
		fmt.Fprintf(&buf, "Snapshot-Roots: %s\n", strings.Join(rootIDs, ","))
	}
	return s.writeObject(kindCommit, buf.Bytes())
}

// CommitMeta carries parsed commit metadata.
type CommitMeta struct {
	Hash         string
	Tree         string
	Parent       string
	Stream       string
	Time         time.Time
	FilesChanged int
	BytesChanged int64
	Roots        []string
}

// readCommitMetaStore reads commit metadata through the pack-aware object
// path (loose, then pack).
func (s *Store) readCommitMetaStore(hash string) (*CommitMeta, error) {
	payload, err := s.readObject(hash)
	if err != nil {
		return nil, err
	}
	return parseCommitBody(hash, payload), nil
}

// parseCommitPayload decodes a full git-framed commit object.
func parseCommitPayload(hash string, framed []byte) (*CommitMeta, error) {
	payload := framed
	if i := bytes.IndexByte(payload, 0); i >= 0 {
		payload = payload[i+1:]
	}
	return parseCommitBody(hash, payload), nil
}

// parseCommitBody decodes an unframed commit object body.
func parseCommitBody(hash string, payload []byte) *CommitMeta {
	m := &CommitMeta{Hash: hash, Time: time.Time{}}
	inBody := false
	for line := range strings.SplitSeq(string(payload), "\n") {
		if line == "" {
			inBody = true
			continue
		}
		if !inBody {
			switch {
			case strings.HasPrefix(line, "tree "):
				m.Tree = strings.TrimPrefix(line, "tree ")
			case strings.HasPrefix(line, "parent "):
				m.Parent = strings.TrimPrefix(line, "parent ")
			case strings.HasPrefix(line, "author "):
				m.Time = parseGitTimestamp(line)
			}
			continue
		}
		switch {
		case strings.HasPrefix(line, "Snapshot-Stream: "):
			m.Stream = strings.TrimPrefix(line, "Snapshot-Stream: ")
		case strings.HasPrefix(line, "Snapshot-Files-Changed: "):
			if n, err := strconv.Atoi(strings.TrimPrefix(line, "Snapshot-Files-Changed: ")); err == nil {
				m.FilesChanged = n
			}
		case strings.HasPrefix(line, "Snapshot-Bytes-Changed: "):
			if n, err := strconv.ParseInt(strings.TrimPrefix(line, "Snapshot-Bytes-Changed: "), 10, 64); err == nil {
				m.BytesChanged = n
			}
		case strings.HasPrefix(line, "Snapshot-Roots: "):
			raw := strings.TrimSpace(strings.TrimPrefix(line, "Snapshot-Roots: "))
			if raw != "" {
				m.Roots = strings.Split(raw, ",")
			}
		}
	}
	return m
}

// parseGitTimestamp extracts the Unix seconds from a git "author name <email> ts tz" line.
func parseGitTimestamp(line string) time.Time {
	lt := strings.LastIndex(line, ">")
	if lt < 0 || lt+1 >= len(line) {
		return time.Time{}
	}
	fields := strings.Fields(line[lt+1:])
	if len(fields) == 0 {
		return time.Time{}
	}
	secs, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.Unix(secs, 0).UTC()
}
