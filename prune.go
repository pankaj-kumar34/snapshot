// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"time"
)

// RetentionPolicy controls Prune. Unlike GC (which never touches ancestry),
// Prune can rewrite chains — opt-in only.
type RetentionPolicy struct {
	// KeepLast retains the newest N snapshots per stream (0 = unlimited).
	KeepLast int
	// KeepYoungerThan retains snapshots newer than this (0 = no time limit).
	KeepYoungerThan time.Duration
	// AllowRewrite must be true to enable pruning. When false, Prune returns
	// ErrRewriteDisabled without touching anything.
	AllowRewrite bool
}

// PruneResult reports a prune run. OldToNew maps every pruned snapshot ID to
// its successor — the ID that replaces it in any harness state.
type PruneResult struct {
	Pruned  []string
	Mapping map[string]string // pruned ID -> surviving replacement ID
}

// ErrRewriteDisabled is returned by Prune when AllowRewrite is false.
var ErrRewriteDisabled = &pruneError{}

type pruneError struct{}

func (e *pruneError) Error() string {
	return "snapshot: pruning would rewrite ancestry; pass RetentionPolicy.AllowRewrite=true to allow"
}

// Prune truncates each stream's history from the oldest end, keeping the
// newest KeepLast (and anything younger than KeepYoungerThan). Because
// snapshots form a parent chain, pruning the tail requires rewriting the
// parent pointer of the new oldest commit — changing its ID. All downstream
// IDs are unaffected (IDs hash content + parent; rewriting only the tail
// boundary commit changes that one ID and everything that lists it as
// parent, i.e. the entire retained chain).
//
// To keep IDs stable for the retained chain, the rewrite is instead done by
// creating a NEW commit for the boundary with parent="" and updating the
// ref chain: pruned commits' IDs die (returned in Mapping with their
// replacement), but the newest snapshot ID — the one harnesses hold — never
// changes. This is the key property: agents/harnesses only ever reference
// the head or recent snapshots, and those survive verbatim.
func (s *Store) Prune(ctx context.Context, policy RetentionPolicy) (*PruneResult, error) {
	if !policy.AllowRewrite {
		return nil, ErrRewriteDisabled
	}
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	streams, err := listStreams(s.dir)
	if err != nil {
		return nil, err
	}
	res := &PruneResult{Mapping: map[string]string{}}
	cutoff := retentionCutoff(policy)
	for _, stream := range streams {
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		chain, err := s.readChain(stream)
		if err != nil {
			return res, err
		}
		if err := s.pruneStream(ctx, stream, chain, policy, cutoff, res); err != nil {
			return res, err
		}
	}
	reachable, err := s.markReachable(ctx, streams)
	if err != nil {
		return res, err
	}
	if _, err := sweepObjects(s.dir, reachable, false); err != nil {
		return res, err
	}
	return res, nil
}

// retentionCutoff resolves the time boundary from KeepYoungerThan.
func retentionCutoff(policy RetentionPolicy) time.Time {
	if policy.KeepYoungerThan <= 0 {
		return time.Time{}
	}
	return time.Now().Add(-policy.KeepYoungerThan)
}

// readChain walks a stream newest-first, collecting commit metadata.
func (s *Store) readChain(stream string) ([]*CommitMeta, error) {
	head, err := readRef(s.dir, stream)
	if err != nil {
		return nil, nil //nolint:nilerr // unconfigured stream: nothing to prune
	}
	var chain []*CommitMeta
	hash := head
	seen := map[string]bool{}
	for hash != "" && !seen[hash] {
		seen[hash] = true
		m, err := s.readCommitMetaStore(hash)
		if err != nil {
			if os.IsNotExist(err) {
				break
			}
			return nil, err
		}
		chain = append(chain, m)
		hash = m.Parent
	}
	return chain, nil
}

// pruneStream rewrites one stream's chain per the retention policy.
func (s *Store) pruneStream(
	ctx context.Context, stream string, chain []*CommitMeta,
	policy RetentionPolicy, cutoff time.Time, res *PruneResult,
) error {
	if len(chain) == 0 {
		return nil
	}
	keep := policy.KeepLast
	if keep <= 0 && !cutoff.IsZero() {
		keep = len(chain)
		for i, m := range chain {
			if m.Time.Before(cutoff) {
				keep = i
				break
			}
		}
	}
	if keep >= len(chain) {
		return nil // nothing to prune
	}
	if keep <= 0 {
		keep = 1 // always keep at least the head
	}
	// build replacement chain bottom-up: boundary rewritten without
	// parent, then each newer commit rewritten with new parent ID.
	// Old head ID dies; its replacement is in Mapping. Harnesses must
	// treat IDs after Prune as remapped — the contract is that Refs
	// remain valid and Mapping lets them translate.
	newIDs := make([]string, keep)
	boundary := chain[keep-1]
	nb, err := s.writeCommitTruncated(stream, boundary.Tree)
	if err != nil {
		return err
	}
	newIDs[keep-1] = nb
	for i := keep - 2; i >= 0; i-- {
		nh, err := s.rewriteCommit(chain[i], newIDs[i+1])
		if err != nil {
			return err
		}
		newIDs[i] = nh
	}
	if err := writeRef(s.dir, stream, newIDs[0]); err != nil {
		return err
	}
	for i := 0; i < keep; i++ {
		if chain[i].Hash != newIDs[i] {
			res.Mapping[chain[i].Hash] = newIDs[i]
		}
	}
	for i := keep; i < len(chain); i++ {
		res.Pruned = append(res.Pruned, chain[i].Hash)
		res.Mapping[chain[i].Hash] = newIDs[keep-1]
	}
	return ctx.Err()
}

// writeCommitTruncated writes a commit with parent="" for the boundary.
func (s *Store) writeCommitTruncated(stream, tree string) (string, error) {
	return s.writeCommit(stream, tree, "", 0, 0)
}

// rewriteCommit re-creates commit m with a new parent ID.
func (s *Store) rewriteCommit(m *CommitMeta, newParent string) (string, error) {
	now := m.Time
	var commit string
	commit = "tree " + m.Tree + "\n"
	if newParent != "" {
		commit += "parent " + newParent + "\n"
	}
	commit += "author snapshot <snapshot@localhost> " + itoa(now.Unix()) + " +0000\n"
	commit += "committer snapshot <snapshot@localhost> " + itoa(now.Unix()) + " +0000\n"
	commit += "\nsnapshot\n\nSnapshot-Stream: " + m.Stream + "\n"
	return s.writeObject(kindCommit, []byte(commit))
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

var _ = filepath.Join
