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

// Prune truncates each stream's history from the oldest end. A stream keeps
// the newest KeepLast snapshots and every snapshot younger than
// KeepYoungerThan (whichever retains more); the head is always kept.
//
// Because snapshots form a parent chain, truncating the tail changes the
// parent of the oldest retained commit and therefore the ID of every retained
// commit, head included. Commits are rewritten with their original tree,
// timestamp and change counts. The old-to-new translation is returned in
// PruneResult.Mapping; callers holding snapshot IDs must remap them.
func (s *Store) Prune(ctx context.Context, policy RetentionPolicy) (*PruneResult, error) {
	if !policy.AllowRewrite {
		return nil, ErrRewriteDisabled
	}
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	s.maint.Lock()
	defer s.maint.Unlock()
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
	keep, ok := retainCount(chain, policy, cutoff)
	if !ok {
		return nil // no retention criteria: nothing to prune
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
	nb, err := s.rewriteCommit(boundary, "")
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
	if err := writeRefDur(s.dir, stream, newIDs[0], s.dur); err != nil {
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

// rewriteCommit re-creates commit m with a new parent ID, preserving its tree,
// timestamp, stream and change counts.
func (s *Store) rewriteCommit(m *CommitMeta, newParent string) (string, error) {
	return s.writeCommitAt(m.Stream, m.Tree, newParent, m.FilesChanged, m.BytesChanged, m.Time, m.Roots)
}

var _ = filepath.Join

// retainCount returns how many of the newest commits (chain is newest-first)
// a policy keeps. ok is false when the policy sets no criteria.
func retainCount(chain []*CommitMeta, policy RetentionPolicy, cutoff time.Time) (int, bool) {
	if policy.KeepLast <= 0 && cutoff.IsZero() {
		return 0, false
	}
	keep := policy.KeepLast
	if !cutoff.IsZero() {
		// every snapshot at least as new as the cutoff (a prefix of the chain)
		younger := len(chain)
		for i, m := range chain {
			if m.Time.Before(cutoff) {
				younger = i
				break
			}
		}
		keep = max(keep, younger)
	}
	return keep, true
}
