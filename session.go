// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC © Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"context"
	"path/filepath"
)

// snapshotStream ties a worktree to a named stream for repeated checkpoints.
type Session struct {
	store    *Store
	Stream   string
	RootPath string
}

// defaultSessionStream is the stream used by Store.NewSession.
const defaultSessionStream = "main"

// NewSession registers (or reuses) a stream rooted at worktree and returns a
// convenience handle for repeated snapshots.
func (s *Store) NewSession(worktree string) (*Session, error) {
	abs, err := filepath.Abs(worktree)
	if err != nil {
		return nil, err
	}
	se := &Session{store: s, Stream: defaultSessionStream, RootPath: abs}
	return se, nil
}

// Checkpoint captures the current worktree state.
func (se *Session) Checkpoint(ctx context.Context) (*SnapshotResult, error) {
	return se.store.Snapshot(ctx, se.Stream, se.RootPath)
}

// Log is shorthand for the stream's history.
func (se *Session) Log(ctx context.Context, limit int) ([]LogEntry, error) {
	return se.store.Log(ctx, se.Stream, limit)
}
