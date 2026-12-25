package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Harness is the batteries-included integration point for agent harnesses.
// It bundles store setup, stream naming, checkpoint-on-turn, and rollback:
//
//	h, err := snapshot.NewHarness(worktree) // opens .snapshot inside worktree
//	if err != nil { ... }
//	defer h.Close()
//
//	// in a PostToolUse / pre-turn hook:
//	cp, err := h.Checkpoint(ctx)
//	if err != nil { ... }
//
//	// when the agent ruins something:
//	_ = h.Rollback(ctx, cp.ID)              // mirror-restore the whole tree
//	_ = h.RollbackPath(ctx, cp.ID, "src/x.go") // or just one file
//
//	// before a turn, cheap guard:
//	changed, _ := h.ChangedSince(ctx, lastCP.ID)
//
//	// end of session:
//	_ = h.Prune(ctx, snapshot.RetentionPolicy{KeepLast: 50, AllowRewrite: true})
type Harness struct {
	store  *Store
	stream string
	root   string
}

// Checkpoint is a captured snapshot handle usable for rollback and diffs.
type Checkpoint struct {
	// ID is the commit hash. Empty means "nothing changed since last
	// checkpoint" — Rollback to it targets the previous real checkpoint.
	ID       string
	Time     time.Time
	Changed  int
	Bytes    int64
	Duration time.Duration
}

// HarnessOptions configures NewHarness.
type HarnessOptions struct {
	// Stream name; default "main".
	Stream string
	// StoreDir overrides the store location (default "<worktree>/.snapshot").
	StoreDir string
	// Durability overrides the default (DurabilityCheckpoint).
	Durability Durability
	// NonBlocking makes store open fail instead of waiting on the flock.
	NonBlocking bool
	// MaxFileSize per-file capture limit (0 = default 10MB, <0 = unlimited).
	MaxFileSize int64
}

// NewHarness opens a store inside worktree and returns a ready Harness.
func NewHarness(worktree string, opts HarnessOptions) (*Harness, error) {
	stream := opts.Stream
	if stream == "" {
		stream = "main"
	}
	storeDir := opts.StoreDir
	if storeDir == "" {
		storeDir = filepath.Join(worktree, ".snapshot")
	}
	var o []Option
	if opts.Durability != 0 {
		o = append(o, WithDurability(opts.Durability))
	}
	if opts.NonBlocking {
		o = append(o, WithNonBlockingLock())
	}
	if opts.MaxFileSize < 0 {
		o = append(o, WithMaxFileSize(0))
	} else if opts.MaxFileSize > 0 {
		o = append(o, WithMaxFileSize(opts.MaxFileSize))
	}
	store, err := Open(storeDir, o...)
	if err != nil {
		return nil, fmt.Errorf("snapshot: open harness store: %w", err)
	}
	return &Harness{store: store, stream: stream, root: worktree}, nil
}

// Checkpoint captures the current worktree state. If nothing changed since
// the last snapshot, the returned Checkpoint has ID "" — handle it by
// keeping the previous checkpoint as the rollback target.
func (h *Harness) Checkpoint(ctx context.Context) (*Checkpoint, error) {
	res, err := h.store.Snapshot(ctx, h.stream, h.root)
	if err != nil {
		return nil, err
	}
	return &Checkpoint{
		ID:       res.Commit,
		Time:     time.Now(),
		Changed:  res.FilesChanged,
		Bytes:    res.BytesChanged,
		Duration: res.Duration,
	}, nil
}

// Rollback mirror-restores the whole worktree to a checkpoint. Mirror mode
// deletes files that did not exist in the checkpoint — a true undo.
// An empty ID restores to the most recent real snapshot.
func (h *Harness) Rollback(ctx context.Context, cpID string) error {
	id := cpID
	if id == "" {
		var err error
		id, err = h.latestID(ctx)
		if err != nil {
			return err
		}
		if id == "" {
			return ErrNotFound
		}
	}
	return h.store.Restore(ctx, id, h.root, RestoreOpts{Mirror: true, Force: true})
}

// RollbackPath undo-restores a single file or directory from a checkpoint,
// leaving everything else untouched.
func (h *Harness) RollbackPath(ctx context.Context, cpID, path string) error {
	id := cpID
	if id == "" {
		var err error
		id, err = h.latestID(ctx)
		if err != nil {
			return err
		}
		if id == "" {
			return ErrNotFound
		}
	}
	return h.store.RestorePath(ctx, id, path, h.root, RestoreOpts{Force: true})
}

// ChangedSince reports whether the worktree differs from a checkpoint.
// Implementation: run an incremental Snapshot (cheap with the stat-cache)
// and check whether it produced a commit. Side effect: it commits a new
// checkpoint if things changed — usually what a pre-turn hook wants anyway.
func (h *Harness) ChangedSince(ctx context.Context, cpID string) (bool, *Checkpoint, error) {
	cp, err := h.Checkpoint(ctx)
	if err != nil {
		return false, nil, err
	}
	// An empty cp.ID means "no new snapshot"; the worktree then equals the
	// current head, which may still differ from the checkpoint asked about.
	head := cp.ID
	if head == "" {
		if head, err = h.latestID(ctx); err != nil {
			return false, nil, err
		}
	}
	return head != "" && head != cpID, cp, nil
}

// History lists checkpoints newest-first.
func (h *Harness) History(ctx context.Context, limit int) ([]LogEntry, error) {
	return h.store.Log(ctx, h.stream, limit)
}

// Diff shows what changed between two checkpoints (path level).
func (h *Harness) Diff(ctx context.Context, from, to string) ([]DiffEntry, error) {
	return h.store.Diff(ctx, from, to)
}

// DiffLines shows line-level changes between two checkpoints.
func (h *Harness) DiffLines(ctx context.Context, from, to string, limit int) ([]LineDiff, error) {
	return h.store.DiffLines(ctx, from, to, limit)
}

// Events exposes the store event channel (for watch mode).
func (h *Harness) Events() <-chan Event { return h.store.Events() }

// StartWatch launches the event-driven watcher in a goroutine. Cancel via
// the context.
func (h *Harness) StartWatch(ctx context.Context, opts WatchOpts) {
	go func() {
		//nolint:errcheck // watch runs until ctx cancel; ctx.Err() is the "error"
		_ = h.store.Watch(ctx, h.stream, h.root, opts)
	}()
}

// Prune trims history (see RetentionPolicy for the ancestry caveat).
func (h *Harness) Prune(ctx context.Context, policy RetentionPolicy) (*PruneResult, error) {
	return h.store.Prune(ctx, policy)
}

// Fork creates a new stream branching from cpID (for chat branching).
func (h *Harness) Fork(ctx context.Context, cpID, newStream string) error {
	return h.store.Fork(ctx, cpID, newStream)
}

// DeleteStream removes the harness stream so GC can reclaim unreferenced
// objects without changing surviving checkpoint IDs.
func (h *Harness) DeleteStream() error {
	return h.store.DeleteStream(h.stream)
}

// Verify checks store integrity.
func (h *Harness) Verify(ctx context.Context) (int, error) {
	return h.store.Verify(ctx)
}

// Store exposes the underlying store for advanced use.
func (h *Harness) Store() *Store { return h.store }

// Close releases the store lock.
func (h *Harness) Close() error { return h.store.Close() }

// latestID resolves the newest real snapshot, following empty no-op results.
func (h *Harness) latestID(ctx context.Context) (string, error) {
	log, err := h.store.Log(ctx, h.stream, 1)
	if err != nil {
		return "", err
	}
	if len(log) == 0 {
		return "", nil
	}
	return log[0].Commit, nil
}

var _ = os.Getpid
