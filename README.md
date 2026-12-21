# snapshot

A Go library that continuously snapshots a codebase while agents or tools modify it — built for embedding in agent harnesses, not shelling out.

Snapshots are Git-compatible commit objects stored in an isolated `.snapshot/` directory. The repository's normal Git index, refs, and history are never touched, but the store itself is fully readable with git plumbing:

```
git --git-dir .snapshot cat-file -t <snapshot-id>
git --git-dir .snapshot ls-tree -r <snapshot-id>
git --git-dir .snapshot log refs/streams/main
```

## Features

Highlights:

- **Library-first** public API, zero subprocesses
- **Stat-cache incremental engine**: unchanged files are never read or hashed; an unchanged 10k-file repo snapshots in ~100ms. Edits are detected by size+mode+mtime+ctime+inode, plus a racy-clean rule for files rewritten within the same timestamp tick
- **No idle churn**: the optional watcher scans only on filesystem events — a quiet tree costs zero CPU/IO
- **True rollback**: `Restore{Mirror: true}` deletes files not in the snapshot (merge mode available too)
- **Permanent snapshot IDs**: GC never rewrites commit ancestry
- **Bounded memory**: peak RAM ≈ one file's size
- **Git-verified interop**: round-trip validated against real `git cat-file`/`ls-tree` in CI tests

## snapshotctl (inspection CLI)

`cmd/snapshotctl` is a small CLI for exercising and inspecting a store.

```
go run ./cmd/snapshotctl demo                    # guided walk-through in a temp dir
go install github.com/pankaj-kumar34/snapshot/cmd/snapshotctl@latest

snapshotctl snap <root>          # take a snapshot (store: ./.snapshot, stream: main)
snapshotctl watch <root>         # snapshot on every change
snapshotctl log | streams | stats | verify
snapshotctl diff [-lines] HEAD~1 HEAD
snapshotctl ls HEAD              # files in a snapshot
snapshotctl cat HEAD~1 path/to/file
snapshotctl restore [-mirror] [-force] <id> <target>
snapshotctl restore-path <id> <path> <target>
snapshotctl gc [-dry-run] | prune -keep N | pack
snapshotctl git <args...>        # raw git plumbing against the store
```

Global flags: `-store DIR` (default `.snapshot`), `-stream NAME` (default `main`).
Ids accept a full hash, `HEAD`, or `HEAD~N`.

## Install

```
go get github.com/pankaj-kumar34/snapshot
```

## Usage

### Explicit checkpoints (harness hooks)

```go
store, err := snapshot.Open(".snapshot") // .snapshot/ is auto-created
if err != nil { ... }
defer store.Close()

ctx := context.Background()

// PostToolUse / pre-turn hook: capture a checkpoint
res, err := store.Snapshot(ctx, "agent-1", worktree)
if err != nil { ... }
if res.Commit != "" {
    fmt.Printf("checkpoint %s (%d files changed, %s)\n",
        res.Commit[:12], res.FilesChanged, res.Duration)
}
```

### Session API

```go
sess, err := store.NewSession(worktree)
res, _ := sess.Checkpoint(ctx)
ids, _ := sess.Log(ctx, 100) // newest first
```

### Browse and undo

```go
log, _ := store.Log(ctx, "agent-1", 50)
diff, _ := store.Diff(ctx, prevID, id) // []DiffEntry{Path, State: A/M/D}

// true rollback: exact copy of the snapshot's tree
store.Restore(ctx, id, target, snapshot.RestoreOpts{Mirror: true})

// or undo just what the agent broke:
store.RestorePath(ctx, id, "src/payments.go", "/tmp/fix", snapshot.RestoreOpts{})

// or merge without deleting extras:
store.Restore(ctx, id, target, snapshot.RestoreOpts{Force: true})
```

### Background watching (no idle scan)

```go
go store.Watch(ctx, "agent-1", worktree, snapshot.WatchOpts{
    Debounce:    200 * time.Millisecond,
    MinInterval: time.Second,
})

for ev := range store.Events() {
    switch ev.Kind {
    case snapshot.EventSnapshotCommitted:
        // ev.Commit, ev.Duration
    case snapshot.EventSnapshotFailed:
        // ev.Err — also see store.Verify(ctx)
    }
}
```

### Maintenance

```go
n, err := store.Verify(ctx)          // re-hash every reachable object
res, err := store.GC(ctx, snapshot.GCOptions{DryRun: true})
```

## API surface

| Call | Purpose |
|---|---|
| `Open(dir, opts...)` | Open/create a store (flock-protected, `WithNonBlockingLock`, `WithDurability`, `WithMaxFileSize`) |
| `Snapshot(ctx, stream, root)` | Incremental checkpoint; no-op returns `Commit: ""` |
| `Log(ctx, stream, limit)` | History, newest first |
| `Diff(ctx, a, b)` | Path-level A/M/D between any two snapshots |
| `Restore(ctx, id, target, opts)` | Full-tree restore (merge or mirror) |
| `RestorePath(ctx, id, path, target, opts)` | Single file/directory restore |
| `Watch(ctx, stream, root, opts)` | Event-driven watcher (optional) |
| `Events()` | Commit/failed/watcher-error channel |
| `NewSession(worktree)` | Bundled stream handle || `Verify(ctx)` | Integrity scrub |
| `GC(ctx, opts)` | Sweep unreachable objects (never rewrites ancestry) |
| `Prune(ctx, policy)` | Opt-in history truncation (rewrites ancestry; `Mapping` translates IDs) |
| `DiffLines(ctx, a, b, limit)` | Line-level unified diff between snapshots |

### Harness type (one-stop integration)

```go
h, _ := snapshot.NewHarness(worktree, snapshot.HarnessOptions{})
defer h.Close()

cp1, _ := h.Checkpoint(ctx)              // after each agent turn
changed, _, _ := h.ChangedSince(ctx, cp1.ID) // cheap pre-turn guard
diffs, _ := h.DiffLines(ctx, cp1.ID, cp2.ID, 200)
_ = h.Rollback(ctx, cp1.ID)              // true undo (mirror)
_ = h.RollbackPath(ctx, cp1.ID, "src/x.go") // surgical single-file undo
_ = h.Prune(ctx, snapshot.RetentionPolicy{KeepLast: 50, AllowRewrite: true})
```

## Guarantees

1. **Crash-safe**: object writes are temp-file + atomic rename; a kill -9 between writes leaves the previous head intact and GC sweeps debris. (Tested: interrupted-snapshot recovery, corrupted stat-cache fallback.)
2. **Concurrent-safe**: per-stream writer mutex; parallel streams run concurrently. Validated under `-race`.
3. **Incremental**: files with matching size+mode+mtime+ctime+inode reuse the cached hash without I/O; entries whose timestamps are not older than the last snapshot are re-read (git's racy-clean rule), so an edit that preserves size and mtime is still captured; corrupt cache → full-scan fallback that still diffs correctly.
4. **Git-inspectable**: every snapshot is a real commit object with a real tree; verified with `git cat-file`/`ls-tree`/`log` in tests.
5. **Restore-into-store refused**, path traversal rejected; symlinks captured git-style (mode 120000) and recreated on restore; mirror-restore never touches ignored dirs (the store survives full rollbacks inside the worktree).

## Current limitations

- Line diffs use LCS DP capped at ~5k×5k lines per file (larger fall back to whole-file replace).
- `Prune` rewrites ancestry (opt-in only): content-addressed commits embed their parent, so truncating history remaps every retained commit's ID. `PruneResult.Mapping` translates old→new IDs; without `AllowRewrite: true` nothing is ever rewritten.
- Locking: POSIX `flock` + Windows `LockFileEx` (both compile-verified; Windows path is runtime-untested).
- Files over `MaxFileSize` (default 10MB) are skipped.

## License

MIT
