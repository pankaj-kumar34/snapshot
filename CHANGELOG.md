# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/) and the
project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [2.0.0] - 2026-12-26

Streamlined `snapshot` to a zero-dependency, stdlib-only, agent-first core
library.

### Breaking Changes
- **Module path**: bumped to `github.com/pankaj-kumar34/snapshot/v2`.
- **Removed `Session` wrapper** (`Store.NewSession`, `Session.Checkpoint`,
  `Session.Log`). Use `Store` or `Harness` directly.
- **Removed `fsnotify` watcher & event channel** (`Store.Watch`, `Store.Events`,
  `Harness.StartWatch`, `Harness.Events`, `Event`, `EventKind`, `WatchOpts`).
  Agent harnesses invoke checkpoints deterministically from tool hooks.
- **Removed line-level LCS diff engine** (`Store.DiffLines`,
  `Harness.DiffLines`, `LineDiff`, `LineChange`, `FormatUnified`). Path-level
  `Store.Diff` / `Harness.Diff` remain.
- **Removed ancestry-rewriting `Prune`** (`Store.Prune`, `Harness.Prune`,
  `RetentionPolicy`, `PruneResult`, `ErrRewriteDisabled`). Delete old streams
  with `DeleteStream` and reclaim orphans with `GC` without rewriting IDs.
- **Removed `Sink` off-directory replication** (`NewSink`, `Sink.Replicate`,
  `Sink.VerifySink`, `Sink.Dir`).
- **Removed packfile engine** (`Store.Pack`, `PackResult`, `PackThreshold`).
  All objects are stored as loose Git-compatible SHA-1 objects.

### Changed
- **Zero external dependencies**: dropped `github.com/fsnotify/fsnotify` and
  `golang.org/x/sys` from `go.mod`.
- **Smaller core**: removed ~3,200 lines of code and tests; `go test -race ./...`
  runtime dropped from ~119s to ~10s.

## [1.0.0] - 2026-12-26

### Breaking Changes
- Removed deprecated ignored fields from `GCOptions` (`KeepPerStream`,
  `KeepDuration`, `MaxStoreBytes`).
- Removed unused `*Store` parameter from `Sink.VerifySink`
  (now `VerifySink(ctx context.Context) (int, error)`).

### Added
- **Packfile compaction in `GC`**: `Store.GC` now removes packfiles with no
  reachable objects and repacks packs containing a mix of reachable and
  unreachable objects (with `DryRun` estimates).
- **Persistent replication state**: `Sink` persists its `pushed` stream-head
  map to `pushed.json` across restarts so `Replicate` skips already-pushed
  history.

### Fixed
- **Object error propagation**: `readRawObject` and `readFromPack` now return
  non-`ErrNotExist` errors (e.g. `EACCES`/`EISDIR`/pack corruption) instead of
  masking them as `os.ErrNotExist`; `readTreeWithSizes`, `DiffLines`, and
  `Sink.copyObject` propagate read/open errors cleanly.
- **Packfile CRC ordering**: `buildPackIdx` computes CRC32s before sorting
  entries by hash, preventing panics or invalid CRCs on unsorted input.
- **Pack reader bounds**: `readPackEntryHeader` rejects varint shift overflow
  and `inflateExact` caps output to the declared size while rejecting trailing
  bytes; `parseLooseObject` checks exact `"blob "`/`"tree "`/`"commit "` headers.
- **Stat-cache safety**: `decodeBinaryStatCache` rejects impossible entry
  counts and trailing bytes; `anyRacy` delegates to `racyClean` so `CTime == 0`
  entries settle cleanly.
- **`VerifySink` completeness**: verifies commit and tree SHA-1 hashes in
  addition to blobs, and `copyObject` fsyncs temp files and parent directories.
- **`RevertRoots` lock scope**: holds `s.maint.RLock()` across both the
  optional safety snapshot and the revert itself, closing the race window with
  `DeleteStream`/`Prune`.
- **Windows portability**: `encodeStreamName` escapes reserved device names
  (`CON`, `PRN`, `AUX`, `NUL`, `COM1`–`COM9`, `LPT1`–`LPT9`); `lockRange` checks
  `ERROR_LOCK_VIOLATION`; `flock.release()` calls `UnlockFileEx`.

### Performance
- Reused `zlibWriterPool` in `writePackedObject`.
- Flattened `lcsChanges` DP table from `[][]int` to a single `[]int`.
- Parsed unframed commit payloads directly in `readCommitMetaStore`.
- Cached per-root `.gitignore` matchers (`rootIgns`) in `SnapshotRoots`.

### Changed
- Deduplicated Git tree parsing (`parseTreeEntry` + `modeTree`), atomic file
  writes (`atomicWriteFile`), parallel worker pool (`runParallel[T]`), and path
  diffing (`diffMaps`); replaced custom `indexByte`/`bytesIndexByte`/
  `hasPrefix`/`trimSuffix` with stdlib equivalents.
- Extracted `commit.go` from `snapshot.go` and `revert.go` from `multiroots.go`.
- Removed dead `var _ = ...` placeholders and unused imports.

## [0.5.2] - 2026-12-26

### Fixed
- **Empty-folder baseline commit**: `Snapshot`, `SnapshotRoots`, and
  `Harness.Checkpoint` now create a root commit with an empty tree when a
  stream has no head yet — even if the folder is empty — so the returned ID is
  never `""` and the first turn of a new chat can be undone cleanly.
  Subsequent no-op snapshots on the still-empty folder return the same ID with
  `Changed`/`IsNew` set to `false`.
- **Empty roots in `SnapshotRoots`**: recorded root IDs in the `Snapshot-Roots`
  commit trailer so `PreviewRevert` and `RevertRoots` delete files later added
  to a previously-empty root while still leaving folders added after that
  commit untouched.

### Performance
- Avoided full `oldByPath`/`nowByPath` map allocations in `bytesChangedOf`.
- Indexed nested `.gitignore` matchers by directory path for `O(depth)` lookup
  in `ignoreMatcher.Match`.

## [0.5.1] - 2026-12-26

### Fixed
- `checkpointIgnore` now loads nested `.gitignore` blobs from the target
  checkpoint so `Restore`, `PreviewRevert`, and `RevertRoots` do not delete
  files ignored by subfolder `.gitignore` rules.
- `fileMatchesEntry` now checks `MaxFileSize` / known size and streams content
  directly into SHA-1 via `io.Copy` instead of `io.ReadAll`.

### Performance
- `scanRoot`, `findExtraFiles`, and `mirrorDeleteCount` skip per-directory
  `filepath.EvalSymlinks` calls when the store directory is outside the scanned
  root (`storeDirIfInsideRoot`).
- `Store.ReadFile` now descends tree objects component-by-component instead of
  walking the entire recursive tree.

## [0.5.0] - 2026-12-26

### Added
- **Multi-folder agent-first API**: `SnapshotRoots`, `PreviewRevert` (read-only),
  incremental `RevertRoots` (skips unchanged files to preserve mtimes and
  supports pre-revert safety snapshots via `RevertOpts.SaveCurrent` / `RedoID`),
  `RevertPath` (preserves full relative paths for files and directories),
  `Fork`, and `DeleteStream` (reclaim abandoned chat streams via `GC` without
  rewriting surviving IDs).
- `SnapshotResult.Changed` reports whether a new commit was written.
- `Harness.Checkpoint` now always returns the valid head commit `ID` even on
  no-op turns, with `Checkpoint.IsNew` indicating whether a new commit was
  created.
- `Harness.Rollback` now uses incremental mirror restore (skips unchanged files
  and invalidates in-memory stat cache).
- `Harness.Fork` and `Harness.DeleteStream` helpers.
- `Store.ListFiles` and `Store.ReadFile` helpers.
- **Nested `.gitignore` support**: subfolder `.gitignore` rules are scoped to
  their relative path with negation and deeper-rule precedence.
- Parallel worker pool hashing in `SnapshotRoots` (`captureChangedRoots`).

### Changed
- Removed Git alternates (`WithAlternates`, `WithExtraObjectDirs`,
  `HarnessOptions.UseGitAlternates`) and external pack delta decoding
  (`OFS_DELTA`/`REF_DELTA`) so snapshots are fully self-contained and never
  depend on `.git/objects`.
- Removed `cmd/snapshotctl` CLI so the repository is library-only.

### Fixed
- **Restore safety**: handle file↔directory type collisions, refuse traversing
  intermediate symlink directories, write restored files atomically via
  temp-file + rename, load mirror-delete ignore rules from the checkpoint's
  `.gitignore`, and always exclude custom `StoreDir` locations in both
  `scanRoot` and `mirrorDelete`.
- **RestorePath**: normalize paths and reject `RestoreOpts.Mirror` on
  sub-paths so it cannot delete unrelated files.
- **Snapshot TOCTOU**: open files with `O_NOFOLLOW` on Unix, re-stat via the
  open descriptor, enforce `MaxFileSize`, and update entry metadata from the
  descriptor.
- **racyClean**: check `MTime >= stamp` even when `CTime == 0`.
- **Concurrency & FDs**: guard `Log`, `Diff`, `DiffLines`, `Restore`, and
  `RestorePath` with `s.maint.RLock()`; suppress watcher churn while restoring;
  re-add watched directories on `.gitignore` changes and `ErrEventOverflow`;
  synchronize `Store.Close()` against active maintenance/reads; close old
  `*packReader` descriptors in `Pack()`.
- **Object framing**: track zlib compression explicitly instead of sniffing
  byte 0 (`0x78`).
- **GC**: sweep orphaned objects and stale `.tmp-*` files even when no streams
  exist.
- **VerifySink**: verify blob hashes, not just file existence.
- **Ignore matcher**: anchor patterns containing a middle `/` to root per
  gitignore spec.
- **snapshotctl**: strict `HEAD~N` parsing (rejects trailing garbage).
- **NewHarness**: use `filepath.Join(worktree, ".snapshot")`.
- Removed duplicate `syncDir` on `refs/streams` under `DurabilityAlways`.

## [0.4.2] - 2026-12-25

### Fixed
- **Files vanishing mid-snapshot**: a file deleted between the directory scan
  and the content read (e.g. a plugin folder being removed) no longer aborts the
  whole snapshot with `snapshot: read <path>: no such file or directory`. The
  entry is dropped, or recorded as a deletion if it existed in the previous
  snapshot.

## [0.4.1] - 2026-12-25

### Fixed
- **Cancellable mirror restore**: `Restore` with `Mirror` now checks the context
  while deleting extra files and empty directories, so a cancelled restore stops
  instead of walking the whole worktree to the end.

## [0.4.0] - 2026-12-18

### Fixed
- **Stat-cache false negatives**: a same-size edit whose mtime was preserved (as
  `cp -p`, `tar -x`, `rsync -a` and `git checkout` of an older blob all do) was
  silently missed — `Snapshot` returned an empty commit and the new bytes were
  never stored. The cache identity is now size+mode+mtime+**ctime+inode**, and
  files whose timestamps are not older than the snapshot that cached them are
  re-read (git's "racy clean" rule), so edits made inside one timestamp tick on
  coarse-mtime filesystems are also caught. A steady-state no-op snapshot still
  performs no file reads and no index rewrite.
- **GC/Prune racing snapshots**: `GC` and `Prune` now exclude running snapshots
  (shared/exclusive store lock). Previously a sweep between a snapshot's blob
  writes and its ref update could delete the new blobs, and `Prune` could
  overwrite a freshly written head.
- **Packed objects**: `Sink.Replicate` silently produced an empty/broken
  replica after `Pack` (it only handled loose objects) and now copies packed
  and alternate-backed objects. Tree read errors fail the replication instead
  of being skipped and marked done. Snapshot recovery from a corrupt stat cache
  no longer fails when history is packed.
- **Stream names**: names are now encoded injectively into file names. Before,
  `a/b` and `a_b` (and names differing around `..`) shared one ref and stat
  cache. Names such as `main` are unchanged; streams created with `/`, `\` or
  `..` in older versions were stored under the old mangled name and appear
  under that name (`a_b`).
- **Prune** keeps each commit's timestamp and change counts (they were reset),
  applies `KeepYoungerThan` together with `KeepLast` as documented, and treats a
  policy with no criteria as a no-op instead of keeping only the head.
- `Harness.ChangedSince` compares against the checkpoint it is given even when
  another checkpoint was taken in between.
- Watcher: re-snapshots after an inotify overflow; `.gitignore` is re-read only
  when a `.gitignore` is created (not on every file creation).
- `VerifySink` verifies the sink from its own objects (commits, trees, blobs).

### Durability
- Stream refs are fsynced before the rename (unless `DurabilityFast`); packs
  and indexes are fsynced, and the pack directory synced, before loose objects
  are deleted. A pack is published to readers before loose copies are removed.
- `Pack` bounds a single pack to 256 MiB (the rest stays loose for the next
  call) instead of buffering every loose object.
- `GC` removes stale (>1h) `.tmp-*` files, which it never did before.

### Changed
- `GCOptions.KeepPerStream`, `KeepDuration` and `MaxStoreBytes` are deprecated
  and were always ignored; GC only deletes unreachable objects. `snapshotctl gc`
  lost its misleading `-keep` flag.
- `Events()` is documented as never closed.
- Removed the remaining IBM license headers.

### Added
- `Entry.CTime` and `Entry.Ino`, populated from the platform stat (Linux, BSD
  and macOS; zero elsewhere, where the racy rule is skipped). `cache/<stream>.stamp`
  records the validating snapshot's start time.

## [0.3.3] - 2026-12-18

### Fixed
- Windows: `WithNonBlockingLock` blocked forever because
  `LOCKFILE_FAIL_IMMEDIATELY` was defined as `0x10` instead of `0x1`.
- Windows: `DurabilityAlways` failed with "Access is denied" because
  directories cannot be opened/fsynced there; `syncDir` is now a no-op on
  Windows.
- CI: the test step runs under bash so PowerShell no longer mangles
  `-coverprofile=coverage.out`; added a 5m test timeout.

## [0.3.2] - 2026-12-18

### Fixed
- `Verify` now checks the whole history (every ancestor commit), every tree
  including sub-directories, and every blob. Previously it only checked the
  head commit's root tree and files.
- `Verify` reads objects through the normal lookup path, so it no longer
  reports packed or alternate-backed objects as missing.

## [0.3.1] - 2026-12-18

### Fixed
- `Open` now writes `HEAD` (`ref: refs/streams/main`) in the store, so
  `git --git-dir .snapshot ...` works out of the box as documented.

## [0.3.0] - 2026-12-18

### Added
- `cmd/snapshotctl`: inspection/demo CLI (`demo`, `snap`, `watch`, `log`,
  `streams`, `diff [-lines]`, `ls`, `cat`, `stats`, `verify`, `restore`,
  `restore-path`, `gc`, `prune`, `pack`, `git`).

## [0.2.9] - 2026-12-18

### Performance
- Unchanged subtrees are reused between snapshots: only directories that
  contain a changed path are re-serialized, hashed and written. Directory
  hashes are remembered per stream and discarded whenever the head moves or a
  snapshot fails.

## [0.2.8] - 2026-12-18

### Performance
- The per-stream stat cache is kept in memory between snapshots and reused
  while the stream head is unchanged, instead of being re-read and re-parsed
  from disk each time. Unchanged-snapshot allocations on a 10k-file tree drop
  ~60% (152k to 62k) and memory ~45% (25 MB to 14 MB).

## [0.2.7] - 2026-12-18

### Changed
- Changed files are now written to the store as soon as they are hashed instead
  of being held in memory until the commit, so peak memory scales with the
  number of workers rather than the whole batch of changes.
- `stripContent` now actually drops file contents (it previously only copied
  them, leaving content referenced by the in-memory stat cache).

## [0.2.6] - 2026-12-18

### Performance
- Tree reads no longer read and decompress every blob just to fill
  `Entry.Size`; sizes are loaded only when rebuilding the stat cache. Restore
  allocations roughly halved (86 MB to 43 MB) and ~21% faster.
- `writeTree` serializes directories in a single pass instead of rescanning all
  entries per directory.

## [0.2.5] - 2026-12-18

### Security
- `Restore`/`RestorePath` resolve symlinks before checking whether the target
  lies inside the store, so a symlink pointing into `.snapshot` is refused.

## [0.2.4] - 2026-12-18

### Fixed
- `Log` now really returns `FilesChanged`/`BytesChanged` and stream: the commit
  parser stopped at the first blank line, so body trailers were never read.
- `RestorePath` restores symlinks as symlinks (it wrote them as regular files);
  it now shares the write path with `Restore`.
- `validateInside` no longer rejects names that merely start with `..`.
- Malformed numeric commit trailers are ignored instead of silently discarded
  (fixes errcheck lint findings).

### Removed
- Dead `sync.Mutex` placeholder in `snapshot.go`.

## [0.2.3] - 2026-12-18

### Fixed
- `Log` now parses the commit timestamp into `CommitMeta.Time`.

### Changed
- Removed IBM license headers and the `goheader` lint rule.
- Bumped `go` directive to 1.26.11.

## [0.2.2] - 2026-12-17

### Fixed
- `Log` now returns `FilesChanged`/`BytesChanged` (they were written into
  commit messages but never parsed back, so every history entry showed 0).

## [0.2.1] - 2026-12-17

### Added
- **Alternates**: `WithAlternates(dir)` / `WithExtraObjectDirs` / Harness
  `UseGitAlternates` — read blobs already committed in `.git/objects` instead
  of duplicating them; writes always land in the snapshot store so snapshots
  stay durable after git GC.
- **Parallel hashing**: changed files are read+hashed with a bounded worker
  pool (serial below 8 files); first error wins, context-cancellable.
- **Replication sink**: `Sink.Replicate` mirrors objects and stream refs to a
  second directory incrementally; `VerifySink` checks completeness.
- **Packfiles**: `Store.Pack` consolidates loose objects into git-compatible
  `pack-*.pack`/`pack-*.idx` past 512 loose objects (trailer SHA-1, CRC32s in
  idx); the read path is pack-aware (loose → pack → alternates), and
  `git verify-pack` validates the output.

## [0.1.0] - 2026-12-17

### Added
- Library-first snapshotting of codebases while agents or tools modify them.
- Git-compatible object store (`.snapshot/`): blobs, trees, commits, stream
  refs — inspectable with `git --git-dir .snapshot cat-file/ls-tree/log`.
- Incremental snapshots via a persistent per-stream stat-cache; unchanged
  files are never re-read or re-hashed (~100ms unchanged snapshot at 10k files).
- Durability modes: `DurabilityAlways` (fsync everything),
  `DurabilityCheckpoint` (default; fsync commit+ref), `DurabilityFast`.
- Public API: `Open`, `Store.Snapshot/Log/Diff/DiffLines/Restore/RestorePath/
  Watch/Events/Verify/GC/Prune/NewSession`, `Harness` integration type with
  `Checkpoint/Rollback/RollbackPath/ChangedSince`.
- True rollback via `Restore{Mirror: true}`; merge mode via `Force`.
- Symlink capture and restore (git-style mode 120000).
- Gitignore-compatible ignore matcher with built-in ignores for `.snapshot`,
  `.git`, `node_modules`, `.venv`, `dist`, `build`, `.next`.
- Event-driven watcher (fsnotify, debounce, min-interval) — no idle periodic
  scan; a quiet tree costs zero I/O.
- Opt-in `Prune` with ancestry rewrite and ID mapping (`AllowRewrite` gate);
  GC without it never rewrites ancestry.
- Cross-process locking: POSIX flock and Windows LockFileEx.
- CI: test matrix (linux/mac/windows, race), golangci-lint v2, 6-target
  cross-compile, coverage gate ≥ 70%.

[0.1.0]: https://github.com/pankaj-kumar34/snapshot/releases/tag/v0.1.0
