package snapshot

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

// EventKind classifies store events for harness integration.
type EventKind string

const (
	EventSnapshotCommitted EventKind = "committed"
	EventSnapshotFailed    EventKind = "failed"
	EventNothingChanged    EventKind = "unchanged"
	EventWatcherError      EventKind = "watcher-error"
)

// Event is emitted on the store's event channel.
type Event struct {
	Kind     EventKind
	Stream   string
	Commit   string
	Err      error
	Duration time.Duration
}

// Events returns a channel receiving store events. The channel is created on
// first call and shared. It is never closed; stop reading when you stop the
// Store or the watcher.
func (s *Store) Events() <-chan Event {
	s.evOnce.Do(func() {
		s.evCh = make(chan Event, eventBufferSize)
	})
	return s.evCh
}

func (s *Store) emit(e Event) {
	s.evOnce.Do(func() { s.evCh = make(chan Event, eventBufferSize) })
	select {
	case s.evCh <- e:
	default: // drop on overflow; harnesses must not depend on every event
	}
}

// WatchOpts configures a background watcher for one stream.
type WatchOpts struct {
	// Debounce quiet period after the last fs event before snapshotting.
	// Default 200ms.
	Debounce time.Duration
	// MinInterval between snapshots even under sustained writes. Default 1s.
	MinInterval time.Duration
}

// Watch drives explicit checkpoints for stream/root whenever the tree
// changes. It emits events and blocks until ctx is canceled. Unlike
// polling watchers there is NO idle periodic scan: a quiet tree costs zero.
func (s *Store) Watch(ctx context.Context, stream, root string, opts WatchOpts) error {
	if err := s.checkOpen(); err != nil {
		return err
	}
	if opts.Debounce <= 0 {
		opts.Debounce = defaultDebounce
	}
	if opts.MinInterval <= 0 {
		opts.MinInterval = time.Second
	}
	w, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	defer w.Close()

	ign := loadIgnore(root)
	if err := addRecursive(w, root, ign, root); err != nil {
		return err
	}

	s.emit(Event{Kind: EventNothingChanged, Stream: stream})

	timer := time.NewTimer(opts.Debounce)
	if !timer.Stop() {
		<-timer.C
	}

	return s.watchLoop(ctx, stream, root, opts, w, &watchState{timer: timer, ign: ign, first: true})
}

// watchState carries mutable watch-loop state.
type watchState struct {
	mu       sync.Mutex
	timer    *time.Timer
	lastSnap time.Time
	first    bool
	ign      *ignoreMatcher
}

// addRecursive registers all non-ignored directories under sub with the
// watcher, evaluating ignore rules relative to root.
func addRecursive(w *fsnotify.Watcher, root string, ign *ignoreMatcher, sub string) error {
	return walkDirsFrom(root, sub, ign, func(dir string) error {
		return w.Add(dir)
	})
}

// handleEvent processes one fs event and reschedules the debounce timer.
func (s *Store) handleEvent(
	ev fsnotify.Event, stream, root string, w *fsnotify.Watcher, st *watchState, opts WatchOpts,
) {
	if filepath.Base(ev.Name) == ".gitignore" &&
		ev.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Rename|fsnotify.Remove) != 0 {
		st.ign = loadIgnore(root)
		if err := addRecursive(w, root, st.ign, root); err != nil {
			s.emit(Event{Kind: EventWatcherError, Stream: stream, Err: err})
		}
	}
	if ev.Op&fsnotify.Create != 0 && isDir(ev.Name) {
		if err := addRecursive(w, root, st.ign, ev.Name); err != nil {
			s.emit(Event{Kind: EventWatcherError, Stream: stream, Err: err})
		}
	}
	if s.restoring.Load() > 0 {
		return // suppress watcher churn while Restore/Revert mutates the worktree
	}
	if ev.Name != "" {
		dir := isDir(ev.Name)
		if st.ign.Match(relSlash(root, ev.Name), dir || ev.Op&fsnotify.Remove != 0) {
			return
		}
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.timer.Stop() {
		select {
		case <-st.timer.C:
		default:
		}
	}
	// enforce min interval without ever shortening the debounce window
	d := opts.Debounce
	if since := time.Since(st.lastSnap); !st.first && since < opts.MinInterval {
		d = max(d, opts.MinInterval-since)
	}
	st.timer.Reset(d)
}

// watchLoop runs the select loop until ctx is canceled or the watcher dies.
// Snapshots run in a single background goroutine so w.Events stays drained
// under heavy write bursts.
func (s *Store) runWatchSnapshot(
	ctx context.Context, stream, root string, st *watchState, snapDone chan<- struct{},
) {
	defer func() {
		st.mu.Lock()
		st.lastSnap = time.Now()
		st.first = false
		st.mu.Unlock()
		select {
		case snapDone <- struct{}{}:
		default:
		}
	}()
	res, err := s.Snapshot(ctx, stream, root)
	if err != nil {
		if ctx.Err() == nil {
			s.emit(Event{Kind: EventSnapshotFailed, Stream: stream, Err: err})
		}
		return
	}
	if res.Commit == "" {
		return
	}
	s.emit(Event{Kind: EventSnapshotCommitted, Stream: stream, Commit: res.Commit, Duration: res.Duration})
}

func (s *Store) watchLoop(
	ctx context.Context, stream, root string, opts WatchOpts, w *fsnotify.Watcher, st *watchState,
) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	snapDone := make(chan struct{}, 1)
	snapRunning := false
	snapPending := false

	startSnap := func() {
		snapRunning = true
		snapPending = false
		wg.Go(func() { s.runWatchSnapshot(ctx, stream, root, st, snapDone) })
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-w.Events:
			if !ok {
				return nil
			}
			s.handleEvent(ev, stream, root, w, st, opts)
		case err, ok := <-w.Errors:
			if !ok {
				return nil
			}
			s.emit(Event{Kind: EventWatcherError, Stream: stream, Err: err})
			if errors.Is(err, fsnotify.ErrEventOverflow) {
				// Events were lost: re-register dirs and schedule a catch-up snapshot.
				if rerr := addRecursive(w, root, st.ign, root); rerr != nil {
					s.emit(Event{Kind: EventWatcherError, Stream: stream, Err: rerr})
				}
				st.mu.Lock()
				st.timer.Reset(opts.Debounce)
				st.mu.Unlock()
			}
		case <-st.timer.C:
			if snapRunning {
				snapPending = true
				continue
			}
			startSnap()
		case <-snapDone:
			snapRunning = false
			if snapPending {
				startSnap()
			}
		}
	}
}
