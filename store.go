// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Durability controls how aggressively writes are synchronized to disk.
type Durability int

const (
	// DurabilityAlways fsyncs every object, tree, commit, and ref write.
	// Slowest, survives any crash point.
	DurabilityAlways Durability = iota
	// DurabilityCheckpoint fsyncs the commit and ref writes; blob and tree
	// writes rely on rename atomicity. Default.
	DurabilityCheckpoint
	// DurabilityFast relies on rename atomicity only.
	DurabilityFast
)

// Store is a snapshot repository rooted at a .snapshot directory.
// A Store is safe for concurrent use across different streams.
type Store struct {
	dir     string // absolute path to the .snapshot directory
	dur     Durability
	maxFile int64 // per-file capture limit; 0 disables
	lock    *flock
	mu      sync.Mutex // guards per-stream writers map
	writers map[string]*streamWriter
	closed  bool
	evOnce  sync.Once
	evCh    chan Event
}

// Open opens (or initializes) a snapshot store at dir, which is conventionally
// named ".snapshot". The directory is created if it does not exist.
func Open(dir string, opts ...Option) (*Store, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("snapshot: resolve store path: %w", err)
	}
	cfg := defaultConfig()
	for _, opt := range opts {
		if err := opt(cfg); err != nil {
			return nil, fmt.Errorf("snapshot: apply option: %w", err)
		}
	}
	for _, sub := range []string{"objects", "refs/streams"} {
		if err := os.MkdirAll(filepath.Join(abs, filepath.FromSlash(sub)), dirPerm); err != nil {
			return nil, fmt.Errorf("snapshot: init store: %w", err)
		}
	}
	fl, err := acquireFlock(filepath.Join(abs, "lock"), cfg.NonBlocking)
	if err != nil {
		return nil, err
	}
	return &Store{
		dir: abs, dur: cfg.Durability, maxFile: cfg.MaxFileSize,
		lock: fl, writers: map[string]*streamWriter{},
	}, nil
}

// Dir returns the absolute path of the store directory.
func (s *Store) Dir() string { return s.dir }

// Close releases the store lock and blocks until in-flight snapshots finish.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	ws := make([]*streamWriter, 0, len(s.writers))
	for _, w := range s.writers {
		ws = append(ws, w)
	}
	s.closed = true
	s.mu.Unlock()
	for _, w := range ws {
		// Acquire-and-release barrier: blocks until in-flight snapshots for
		// this stream finish. Lock() waits for the current holder; the flag
		// check inside makes the critical section non-empty for staticcheck.
		w.mu.Lock()
		_ = w.drained
		w.drained = true
		w.mu.Unlock()
	}
	return s.lock.release()
}

// ErrStoreClosed is returned by operations on a closed Store.
var ErrStoreClosed = errors.New("snapshot: store is closed")

// ErrNotFound is returned when a snapshot id or stream does not exist.
var ErrNotFound = errors.New("snapshot: not found")

func (s *Store) checkOpen() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrStoreClosed
	}
	return nil
}

// Option configures a Store at Open time.
type Option func(*config) error

type config struct {
	Durability  Durability
	NonBlocking bool // TryLock instead of blocking flock
	MaxFileSize int64
}

func defaultConfig() *config {
	return &config{Durability: DurabilityCheckpoint, MaxFileSize: defaultMaxFileSize}
}

// WithDurability sets the durability mode.
func WithDurability(d Durability) Option {
	return func(c *config) error { c.Durability = d; return nil }
}

// WithNonBlockingLock makes Open fail instead of waiting when another process
// holds the store lock. Useful for harnesses that should not block.
func WithNonBlockingLock() Option { return func(c *config) error { c.NonBlocking = true; return nil } }

// WithMaxFileSize sets the maximum file size captured in snapshots.
// Files larger than this are skipped. 0 disables the limit.
func WithMaxFileSize(n int64) Option { return func(c *config) error { c.MaxFileSize = n; return nil } }
