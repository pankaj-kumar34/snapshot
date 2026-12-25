// Command snapshotctl is an inspection and demo CLI for the snapshot library.
//
//	snapshotctl demo                      # guided walk-through in a temp dir
//	snapshotctl [-store DIR] [-stream S] <command> [args]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pankaj-kumar34/snapshot"
)

const usage = `snapshotctl - inspect and exercise a snapshot store

Usage: snapshotctl [-store DIR] [-stream NAME] <command> [args]

Capture
  snap <root>                 take a snapshot of <root>
  watch <root>                snapshot on every change until Ctrl-C

Inspect
  streams                     list streams and their heads
  log [-n N]                  history of the stream, newest first
  diff <idA> <idB>            files added/modified/deleted between snapshots
  diff -lines <idA> <idB>     same, with unified line diffs
  ls <id>                     list files in a snapshot (git ls-tree)
  cat <id> <path>             print a file as of a snapshot
  stats                       object counts and store size
  verify                      check every object's integrity
  git <args...>               run git plumbing against the store, e.g.
                              snapshotctl git cat-file -p <id>

Restore
  restore [-mirror] [-force] <id> <target>
  restore-path [-force] <id> <path> <target>

Maintenance
  gc [-dry-run]               delete unreachable objects (never removes snapshots)
  prune -keep N               rewrite history keeping the newest N
  pack                        consolidate loose objects into a packfile

Other
  demo                        run an end-to-end walk-through in a temp dir
`

func main() {
	storeDir := flag.String("store", ".snapshot", "snapshot store directory")
	stream := flag.String("stream", "main", "stream name")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var err error
	switch args[0] {
	case "demo":
		err = demo(ctx)
	case "git":
		err = runGit(*storeDir, args[1:])
	default:
		err = run(ctx, *storeDir, *stream, args)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, dir, stream string, args []string) error {
	s, err := snapshot.Open(dir)
	if err != nil {
		return err
	}
	defer s.Close()
	cmd, rest := args[0], args[1:]

	switch cmd {
	case "snap":
		return cmdSnap(ctx, s, stream, rest)
	case "watch":
		return cmdWatch(ctx, s, stream, rest)
	case "streams":
		return cmdStreams(s)
	case "log":
		return cmdLog(ctx, s, stream, rest)
	case "diff":
		return cmdDiff(ctx, s, stream, rest)
	case "ls":
		return cmdLs(ctx, s, stream, rest)
	case "cat":
		return cmdCat(ctx, s, stream, rest)
	case "stats":
		return cmdStats(s)
	case "verify":
		n, err := s.Verify(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("OK: %d objects verified\n", n)
		return nil
	case "restore":
		return cmdRestore(ctx, s, stream, rest)
	case "restore-path":
		return cmdRestorePath(ctx, s, stream, rest)
	case "gc":
		return cmdGC(ctx, s, rest)
	case "prune":
		return cmdPrune(ctx, s, rest)
	case "pack":
		r, err := s.Pack(ctx)
		if err != nil {
			return err
		}
		fmt.Printf("packed %d objects (%d bytes)\n  %s\n  %s\n", r.ObjectsPacked, r.BytesPacked, r.PackFile, r.IdxFile)
		return nil
	}
	flag.Usage()
	return fmt.Errorf("unknown command %q", cmd)
}

func cmdSnap(ctx context.Context, s *snapshot.Store, stream string, a []string) error {
	if len(a) != 1 {
		return errors.New("usage: snap <root>")
	}
	r, err := s.Snapshot(ctx, stream, a[0])
	if err != nil {
		return err
	}
	printResult(r)
	return nil
}

func printResult(r *snapshot.SnapshotResult) {
	if r.Commit == "" {
		fmt.Printf("no changes (checked in %s)\n", r.Duration)
		return
	}
	fmt.Printf("snapshot %s\n  tree=%s files_changed=%d bytes_changed=%d skipped=%d took=%s\n",
		short(r.Commit), short(r.Tree), r.FilesChanged, r.BytesChanged, r.Skipped, r.Duration)
}

func cmdWatch(ctx context.Context, s *snapshot.Store, stream string, a []string) error {
	if len(a) != 1 {
		return errors.New("usage: watch <root>")
	}
	go func() {
		for ev := range s.Events() {
			fmt.Printf("[%s] event=%v stream=%s commit=%s err=%v took=%s\n",
				time.Now().Format("15:04:05"), ev.Kind, ev.Stream, short(ev.Commit), ev.Err, ev.Duration)
		}
	}()
	fmt.Println("watching", a[0], "(Ctrl-C to stop)")
	return s.Watch(ctx, stream, a[0], snapshot.WatchOpts{})
}

func cmdStreams(s *snapshot.Store) error {
	dir := filepath.Join(s.Dir(), "refs", "streams")
	ents, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Println("no streams yet")
			return nil
		}
		return err
	}
	for _, e := range ents {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".tmp-") {
			continue
		}
		name := decodeStreamName(e.Name())
		b, _ := os.ReadFile(filepath.Join(dir, e.Name()))
		fmt.Printf("%-20s %s\n", name, strings.TrimSpace(string(b)))
	}
	return nil
}

// decodeStreamName reverses percent-encoding used for ref filenames.
func decodeStreamName(file string) string {
	const hexUpper = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(file); i++ {
		if file[i] != '%' || i+2 >= len(file) {
			b.WriteByte(file[i])
			continue
		}
		hi := strings.IndexByte(hexUpper, file[i+1])
		lo := strings.IndexByte(hexUpper, file[i+2])
		if hi < 0 || lo < 0 {
			b.WriteByte(file[i])
			continue
		}
		b.WriteByte(byte(hi<<4 | lo))
		i += 2
	}
	return b.String()
}

func cmdLog(ctx context.Context, s *snapshot.Store, stream string, a []string) error {
	fl := flag.NewFlagSet("log", flag.ContinueOnError)
	n := fl.Int("n", 20, "max entries (0 = all)")
	if err := fl.Parse(a); err != nil {
		return err
	}
	es, err := s.Log(ctx, stream, *n)
	if err != nil {
		return err
	}
	if len(es) == 0 {
		fmt.Println("(empty)")
	}
	for _, e := range es {
		fmt.Printf("%s  %s  files=%-4d bytes=%-8d parent=%s\n",
			short(e.Commit), e.Time.Local().Format("2006-01-02 15:04:05"), e.FilesChanged, e.BytesChanged, short(e.Parent))
	}
	return nil
}

func cmdDiff(ctx context.Context, s *snapshot.Store, stream string, a []string) error {
	fl := flag.NewFlagSet("diff", flag.ContinueOnError)
	lines := fl.Bool("lines", false, "show unified line diffs")
	if err := fl.Parse(a); err != nil {
		return err
	}
	if fl.NArg() != 2 {
		return errors.New("usage: diff [-lines] <idA> <idB>")
	}
	ida, err := resolve(ctx, s, stream, fl.Arg(0))
	if err != nil {
		return err
	}
	idb, err := resolve(ctx, s, stream, fl.Arg(1))
	if err != nil {
		return err
	}
	if *lines {
		d, err := s.DiffLines(ctx, ida, idb, 0)
		if err != nil {
			return err
		}
		fmt.Print(snapshot.FormatUnified(d))
		return nil
	}
	d, err := s.Diff(ctx, ida, idb)
	if err != nil {
		return err
	}
	if len(d) == 0 {
		fmt.Println("(identical)")
	}
	for _, e := range d {
		fmt.Printf("%s  %s\n", e.State, e.Path)
	}
	return nil
}

func cmdLs(ctx context.Context, s *snapshot.Store, stream string, a []string) error {
	if len(a) != 1 {
		return errors.New("usage: ls <id|HEAD|HEAD~N>")
	}
	id, err := resolve(ctx, s, stream, a[0])
	if err != nil {
		return err
	}
	return runGit(s.Dir(), []string{"ls-tree", "-r", "-l", id})
}

func cmdCat(ctx context.Context, s *snapshot.Store, stream string, a []string) error {
	if len(a) != 2 {
		return errors.New("usage: cat <id|HEAD|HEAD~N> <path>")
	}
	id, err := resolve(ctx, s, stream, a[0])
	if err != nil {
		return err
	}
	return runGit(s.Dir(), []string{"cat-file", "-p", id + ":" + a[1]})
}

func cmdStats(s *snapshot.Store) error {
	var loose, packs int
	var looseBytes, packBytes int64
	_ = filepath.WalkDir(filepath.Join(s.Dir(), "objects"), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		info, _ := d.Info()
		if info == nil {
			return nil
		}
		switch {
		case strings.HasSuffix(p, ".pack"):
			packs++
			packBytes += info.Size()
		case strings.HasSuffix(p, ".idx"):
			packBytes += info.Size()
		case !strings.HasPrefix(d.Name(), ".tmp-"):
			loose++
			looseBytes += info.Size()
		}
		return nil
	})
	fmt.Printf("store:         %s\nloose objects: %d (%d bytes)\npackfiles:     %d (%d bytes incl. idx)\n",
		s.Dir(), loose, looseBytes, packs, packBytes)
	return nil
}

func cmdRestore(ctx context.Context, s *snapshot.Store, stream string, a []string) error {
	fl := flag.NewFlagSet("restore", flag.ContinueOnError)
	mirror := fl.Bool("mirror", false, "delete files not in the snapshot")
	force := fl.Bool("force", false, "allow non-empty target")
	if err := fl.Parse(a); err != nil {
		return err
	}
	if fl.NArg() != 2 {
		return errors.New("usage: restore [-mirror] [-force] <id> <target>")
	}
	id, err := resolve(ctx, s, stream, fl.Arg(0))
	if err != nil {
		return err
	}
	if err := s.Restore(ctx, id, fl.Arg(1), snapshot.RestoreOpts{Mirror: *mirror, Force: *force}); err != nil {
		return err
	}
	fmt.Println("restored", short(id), "->", fl.Arg(1))
	return nil
}

func cmdRestorePath(ctx context.Context, s *snapshot.Store, stream string, a []string) error {
	fl := flag.NewFlagSet("restore-path", flag.ContinueOnError)
	force := fl.Bool("force", false, "allow non-empty target")
	if err := fl.Parse(a); err != nil {
		return err
	}
	if fl.NArg() != 3 {
		return errors.New("usage: restore-path [-force] <id> <path> <target>")
	}
	id, err := resolve(ctx, s, stream, fl.Arg(0))
	if err != nil {
		return err
	}
	if err := s.RestorePath(ctx, id, fl.Arg(1), fl.Arg(2), snapshot.RestoreOpts{Force: *force}); err != nil {
		return err
	}
	fmt.Println("restored", fl.Arg(1), "from", short(id), "->", fl.Arg(2))
	return nil
}

func cmdGC(ctx context.Context, s *snapshot.Store, a []string) error {
	fl := flag.NewFlagSet("gc", flag.ContinueOnError)
	dry := fl.Bool("dry-run", false, "report only")
	if err := fl.Parse(a); err != nil {
		return err
	}
	r, err := s.GC(ctx, snapshot.GCOptions{DryRun: *dry})
	if err != nil {
		return err
	}
	fmt.Printf("dry-run=%v objects_deleted=%d bytes_reclaimed=%d\n", r.DryRun, r.ObjectsDeleted, r.BytesReclaimed)
	return nil
}

func cmdPrune(ctx context.Context, s *snapshot.Store, a []string) error {
	fl := flag.NewFlagSet("prune", flag.ContinueOnError)
	keep := fl.Int("keep", 0, "keep the newest N snapshots per stream")
	if err := fl.Parse(a); err != nil {
		return err
	}
	if *keep <= 0 {
		return errors.New("usage: prune -keep N (N > 0)")
	}
	r, err := s.Prune(ctx, snapshot.RetentionPolicy{KeepLast: *keep, AllowRewrite: true})
	if err != nil {
		return err
	}
	fmt.Printf("pruned %d snapshots\n", len(r.Pruned))
	return nil
}

// resolve accepts a full id, a unique hex prefix, or "HEAD"/"HEAD~N" of the
// default stream.
func resolve(ctx context.Context, s *snapshot.Store, stream, ref string) (string, error) {
	if len(ref) == 40 {
		return ref, nil
	}
	es, err := s.Log(ctx, stream, 0)
	if err != nil {
		return "", err
	}
	if rest, ok := strings.CutPrefix(ref, "HEAD"); ok {
		n := 0
		if rest != "" {
			if !strings.HasPrefix(rest, "~") {
				return "", fmt.Errorf("bad ref %q", ref)
			}
			parsed, perr := strconv.Atoi(rest[1:])
			if perr != nil || parsed < 0 {
				return "", fmt.Errorf("bad ref %q", ref)
			}
			n = parsed
		}
		if n < 0 || n >= len(es) {
			return "", fmt.Errorf("%s: only %d snapshots in stream %s", ref, len(es), stream)
		}
		return es[n].Commit, nil
	}
	var match []string
	for _, e := range es {
		if strings.HasPrefix(e.Commit, ref) {
			match = append(match, e.Commit)
		}
	}
	if len(match) != 1 {
		return "", fmt.Errorf("ref %q matches %d snapshots in stream %s (use a full id or HEAD~N)", ref, len(match), stream)
	}
	return match[0], nil
}

func runGit(storeDir string, args []string) error {
	abs, err := filepath.Abs(storeDir)
	if err != nil {
		return err
	}
	// git plumbing only accepts a directory that has a HEAD file.
	if head := filepath.Join(abs, "HEAD"); !exists(head) {
		_ = os.WriteFile(head, []byte("ref: refs/streams/main\n"), 0o644)
	}
	c := exec.Command("git", append([]string{"--git-dir", abs}, args...)...)
	c.Stdout, c.Stderr = os.Stdout, os.Stderr
	return c.Run()
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

func short(h string) string {
	if len(h) > 10 {
		return h[:10]
	}
	return h
}

// ---------------------------------------------------------------- demo

func demo(ctx context.Context) error {
	base, err := os.MkdirTemp("", "snapshot-demo-*")
	if err != nil {
		return err
	}
	work, store := filepath.Join(base, "project"), filepath.Join(base, ".snapshot")
	step := func(title string) { fmt.Printf("\n\033[1m== %s\033[0m\n", title) }
	write := func(rel, body string) {
		p := filepath.Join(work, rel)
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		_ = os.WriteFile(p, []byte(body), 0o644)
	}
	fmt.Println("demo dir:", base, "(kept so you can poke around)")
	fmt.Println("try later: snapshotctl -store", store, "log")

	s, err := snapshot.Open(store)
	if err != nil {
		return err
	}
	defer s.Close()

	step("1. first snapshot of a small project")
	write("main.go", "package main\n\nfunc main() {}\n")
	write("pkg/util.go", "package pkg\n\nfunc Add(a, b int) int { return a + b }\n")
	write("README.md", "# demo\n")
	r1, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		return err
	}
	printResult(r1)

	step("2. snapshot again with no edits (should be a no-op)")
	r, _ := s.Snapshot(ctx, "main", work)
	printResult(r)

	step("3. an 'agent' edits one file, adds one, deletes one")
	write("pkg/util.go", "package pkg\n\nfunc Add(a, b int) int { return a + b + 1 } // bug\n")
	write("pkg/new.go", "package pkg\n")
	_ = os.Remove(filepath.Join(work, "README.md"))
	r2, err := s.Snapshot(ctx, "main", work)
	if err != nil {
		return err
	}
	printResult(r2)

	step("4. history (log)")
	_ = cmdLog(ctx, s, "main", nil)

	step("5. what changed between the two snapshots (diff)")
	_ = cmdDiff(ctx, s, "main", []string{short(r1.Commit), short(r2.Commit)})

	step("6. line-level diff")
	_ = cmdDiff(ctx, s, "main", []string{"-lines", r1.Commit, r2.Commit})

	step("7. the store is plain git: ls-tree and cat-file work on it")
	_ = runGit(store, []string{"ls-tree", "-r", r2.Commit})
	_ = runGit(store, []string{"cat-file", "-p", r2.Commit})

	step("8. 'agent broke util.go' -> restore just that file from the first snapshot")
	if err := s.RestorePath(ctx, r1.Commit, "pkg/util.go", work, snapshot.RestoreOpts{Force: true}); err != nil {
		return err
	}
	b, _ := os.ReadFile(filepath.Join(work, "pkg", "util.go"))
	fmt.Printf("util.go is now: %s", b)

	step("9. full rollback with mirror (deletes pkg/new.go, brings back README.md)")
	if err := s.Restore(ctx, r1.Commit, work, snapshot.RestoreOpts{Mirror: true, Force: true}); err != nil {
		return err
	}
	var files []string
	_ = filepath.WalkDir(work, func(p string, d fs.DirEntry, _ error) error {
		if !d.IsDir() {
			rel, _ := filepath.Rel(work, p)
			files = append(files, rel)
		}
		return nil
	})
	sort.Strings(files)
	fmt.Println("worktree files:", files)

	step("10. stats, integrity check, pack, gc")
	_ = cmdStats(s)
	n, err := s.Verify(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("verify: %d objects OK\n", n)
	g, err := s.GC(ctx, snapshot.GCOptions{DryRun: true})
	if err != nil {
		return err
	}
	fmt.Printf("gc dry-run: would delete %d objects\n", g.ObjectsDeleted)

	fmt.Printf("\nDone. Explore with:\n  snapshotctl -store %s log\n  snapshotctl -store %s ls HEAD\n", store, store)
	return nil
}
