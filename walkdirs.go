package snapshot

import (
	"io/fs"
	"os"
	"path/filepath"
)

// walkDirsFrom walks sub while evaluating ignore rules relative to root.
// Unreadable/unresolvable entries are skipped (best-effort traversal).
func walkDirsFrom(root, sub string, ign *ignoreMatcher, fn func(dir string) error) error {
	return filepath.WalkDir(sub, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			//nolint:nilerr // skip unreadable entries; watching is best-effort
			return nil
		}
		if !d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			//nolint:nilerr // skip unresolvable paths; watching is best-effort
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if relSlash != "." && ign.Match(relSlash, true) {
			return filepath.SkipDir
		}
		return fn(path)
	})
}

func isDir(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.IsDir()
}

// relSlash converts path relative to root into slash form.
func relSlash(root, path string) string {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return path
	}
	return filepath.ToSlash(rel)
}
