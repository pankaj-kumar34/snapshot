// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC © Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"io/fs"
	"os"
	"path/filepath"
)

// walkDirs walks root and calls fn for every non-ignored directory.
// Unreadable/unresolvable entries are skipped (best-effort traversal).
func walkDirs(root string, ign *ignoreMatcher, fn func(dir string) error) error {
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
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
