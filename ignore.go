package snapshot

import (
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf8"
)

// ignoreMatcher evaluates gitignore-style patterns against paths.
// Supported subset: blank lines, '#' comments, trailing-slash dir-only rules,
// leading-slash anchoring, '*' and '**' wildcards, negation with '!'.
type ignoreMatcher struct {
	patterns []ignorePattern
	nested   map[string]*ignoreMatcher // dir path (no trailing slash) -> scoped matcher
}

func (m *ignoreMatcher) clone() *ignoreMatcher {
	if m == nil {
		return &ignoreMatcher{}
	}
	var nested map[string]*ignoreMatcher
	if len(m.nested) > 0 {
		nested = make(map[string]*ignoreMatcher, len(m.nested))
		maps.Copy(nested, m.nested)
	}
	return &ignoreMatcher{
		patterns: m.patterns,
		nested:   nested,
	}
}

// addNested attaches rules from a subfolder's .gitignore scoped to dirSlash.
func (m *ignoreMatcher) addNested(dirSlash string, lines []string) {
	sub := &ignoreMatcher{}
	for _, p := range lines {
		sub.add(p)
	}
	if len(sub.patterns) == 0 {
		return
	}
	key := strings.TrimSuffix(dirSlash, "/")
	if m.nested == nil {
		m.nested = map[string]*ignoreMatcher{}
	}
	m.nested[key] = sub
}

type ignorePattern struct {
	negate  bool
	dirOnly bool
	anchor  bool // pattern starts with '/'
	re      *regexp.Regexp
}

var builtinIgnores = []string{".snapshot/", ".git/", "node_modules/", ".venv/", "dist/", "build/", ".next/"}

func newIgnoreMatcher(extra []string) *ignoreMatcher {
	m := &ignoreMatcher{}
	for _, p := range append(append([]string{}, builtinIgnores...), extra...) {
		m.add(p)
	}
	return m
}

func (m *ignoreMatcher) add(pattern string) {
	pattern = strings.TrimSpace(pattern)
	if pattern == "" || strings.HasPrefix(pattern, "#") {
		return
	}
	negate := false
	if strings.HasPrefix(pattern, "!") {
		negate = true
		pattern = pattern[1:]
	}
	dirOnly := strings.HasSuffix(pattern, "/")
	if dirOnly {
		pattern = strings.TrimSuffix(pattern, "/")
	}
	anchor := strings.HasPrefix(pattern, "/")
	if anchor {
		pattern = pattern[1:]
	} else if strings.Contains(pattern, "/") {
		// Per gitignore spec, a slash in the beginning or middle anchors the pattern to root.
		anchor = true
	}
	m.patterns = append(m.patterns, ignorePattern{
		negate:  negate,
		dirOnly: dirOnly,
		anchor:  anchor,
		re:      compileGitignorePattern(pattern, anchor, dirOnly),
	})
}

func compileGitignorePattern(pattern string, anchor, dirOnly bool) *regexp.Regexp {
	var sb strings.Builder
	sb.WriteString("^")
	if !anchor {
		// unanchored patterns match at any path segment boundary
		sb.WriteString("(?:.*/)?")
	}
	segments := strings.Split(pattern, "/")
	for i, seg := range segments {
		if seg == "**" {
			if i+1 < len(segments) {
				// Matches zero or more intermediate directories (a/**/b matches a/b and a/x/b).
				if i > 0 {
					sb.WriteString("/(?:.*/)?")
				} else {
					sb.WriteString("(?:.*/)?")
				}
			} else {
				if i > 0 {
					sb.WriteString("/")
				}
				sb.WriteString(".*")
			}
			continue
		}
		if i > 0 && segments[i-1] != "**" {
			sb.WriteString("/")
		}
		writeSegment(&sb, seg)
	}
	if dirOnly {
		sb.WriteString("(/.*)?") // dir or anything inside it
	}
	sb.WriteString("$")
	re, err := regexp.Compile(sb.String())
	if err != nil {
		return regexp.MustCompile(`^\z.$`) // matches nothing
	}
	return re
}

func writeSegment(sb *strings.Builder, seg string) {
	if seg == "**" {
		sb.WriteString(".*")
		return
	}
	// handle a/**/*.b style: '*' within segment must not cross '/'
	for i := 0; i < len(seg); {
		c := seg[i]
		switch c {
		case '*':
			// count consecutive stars
			j := i
			for j < len(seg) && seg[j] == '*' {
				j++
			}
			if j-i >= 2 {
				sb.WriteString(".*")
			} else {
				sb.WriteString("[^/]*")
			}
			i = j
		case '?':
			sb.WriteString("[^/]")
			i++
		default:
			r := rune(c)
			width := 1
			if c >= utf8.RuneSelf {
				r, width = utf8.DecodeRuneInString(seg[i:])
			}
			sb.WriteString(regexp.QuoteMeta(string(r)))
			i += width
		}
	}
}

// Match reports whether path (slash-separated, relative to stream root) is
// ignored. isDir marks directory paths. Later patterns win (gitignore
// precedence: negation overrides); nested .gitignore rules override root rules
// in O(depth) map lookups.
func (m *ignoreMatcher) Match(path string, isDir bool) bool {
	ignored := m.matchLocal(path, isDir)
	if len(m.nested) == 0 {
		return ignored
	}
	// Walk ancestor directories shallowest -> deepest so deeper rules win.
	for i := 0; i < len(path); i++ {
		if path[i] == '/' {
			if sub, ok := m.nested[path[:i]]; ok {
				sub.matchesAny(path[i+1:], isDir, &ignored)
			}
		}
	}
	return ignored
}

func (m *ignoreMatcher) matchLocal(path string, isDir bool) bool {
	ignored := false
	m.matchesAny(path, isDir, &ignored)
	return ignored
}

func (m *ignoreMatcher) matchesAny(path string, isDir bool, ignored *bool) {
	for _, p := range m.patterns {
		if p.dirOnly && !isDir {
			if !p.re.MatchString(path) {
				continue
			}
			idx := strings.LastIndex(path, "/")
			if idx < 0 || !p.re.MatchString(path[:idx]) {
				continue
			}
		} else if !p.re.MatchString(path) {
			continue
		}
		*ignored = !p.negate
	}
}

// loadIgnore reads .gitignore at the stream root plus built-in ignores.
func loadIgnore(root string) *ignoreMatcher {
	var extra []string
	data, err := os.ReadFile(filepath.Join(root, ".gitignore"))
	if err == nil {
		extra = strings.Split(string(data), "\n")
	}
	return newIgnoreMatcher(extra)
}

// cachedIgnore holds a compiled ignoreMatcher along with the .gitignore stat
// signature it was built from.
type cachedIgnore struct {
	root    string
	exists  bool
	size    int64
	mtime   int64
	matcher *ignoreMatcher
}

// loadIgnoreCached returns a cached ignoreMatcher for root when .gitignore's
// existence, size, and mtime match the previous snapshot.
func loadIgnoreCached(root string, prev *cachedIgnore) *cachedIgnore {
	giPath := filepath.Join(root, ".gitignore")
	fi, err := os.Stat(giPath)
	exists := err == nil
	var size, mtime int64
	if exists {
		size = fi.Size()
		mtime = fi.ModTime().UnixNano()
	}
	if prev != nil && prev.root == root && prev.exists == exists && prev.size == size && prev.mtime == mtime {
		return prev
	}
	return &cachedIgnore{
		root:    root,
		exists:  exists,
		size:    size,
		mtime:   mtime,
		matcher: loadIgnore(root),
	}
}
