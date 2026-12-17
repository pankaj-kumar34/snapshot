// IBM Confidential OCO Source Materials
// event-notifications PID 5900AMC Â© Copyright IBM Corp. 2026
// The source code for this program is not published or otherwise
// divested of its trade secrets, irrespective of what has
// been deposited with the U.S. Copyright Office.

package snapshot

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// ignoreMatcher evaluates gitignore-style patterns against paths.
// Supported subset: blank lines, '#' comments, trailing-slash dir-only rules,
// leading-slash anchoring, '*' and '**' wildcards, negation with '!'.
type ignoreMatcher struct {
	patterns []ignorePattern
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
		if i > 0 {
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
	i := 0
	for i < len(seg) {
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
			sb.WriteString(regexp.QuoteMeta(string(c)))
			i++
		}
	}
}

// Match reports whether path (slash-separated, relative to stream root) is
// ignored. isDir marks directory paths. Later patterns win (gitignore
// precedence: negation overrides).
func (m *ignoreMatcher) Match(path string, isDir bool) bool {
	ignored := false
	for _, p := range m.patterns {
		if p.dirOnly && !isDir {
			// dir-only rules also apply to files *inside* the dir
			if !p.re.MatchString(path) {
				continue
			}
			// match a prefix dir: "node_modules/" should ignore node_modules/x
			idx := strings.LastIndex(path, "/")
			if idx < 0 || !p.re.MatchString(path[:idx]) {
				continue
			}
		} else if !p.re.MatchString(path) {
			continue
		}
		ignored = !p.negate
	}
	return ignored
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
