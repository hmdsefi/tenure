// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// TestBenchmarksPage checks docs/benchmarks.md, the one public page that states performance
// numbers, against the published result sets, and that no other page states any (AT-BEN-18).
func TestBenchmarksPage(t *testing.T) {
	for _, problem := range checkBenchmarksPage("..") {
		t.Error(problem)
	}
}

var (
	setDir   = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}-(e[1-4])-[a-z0-9-]+$`)
	setLink  = regexp.MustCompile(`\]\(\.\./bench/results/([^/)]+)/summary\.md\)`)
	numbers  = regexp.MustCompile(`[0-9] *(ns/op|allocs/op|B/op)`)
	speedups = regexp.MustCompile(`[0-9.]+ *(x|times) faster`)
)

// checkBenchmarksPage returns what is wrong with the pages of the repository at root: the latest
// result set of an environment that docs/benchmarks.md does not link, a link to a set that does not
// exist, a README.md that does not link the page although there are sets, and numbers in README.md
// or another page of docs.
func checkBenchmarksPage(root string) (problems []string) {
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	read := func(path string) string {
		b, err := os.ReadFile(filepath.Join(root, path)) //nolint:gosec // G304: a file of this repository
		if err != nil {
			add("%v", err)
		}
		return string(b)
	}
	page, readme := read("docs/benchmarks.md"), read("README.md")

	latest := make(map[string]string) // environment → its latest set
	var sets []string
	entries, err := os.ReadDir(filepath.Join(root, "bench/results"))
	if err != nil && !os.IsNotExist(err) {
		add("%v", err)
	}
	for _, e := range entries { // in name order, so by date
		m := setDir.FindStringSubmatch(e.Name())
		if m == nil {
			add("bench/results/%s is not named like a result set", e.Name())
			continue
		}
		sets = append(sets, e.Name())
		latest[m[1]] = e.Name()
	}
	var linked []string
	for _, m := range setLink.FindAllStringSubmatch(page, -1) {
		linked = append(linked, m[1])
		if !slices.Contains(sets, m[1]) {
			add("docs/benchmarks.md links bench/results/%s, which does not exist", m[1])
		}
	}
	for _, env := range []string{"e1", "e2", "e3", "e4"} {
		if set := latest[env]; set != "" && !slices.Contains(linked, set) {
			add("docs/benchmarks.md does not link %s, the latest set of %s", set, env)
		}
	}
	if len(sets) > 0 && !strings.Contains(readme, "](docs/benchmarks.md)") {
		add("README.md does not link docs/benchmarks.md")
	}

	others, err := filepath.Glob(filepath.Join(root, "docs/*.md"))
	if err != nil {
		add("%v", err)
	}
	for i, path := range others {
		others[i] = "docs/" + filepath.Base(path)
	}
	for _, path := range append(others, "README.md") {
		if path == "docs/benchmarks.md" {
			continue
		}
		for n, line := range strings.Split(read(path), "\n") {
			if m := numbers.FindString(line) + speedups.FindString(line); m != "" {
				add("%s:%d states a performance number, %q; only docs/benchmarks.md may", path, n+1, m)
			}
		}
	}
	return problems
}

// TestBenchmarksPageRules checks the rules of checkBenchmarksPage on small repositories.
func TestBenchmarksPageRules(t *testing.T) {
	const (
		old    = "bench/results/2026-12-01-e1-old/summary.md"
		latest = "bench/results/2026-12-20-e1-new/summary.md"
		link   = "[E1](../bench/results/2026-12-20-e1-new/summary.md)"
		toPage = "See the [benchmarks](docs/benchmarks.md)."
	)
	for _, tc := range []struct {
		name  string
		files map[string]string
		want  []string
	}{
		{"no set", map[string]string{"docs/benchmarks.md": "Nothing yet.", "README.md": "x"}, nil},
		{"the latest set linked", map[string]string{"docs/benchmarks.md": link, "README.md": toPage, old: "", latest: ""}, nil},
		{"an old set linked", map[string]string{"docs/benchmarks.md": strings.ReplaceAll(link, "12-20-e1-new", "12-01-e1-old"), "README.md": toPage, old: "", latest: ""}, []string{"docs/benchmarks.md does not link 2026-12-20-e1-new, the latest set of e1"}},
		{"a set of another environment not linked", map[string]string{"docs/benchmarks.md": link, "README.md": toPage, latest: "", "bench/results/2026-12-02-e3-x/summary.md": ""}, []string{"docs/benchmarks.md does not link 2026-12-02-e3-x, the latest set of e3"}},
		{"a link to nothing", map[string]string{"docs/benchmarks.md": link, "README.md": toPage}, []string{"docs/benchmarks.md links bench/results/2026-12-20-e1-new, which does not exist"}},
		{"README without the link", map[string]string{"docs/benchmarks.md": link, "README.md": "x", latest: ""}, []string{"README.md does not link docs/benchmarks.md"}},
		{"a badly named set", map[string]string{"docs/benchmarks.md": "", "README.md": "x", "bench/results/notes/summary.md": ""}, []string{"bench/results/notes is not named like a result set"}},
		{"numbers on the page", map[string]string{"docs/benchmarks.md": "12 ns/op", "README.md": "x"}, nil},
		{"numbers elsewhere", map[string]string{"docs/benchmarks.md": "", "README.md": "x\nit takes 12.5 ns/op", "docs/a.md": "2.5x faster, or 3 times faster", "docs/b.md": "0 B/op"}, []string{
			`docs/a.md:1 states a performance number, "2.5x faster"; only docs/benchmarks.md may`,
			`docs/b.md:1 states a performance number, "0 B/op"; only docs/benchmarks.md may`,
			`README.md:2 states a performance number, "5 ns/op"; only docs/benchmarks.md may`,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			for path, text := range tc.files {
				if err := os.MkdirAll(filepath.Join(root, filepath.Dir(path)), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(root, path), []byte(text), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if got := checkBenchmarksPage(root); !slices.Equal(got, tc.want) {
				t.Errorf("the problems are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}
