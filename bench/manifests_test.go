// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestE3Placeholders checks that bench/e3/run.sh fills in every placeholder of the manifests it
// applies, and no other.
func TestE3Placeholders(t *testing.T) {
	checkPlaceholders(t, "e3/run.sh", "e3/manifests/*.yaml")
}

// checkPlaceholders checks that the names like __IMAGE__ in script are those in the files.
func checkPlaceholders(t *testing.T, script, files string) {
	t.Helper()
	placeholder := regexp.MustCompile(`__[A-Z_]+__`)
	names := func(path string) map[string]bool {
		b, err := os.ReadFile(path) //nolint:gosec // G304: a file of this module
		if err != nil {
			t.Fatal(err)
		}
		found := make(map[string]bool)
		for line := range strings.Lines(string(b)) {
			if strings.HasPrefix(strings.TrimSpace(line), "#") {
				continue
			}
			for _, n := range placeholder.FindAllString(line, -1) {
				found[n] = true
			}
		}
		return found
	}
	filled := names(script)
	paths, err := filepath.Glob(files)
	if err != nil || len(paths) == 0 {
		t.Fatalf("no file matches %s: %v", files, err)
	}
	used := make(map[string]bool)
	for _, p := range paths {
		for n := range names(p) {
			used[n] = true
			if !filled[n] {
				t.Errorf("%s has %s, which %s does not fill in", p, n, script)
			}
		}
	}
	for n := range filled {
		if !used[n] {
			t.Errorf("%s fills in %s, which no file has", script, n)
		}
	}
}
