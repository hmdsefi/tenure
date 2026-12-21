// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestBaselineGuard runs baseline-guard.sh on lists of changes: one of the baseline passes only
// with a new E1 result set (AT-BEN-22).
func TestBaselineGuard(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skipf("no sh: %v", err)
	}
	const (
		baseline = "M\tbench/baseline/micro.txt\n"
		other    = "M\tREADME.md\nA\tbench/cmd/x.go\n"
		set      = "A\tbench/results/2026-12-20-e1-first/env.json\nA\tbench/results/2026-12-20-e1-first/micro.txt\n"
	)
	for _, tc := range []struct {
		name, changes string
		ok            bool
	}{
		{"nothing", "", true},
		{"other files", other, true},
		{"a set alone", set, true},
		{"the baseline alone", other + baseline, false},
		{"the baseline and a new set", baseline + set + other, true},
		{"the first baseline", "A\tbench/baseline/micro.txt\n" + set, true},
		{"the first baseline alone", "A\tbench/baseline/micro.txt\n", false},
		{"the baseline deleted", "D\tbench/baseline/micro.txt\n", false},
		{"the baseline and a changed set", baseline + strings.ReplaceAll(set, "A\t", "M\t"), false},
		{"the baseline and a deleted set", baseline + strings.ReplaceAll(set, "A\t", "D\t"), false},
		{"the baseline and a set of another environment", baseline + strings.ReplaceAll(set, "-e1-", "-e2-"), false},
		{"the baseline and a set without its raw output", baseline + "A\tbench/results/2026-12-20-e1-first/env.json\n", false},
		{"the baseline and a file that is no set", baseline + "A\tbench/results/notes/micro.txt\n", false},
	} {
		cmd := exec.Command(sh, "baseline-guard.sh") //nolint:gosec // G204: a script of this module
		cmd.Stdin = strings.NewReader(tc.changes)
		out, err := cmd.CombinedOutput()
		if exit := new(exec.ExitError); err != nil && !errors.As(err, &exit) {
			t.Fatal(err)
		}
		if (err == nil) != tc.ok || (len(out) == 0) != tc.ok {
			t.Errorf("%s: %v with the output %q, want success %v", tc.name, err, out, tc.ok)
		}
	}
}

// TestBaselineIsPublished checks that the baseline, once there is one, is a copy of the raw output
// of a published E1 set.
func TestBaselineIsPublished(t *testing.T) {
	baseline, err := os.ReadFile("baseline/micro.txt")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("there is no baseline yet")
	}
	if err != nil {
		t.Fatal(err)
	}
	sets, err := filepath.Glob("results/*-e1-*/micro.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range sets {
		if b, err := os.ReadFile(path); err == nil && string(b) == string(baseline) { //nolint:gosec // G304: a file of this module
			return
		}
	}
	t.Errorf("baseline/micro.txt is none of the micro.txt files of %q", sets)
}
