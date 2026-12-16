// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// budgetFiles writes a baseline, a new run and budgets, and returns the arguments that check them.
func budgetFiles(t *testing.T, base, run, budgets string) []string {
	t.Helper()
	dir := t.TempDir()
	args := []string{"budget"}
	for name, text := range map[string]string{"base.txt": base, "new.txt": run, "budgets.json": budgets} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return append(args, filepath.Join(dir, "base.txt"), filepath.Join(dir, "new.txt"), filepath.Join(dir, "budgets.json"))
}

// scoreAt returns even, but for BenchmarkScore.
func scoreAt(ns float64, bytes, allocs int) func(string) (float64, int, int) {
	return func(name string) (float64, int, int) {
		if name == "BenchmarkScore" {
			return ns, bytes, allocs
		}
		return even(name)
	}
}

// TestBudget checks each limit of a budget: a benchmark 1.5 times slower with a time_ratio of 1.1
// fails, and so does one with an allocation or a byte more than its budget; a benchmark within
// them passes, one without a budget never fails, and a budget without a result does
// (AT-BEN-21).
func TestBudget(t *testing.T) {
	const score = `{"BenchmarkScore": {"time_ratio": 1.1, "allocs": 2, "bytes": 64}}`
	base := microText(1, scoreAt(100, 64, 2))
	for _, tc := range []struct {
		name, run, budgets string
		code               int
		want               string // a part of the messages, or "" for none
	}{
		{"the same", microText(2, scoreAt(100, 64, 2)), score, 0, ""},
		{"1.5 times slower", microText(2, scoreAt(150, 64, 2)), score, 1, "bench: BenchmarkScore takes 1.5"},
		{"slower within the budget", microText(2, scoreAt(108, 64, 2)), score, 0, ""},
		{"faster", microText(2, scoreAt(50, 64, 2)), score, 0, ""},
		{"an allocation more", microText(2, scoreAt(100, 64, 3)), score, 1, "bench: BenchmarkScore needs 3 allocs/op, budget 2\n"},
		{"a byte more", microText(2, scoreAt(100, 65, 2)), score, 1, "bench: BenchmarkScore needs 65 B/op, budget 64\n"},
		{"fewer allocations", microText(2, scoreAt(100, 0, 0)), score, 0, ""},
		{"a limit left out", microText(2, scoreAt(500, 64, 9)), `{"BenchmarkScore": {"bytes": 64}}`, 0, ""},
		{"slower without a budget", microText(2, scoreAt(500, 999, 9)), `{"BenchmarkShardCheck": {"time_ratio": 1.1}}`, 0, ""},
		{"no result", strings.ReplaceAll(base, "BenchmarkScore-", "BenchmarkScores-"), score, 1, "bench: budget for BenchmarkScore but no result\n"},
		{"not in the baseline", microText(2, even) + strings.ReplaceAll(microText(2, even), "BenchmarkScore-", "BenchmarkNew-"), `{"BenchmarkNew": {"time_ratio": 2}}`, 1, "benchreport: a time ratio for BenchmarkNew, which is not in the baseline\n"},
		{"too few repetitions", strings.Replace(base, "BenchmarkScore-", "BenchmarkScores-", 1), score, 1, "BenchmarkScore has 9 results"},
		{"a misspelled limit", base, `{"BenchmarkScore": {"time": 1.1}}`, 1, `unknown field "time"`},
		{"no limit", base, `{"BenchmarkScore": {}}`, 1, "the budget for BenchmarkScore has no limit"},
		{"no budget", base, `{}`, 1, "no budget"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, stderr strings.Builder
			code := run(budgetFiles(t, base, tc.run, tc.budgets), &out, &stderr)
			if code != tc.code || (tc.want == "") != (stderr.Len() == 0) || !strings.Contains(stderr.String(), tc.want) {
				t.Errorf("exits %d with %q, want %d with %q", code, stderr.String(), tc.code, tc.want)
			}
		})
	}
}

// TestBudgetNeedsSignificance checks that a slower median alone does not fail a benchmark: the
// test must give p < 0.05.
func TestBudgetNeedsSignificance(t *testing.T) {
	lines := func(values ...string) string {
		var b strings.Builder
		for _, v := range values {
			b.WriteString("BenchmarkScore-8 1000 " + v + " ns/op 0 B/op 0 allocs/op\n")
		}
		return b.String()
	}
	base := lines("100", "100", "100", "100", "100", "100", "300", "300", "300", "300")
	noisy := lines("100", "100", "100", "100", "300", "300", "300", "300", "300", "300") // twice the median or more, p = 0.4
	var out, stderr strings.Builder
	if code := run(budgetFiles(t, base, noisy, `{"BenchmarkScore": {"time_ratio": 1.1}}`), &out, &stderr); code != 0 {
		t.Errorf("a difference by chance exits %d: %s", code, stderr.String())
	}
	if !strings.Contains(out.String(), "BenchmarkScore: 300.0 ns, difference none; budget time ratio 1.1\n") {
		t.Errorf("the output is\n%s", out.String())
	}
}

// TestBudgetOutput checks that every benchmark of the run is listed, with its budget or without.
func TestBudgetOutput(t *testing.T) {
	var out, stderr strings.Builder
	args := budgetFiles(t, microText(1, even), microText(2, scoreAt(300, 0, 0)), `{"BenchmarkScore": {"time_ratio": 4, "allocs": 0}}`)
	if code := run(args, &out, &stderr); code != 0 {
		t.Fatalf("exits %d: %s", code, stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != len(e1Names()) {
		t.Errorf("%d lines for %d benchmarks", len(lines), len(e1Names()))
	}
	for _, l := range lines {
		name, rest, _ := strings.Cut(l, ": ")
		if scored := name == "BenchmarkScore"; scored != strings.HasSuffix(rest, "; budget time ratio 4, allocs 0") || !scored && !strings.HasSuffix(rest, "; no budget") {
			t.Errorf("the line %q", l)
		}
		if name == "BenchmarkScore" && !strings.Contains(rest, "difference +") {
			t.Errorf("a benchmark three times slower has the line %q", l)
		}
	}
}

// TestNewBudgets checks the budgets made from a baseline: they cover tenure's benchmarks alone, the
// baseline keeps them, and one byte more than its largest value does not.
func TestNewBudgets(t *testing.T) {
	base := microText(1, scoreAt(100, 64, 2)) + "BenchmarkScore-8 1000 100 ns/op 70 B/op 2 allocs/op\n"
	args := budgetFiles(t, base, base, "{}")
	var out, stderr strings.Builder
	if code := run([]string{"new-budgets", args[1], "1.25"}, &out, &stderr); code != 0 {
		t.Fatalf("exits %d: %s", code, stderr.String())
	}
	var budgets map[string]map[string]float64
	if err := json.Unmarshal([]byte(out.String()), &budgets); err != nil {
		t.Fatal(err)
	}
	tenure := 0
	for _, name := range e1Names() {
		other := strings.Contains(name, "Hashring") || strings.Contains(name, "go-farm")
		if !other {
			tenure++
		}
		if _, ok := budgets[name]; ok == other {
			t.Errorf("%s has a budget: %v", name, ok)
		}
	}
	if b := budgets["BenchmarkScore"]; len(budgets) != tenure || b["time_ratio"] != 1.25 || b["allocs"] != 2 || b["bytes"] != 70 {
		t.Errorf("%d budgets for %d benchmarks of tenure, BenchmarkScore's %v", len(budgets), tenure, b)
	}
	if code := run(budgetFiles(t, base, base, out.String()), new(strings.Builder), &stderr); code != 0 {
		t.Errorf("the baseline exceeds its own budgets: %s", stderr.String())
	}
	for _, args := range [][]string{{"new-budgets"}, {"new-budgets", args[1], "0.9"}, {"new-budgets", args[1], "x"}, {"budget", "a"}, nil} {
		if code := run(args, new(strings.Builder), &stderr); code != 2 {
			t.Errorf("benchreport %q exits %d, want 2", args, code)
		}
	}
}
