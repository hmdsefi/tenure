// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/perf/benchmath"
)

// A budget limits one benchmark. A limit that is absent is not checked.
type budget struct {
	// TimeRatio is the largest median time per operation relative to the baseline's.
	TimeRatio *float64 `json:"time_ratio,omitempty"`
	// Allocs and Bytes are the largest median allocations and bytes per operation.
	Allocs *float64 `json:"allocs,omitempty"`
	Bytes  *float64 `json:"bytes,omitempty"`
}

const budgetUsage = `usage: benchreport budget <baseline micro.txt> <new micro.txt> <budgets.json>
       benchreport new-budgets <baseline micro.txt> <time ratio>`

// runBudget runs "benchreport budget": it compares a new run with the baseline, prints a line per
// benchmark and returns 1 when one is over its budget.
func runBudget(args []string, stdout, stderr io.Writer) int {
	if len(args) != 3 {
		_, _ = fmt.Fprintln(stderr, budgetUsage)
		return 2
	}
	failures, err := checkBudgets(args[0], args[1], args[2], stdout)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "benchreport: %v\n", err)
		return 1
	}
	for _, f := range failures {
		_, _ = fmt.Fprintln(stderr, "bench: "+f)
	}
	if len(failures) > 0 {
		return 1
	}
	return 0
}

// checkBudgets returns what is wrong with the run in newPath, and writes a line for every
// benchmark of the run to w.
func checkBudgets(basePath, newPath, budgetPath string, w io.Writer) (failures []string, err error) {
	base, err := readMicro(basePath)
	if err != nil {
		return nil, err
	}
	run, err := readMicro(newPath)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(budgetPath) //nolint:gosec // G304: the file the user names
	if err != nil {
		return nil, err
	}
	var budgets map[string]budget
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields() // a misspelled limit would never be checked
	if err := dec.Decode(&budgets); err != nil {
		return nil, fmt.Errorf("%s: %w", budgetPath, err)
	}
	if len(budgets) == 0 {
		return nil, fmt.Errorf("%s: no budget", budgetPath)
	}
	for _, name := range slices.Sorted(maps.Keys(budgets)) {
		if run[name] == nil {
			failures = append(failures, fmt.Sprintf("budget for %s but no result", name))
			continue
		}
		over, err := checkBudget(name, budgets[name], base, run)
		if err != nil {
			return nil, err
		}
		failures = append(failures, over...)
	}
	for _, name := range slices.Sorted(maps.Keys(run)) {
		limits := "no budget"
		if b, ok := budgets[name]; ok {
			limits = b.String()
		}
		difference := "not in the baseline"
		if base[name] != nil {
			c, err := timeDifference(name, base, run)
			if err != nil {
				return nil, err
			}
			difference = c.String()
		}
		value, err := run.sample(name, unitTime)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", newPath, err)
		}
		_, _ = fmt.Fprintf(w, "%s: %s, difference %s; %s\n", name, formatSeconds(compare(value, value).value.Center), difference, limits)
	}
	return failures, nil
}

// String describes the limits of b.
func (b budget) String() string {
	var parts []string
	for _, l := range []struct {
		name  string
		limit *float64
	}{{"time ratio", b.TimeRatio}, {"allocs", b.Allocs}, {"bytes", b.Bytes}} {
		if l.limit != nil {
			parts = append(parts, l.name+" "+strconv.FormatFloat(*l.limit, 'f', -1, 64))
		}
	}
	return "budget " + strings.Join(parts, ", ")
}

// timeDifference compares the time per operation of one benchmark.
func timeDifference(name string, base, run microResults) (comparison, error) {
	var samples [2]*benchmath.Sample
	for i, r := range []microResults{base, run} {
		s, err := r.sample(name, unitTime)
		if err != nil {
			return comparison{}, fmt.Errorf("%s: %w", []string{"baseline", "new run"}[i], err)
		}
		samples[i] = s
	}
	return compare(samples[0], samples[1]), nil
}

// checkBudget returns the limits of b that the benchmark exceeds.
func checkBudget(name string, b budget, base, run microResults) (over []string, err error) {
	if b == (budget{}) {
		return nil, fmt.Errorf("the budget for %s has no limit", name)
	}
	if b.TimeRatio != nil {
		if base[name] == nil {
			return nil, fmt.Errorf("a time ratio for %s, which is not in the baseline", name)
		}
		c, err := timeDifference(name, base, run)
		if err != nil {
			return nil, err
		}
		if ratio := c.value.Center / c.base.Center; c.significant() && ratio > *b.TimeRatio {
			over = append(over, fmt.Sprintf("%s takes %.2f times as long as the baseline (%s, was %s, p=%.3f), budget %g",
				name, ratio, formatSeconds(c.value.Center), formatSeconds(c.base.Center), c.test.P, *b.TimeRatio))
		}
	}
	for _, l := range []struct {
		unit  string
		limit *float64
	}{{unitAllocs, b.Allocs}, {unitBytes, b.Bytes}} {
		if l.limit == nil {
			continue
		}
		s, err := run.sample(name, l.unit)
		if err != nil {
			return nil, fmt.Errorf("new run: %w", err)
		}
		if v := compare(s, s).value.Center; v > *l.limit {
			over = append(over, fmt.Sprintf("%s needs %s %s, budget %g", name, formatValue(l.unit, v), l.unit, *l.limit))
		}
	}
	return over, nil
}

// runNewBudgets runs "benchreport new-budgets": it writes a budgets.json for the benchmarks of
// tenure in a baseline to stdout, with the given time ratio and, as limits on allocations and
// bytes, the most the baseline has. Ringpop's and go-farm's benchmarks get none.
func runNewBudgets(args []string, stdout, stderr io.Writer) int {
	if len(args) != 2 {
		_, _ = fmt.Fprintln(stderr, budgetUsage)
		return 2
	}
	ratio, err := strconv.ParseFloat(args[1], 64)
	if err != nil || ratio < 1 || math.IsInf(ratio, 0) {
		_, _ = fmt.Fprintf(stderr, "benchreport: time ratio %q: want a number of at least 1\n", args[1])
		return 2
	}
	base, err := readMicro(args[0])
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "benchreport: %v\n", err)
		return 1
	}
	budgets := make(map[string]budget)
	for name, units := range base {
		if strings.HasPrefix(name, "BenchmarkHashring") || strings.Contains(name, "impl=go-farm") {
			continue
		}
		b := budget{TimeRatio: &ratio}
		for unit, limit := range map[string]**float64{unitAllocs: &b.Allocs, unitBytes: &b.Bytes} {
			if len(units[unit]) > 0 {
				most := slices.Max(units[unit])
				*limit = &most
			}
		}
		budgets[name] = b
	}
	out, err := json.MarshalIndent(budgets, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "benchreport: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "%s\n", out)
	return 0
}
