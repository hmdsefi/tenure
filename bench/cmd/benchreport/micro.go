// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"

	"golang.org/x/perf/benchfmt"
	"golang.org/x/perf/benchmath"
)

// The units of the measures compared, as benchfmt names them.
const (
	unitTime   = "sec/op"
	unitBytes  = "B/op"
	unitAllocs = "allocs/op"
)

// measures are the measures every benchmark reports.
var measures = []struct{ unit, name string }{
	{unitTime, "time per operation"},
	{unitBytes, "bytes allocated per operation"},
	{unitAllocs, "allocations per operation"},
}

const (
	// alpha is the significance level: a difference with p >= alpha counts as none.
	alpha = 0.05
	// confidence is the level of the confidence intervals of medians.
	confidence = 0.95
)

// microResults are the results of one run of go test -bench: benchmark name, without the
// GOMAXPROCS suffix, then unit, then one value per repetition.
type microResults map[string]map[string][]float64

var procsSuffix = regexp.MustCompile(`-\d+$`)

// readMicro reads the output of go test -bench from path.
func readMicro(path string) (microResults, error) {
	f, err := os.Open(path) //nolint:gosec // G304: a file of the result set the user names
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	res := make(microResults)
	r := benchfmt.NewReader(f, path)
	for r.Scan() {
		switch rec := r.Result().(type) {
		case *benchfmt.SyntaxError:
			return nil, rec
		case *benchfmt.Result:
			// benchfmt strips "Benchmark" from the name.
			name := "Benchmark" + procsSuffix.ReplaceAllString(rec.Name.String(), "")
			if res[name] == nil {
				res[name] = make(map[string][]float64)
			}
			for _, v := range rec.Values {
				res[name][v.Unit] = append(res[name][v.Unit], v.Value)
			}
		}
	}
	if err := r.Err(); err != nil {
		return nil, err
	}
	return res, nil
}

// minCount is the fewest repetitions of each benchmark a run must have.
const minCount = 10

// sample returns the values of one measure of a benchmark, or an error when it has fewer than
// minCount.
func (r microResults) sample(name, unit string) (*benchmath.Sample, error) {
	if r[name] == nil {
		return nil, fmt.Errorf("no result for %s", name)
	}
	values := r[name][unit]
	if len(values) < minCount {
		return nil, fmt.Errorf("%s has %d results in %s, want at least %d", name, len(values), unit, minCount)
	}
	return newSample(values), nil
}

func newSample(values []float64) *benchmath.Sample {
	return benchmath.NewSample(append([]float64(nil), values...), &benchmath.Thresholds{CompareAlpha: alpha})
}

// A comparison is the difference between two samples of one measure, as benchstat computes it.
type comparison struct {
	base, value benchmath.Summary // medians with their confidence intervals
	test        benchmath.Comparison
}

// compare compares the sample value with the sample base: medians, and the Mann-Whitney U test.
func compare(base, value *benchmath.Sample) comparison {
	return comparison{
		base:  benchmath.AssumeNothing.Summary(base, confidence),
		value: benchmath.AssumeNothing.Summary(value, confidence),
		test:  benchmath.AssumeNothing.Compare(base, value),
	}
}

// significant reports whether the samples differ at level alpha.
func (c comparison) significant() bool {
	return c.test.P < alpha && c.base.Center != c.value.Center
}

// larger reports whether the value's median is larger than the base's, significantly.
func (c comparison) larger() bool {
	return c.significant() && c.value.Center > c.base.Center
}

// String returns the difference relative to the base with its p-value, or "none" when it is not
// significant.
func (c comparison) String() string {
	if !c.significant() {
		return "none"
	}
	delta := "from 0"
	if c.base.Center != 0 {
		delta = fmt.Sprintf("%+.1f%%", (c.value.Center/c.base.Center-1)*100)
	}
	return fmt.Sprintf("%s (p=%.3f)", delta, c.test.P)
}

// formatValue formats a value of unit: times with their unit, counts and bytes as they are.
func formatValue(unit string, v float64) string {
	if unit != unitTime {
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	return formatSeconds(v)
}

// formatSeconds formats v seconds with four significant digits.
func formatSeconds(v float64) string {
	for _, u := range []struct {
		scale float64
		name  string
	}{{1, "s"}, {1e3, "ms"}, {1e6, "µs"}} {
		if math.Abs(v)*u.scale >= 1 {
			return significant(v*u.scale) + " " + u.name
		}
	}
	return significant(v*1e9) + " ns"
}

// significant formats v with four significant digits and without an exponent.
func significant(v float64) string {
	decimals := 3
	if v != 0 {
		decimals = min(3, max(0, 3-int(math.Floor(math.Log10(math.Abs(v))))))
	}
	return strconv.FormatFloat(v, 'f', decimals, 64)
}

// formatSummary formats a median, with half the width of its confidence interval relative to it.
func formatSummary(unit string, s benchmath.Summary) string {
	text := formatValue(unit, s.Center)
	if unit == unitTime {
		text += " ±" + s.PctRangeString()
	}
	return text
}
