// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"fmt"
	"path/filepath"
)

// microFiles are the raw outputs of an E1 set, one per build.
var microFiles = []struct{ file, build, title string }{
	{"micro.txt", "default", "default build"},
	{"micro-purego.txt", "purego", "with go-farm's generic code (purego)"},
}

// A pair is a benchmark of tenure and the benchmark of Temporal's ring that does the same job on
// the same inputs.
type pair struct{ tenure, other string }

// A pairGroup is a table of pairs.
type pairGroup struct {
	title, intro string
	pairs        []pair
}

// e1Groups returns the comparisons of E1.
func e1Groups() []pairGroup {
	members := []int{3, 10, 50, 200}
	var hash, build, assign, one, three []pair
	for _, l := range []int{4, 12, 16, 64} {
		hash = append(hash, pair{
			fmt.Sprintf("BenchmarkFingerprint32/impl=ringcompat/bytes=%d", l),
			fmt.Sprintf("BenchmarkFingerprint32/impl=go-farm/bytes=%d", l),
		})
	}
	for _, name := range []string{"RingcompatNew", "NewRendezvous"} {
		for _, m := range members {
			build = append(build, pair{fmt.Sprintf("Benchmark%s/M=%d", name, m), fmt.Sprintf("BenchmarkHashringNew/M=%d", m)})
		}
	}
	for _, m := range members {
		for _, n := range []int{64, 512, 4096} {
			assign = append(assign, pair{fmt.Sprintf("BenchmarkBalanced/M=%d/n=%d", m, n), fmt.Sprintf("BenchmarkHashringAssign/M=%d/n=%d", m, n)})
		}
	}
	lookups := func(n int, plain, ring string) []pair {
		var ps []pair
		add := func(format string) {
			for _, m := range members {
				ps = append(ps, pair{fmt.Sprintf(format, m), fmt.Sprintf("Benchmark%s/M=%d", ring, m)})
			}
		}
		add("BenchmarkRingcompat" + plain + "/M=%d")
		add("BenchmarkResolver" + plain + "/M=%d")
		add(fmt.Sprintf("BenchmarkRank/M=%%d/n=%d", n))
		add(fmt.Sprintf("BenchmarkPlacementRank/placement=rendezvous/M=%%d/n=%d", n))
		add(fmt.Sprintf("BenchmarkPlacementRank/placement=ringcompat/M=%%d/n=%d", n))
		return ps
	}
	one = append(lookups(1, "Lookup", "HashringLookup"), pair{"BenchmarkNodeRoute", "BenchmarkHashringLookup/M=3"})
	three = lookups(3, "LookupN3", "HashringLookupN3")
	return []pairGroup{
		{"Finding the member of a key", "One lookup of a key from the corpus. `BenchmarkNodeRoute` runs in a group of three nodes with 64 shards.", one},
		{"Finding the three members of a key", "", three},
		{"Building a placement for a new member list", "", build},
		{"Assigning every shard", "`core.Balanced` computes the whole assignment; Temporal's ring does the same job with a new ring and a lookup per shard. A process does this once per change of the members, not per request.", assign},
		{"The hash function of the ring", "", hash},
	}
}

// e1Alone are the benchmarks of tenure that Temporal's ring has no counterpart for.
var e1Alone = []string{
	"BenchmarkKeyShard/n=64", "BenchmarkKeyShard/n=512", "BenchmarkKeyShard/n=4096", "BenchmarkScore", "BenchmarkShardCheck",
}

// summarizeE1 compares the micro benchmarks of each build.
func summarizeE1(set *resultSet) (*summary, error) {
	s := &summary{method: []string{
		fmt.Sprintf("Values are medians over the repetitions of each benchmark, times with the half-width of their %.0f%% confidence interval. "+
			"A difference is the tenure median relative to the Ringpop one; it counts when the Mann-Whitney U test gives p < %.2f, and is \"none\" otherwise. "+
			"These are the statistics of benchstat, from golang.org/x/perf/benchmath. "+
			"Both sides get the same members and the same keys in the same order.", confidence*100, alpha),
	}}
	for _, mf := range microFiles {
		path := filepath.Join(set.dir, mf.file)
		res, err := readMicro(path)
		if err != nil {
			return nil, missingFile(err, set.dir, mf.file)
		}
		if err := s.addMicro(res, mf.build, mf.title); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	return s, nil
}

// addMicro adds the tables and losses of one build's results.
func (s *summary) addMicro(res microResults, build, title string) error {
	for _, g := range e1Groups() {
		sec := section{
			title: g.title + ", " + title, intro: g.intro,
			head: []string{"tenure benchmark", "Ringpop benchmark", "tenure", "Ringpop", "Difference", "tenure B/op", "Ringpop B/op", "tenure allocs/op", "Ringpop allocs/op"},
		}
		for _, p := range g.pairs {
			row := []string{p.tenure, p.other}
			for _, m := range measures {
				base, err := res.sample(p.other, m.unit)
				if err != nil {
					return err
				}
				value, err := res.sample(p.tenure, m.unit)
				if err != nil {
					return err
				}
				c := compare(base, value)
				row = append(row, formatSummary(m.unit, c.value), formatSummary(m.unit, c.base))
				if m.unit == unitTime {
					row = append(row, c.String())
				}
				if c.larger() {
					s.losses = append(s.losses, loss{
						what: p.tenure + " (" + build + ")", measure: m.name,
						tenure: formatValue(m.unit, c.value.Center),
						other:  formatValue(m.unit, c.base.Center) + " (" + p.other + ")",
						by:     c.String(),
					})
				}
			}
			sec.rows = append(sec.rows, row)
		}
		s.sections = append(s.sections, sec)
	}
	alone := section{title: "Calls with no counterpart in Ringpop, " + title, head: []string{"tenure benchmark", "tenure", "B/op", "allocs/op"}}
	for _, name := range e1Alone {
		row := []string{name}
		for _, m := range measures {
			v, err := res.sample(name, m.unit)
			if err != nil {
				return err
			}
			row = append(row, formatSummary(m.unit, compare(v, v).value))
		}
		alone.rows = append(alone.rows, row)
	}
	s.sections = append(s.sections, alone)
	return nil
}
