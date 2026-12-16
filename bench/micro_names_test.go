// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"fmt"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// microNames returns the full name of every micro benchmark, without the GOMAXPROCS suffix. The
// baseline, the budgets and the tables of cmd/benchreport refer to benchmarks by these names.
func microNames() []string {
	names := []string{"BenchmarkScore", "BenchmarkNodeRoute", "BenchmarkShardCheck"}
	for _, n := range []int{64, 512, 4096} {
		names = append(names, fmt.Sprintf("BenchmarkKeyShard/n=%d", n))
	}
	for _, m := range []int{3, 10, 50, 200} {
		for _, b := range []string{
			"NewRendezvous", "ResolverLookup", "ResolverLookupN3", "RingcompatNew", "HashringNew",
			"RingcompatLookup", "HashringLookup", "RingcompatLookupN3", "HashringLookupN3",
		} {
			names = append(names, fmt.Sprintf("Benchmark%s/M=%d", b, m))
		}
		for _, n := range []int{1, 3} {
			names = append(names,
				fmt.Sprintf("BenchmarkRank/M=%d/n=%d", m, n),
				fmt.Sprintf("BenchmarkPlacementRank/placement=rendezvous/M=%d/n=%d", m, n),
				fmt.Sprintf("BenchmarkPlacementRank/placement=ringcompat/M=%d/n=%d", m, n))
		}
		for _, n := range []int{64, 512, 4096} {
			names = append(names,
				fmt.Sprintf("BenchmarkBalanced/M=%d/n=%d", m, n),
				fmt.Sprintf("BenchmarkHashringAssign/M=%d/n=%d", m, n))
		}
	}
	for _, l := range []int{4, 12, 16, 64} {
		names = append(names,
			fmt.Sprintf("BenchmarkFingerprint32/impl=ringcompat/bytes=%d", l),
			fmt.Sprintf("BenchmarkFingerprint32/impl=go-farm/bytes=%d", l))
	}
	slices.Sort(names)
	return names
}

// TestMicroBenchmarks runs every benchmark once in a process of its own and checks that exactly
// the expected names come out, each once and each with its allocations, and Fingerprint32's with
// their throughput (AT-BEN-03).
func TestMicroBenchmarks(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("no go command: %v", err)
	}
	out, err := exec.Command(gobin, "test", "-count=1", "-run", "^$", "-bench", ".", "-benchtime", "1x", ".").CombinedOutput() //nolint:gosec // G204: the go command with fixed arguments.
	if err != nil {
		t.Fatalf("running every benchmark once: %v\n%s", err, out)
	}
	// go test leaves out the time and the throughput of a run too short for the clock to measure.
	line := regexp.MustCompile(`^(Benchmark\S+?)(?:-\d+)?\s+1\s+(?:([0-9.]+) ns/op\s+)?(?:([0-9.]+ MB/s)\s+)?\d+ B/op\s+(\d+) allocs/op$`)
	var got []string
	for l := range strings.Lines(string(out)) {
		l = strings.TrimSpace(l)
		if !strings.HasPrefix(l, "Benchmark") {
			continue
		}
		m := line.FindStringSubmatch(l)
		if m == nil {
			t.Errorf("benchmark line without B/op and allocs/op: %s", l)
			continue
		}
		if throughput := m[3] != ""; m[2] != "" && throughput != strings.HasPrefix(m[1], "BenchmarkFingerprint32/") {
			t.Errorf("%s: reports throughput: %v", m[1], throughput)
		}
		// Ringpop's ring allocates on each lookup and ringcompat's Lookup does not, which tells the
		// two rings' benchmarks apart.
		if base, _, _ := strings.Cut(m[1], "/"); base == "BenchmarkRingcompatLookup" || base == "BenchmarkHashringLookup" {
			if allocates := m[4] != "0"; allocates != (base == "BenchmarkHashringLookup") {
				t.Errorf("%s: %s allocs/op: it runs the other ring", m[1], m[4])
			}
		}
		got = append(got, m[1])
	}
	slices.Sort(got)
	want := microNames()
	for _, n := range want {
		if !slices.Contains(got, n) {
			t.Errorf("%s did not run", n)
		}
	}
	for _, n := range got {
		if !slices.Contains(want, n) {
			t.Errorf("%s is not in microNames", n)
		}
	}
	if len(got) != len(slices.Compact(slices.Clone(got))) {
		t.Error("a benchmark name repeats")
	}
}
