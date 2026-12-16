// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// testEnv returns a complete env.json for a kind of result set, without the keys in drop.
func testEnv(kind string, drop ...string) string {
	values := map[string]string{"cpu_count": "8", "commands": `["go test -bench . ./"]`, "nodes": "4", "clock_offsets": `{"node-a": "1ms"}`}
	var b strings.Builder
	b.WriteString("{")
	for _, key := range slices.Concat(commonKeys, kindKeys[kind]) {
		if slices.Contains(drop, key) {
			continue
		}
		v := values[key]
		if v == "" {
			v = `"` + key + ` value"`
		}
		_, _ = fmt.Fprintf(&b, "%q: %s,\n", key, v)
	}
	return strings.TrimSuffix(b.String(), ",\n") + "}\n"
}

// writeSet creates the result set name with files in a new directory and returns its path.
func writeSet(t *testing.T, name string, files map[string]string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	for f, text := range files {
		path := filepath.Join(dir, f)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// runReport runs benchreport on dir and returns its exit status, its output and summary.md.
func runReport(t *testing.T, dir string) (code int, stderr, summary string) {
	t.Helper()
	var b strings.Builder
	code = run([]string{dir}, io.Discard, &b)
	data, err := os.ReadFile(filepath.Join(dir, "summary.md")) //nolint:gosec // G304: a file this test wrote
	if err != nil && code == 0 {
		t.Fatalf("benchreport exits 0 without a summary: %v", err)
	}
	return code, b.String(), string(data)
}

// microText returns the output of go test -bench for every benchmark E1 needs, ten times each.
// value returns a benchmark's time in nanoseconds, its bytes and its allocations; the time gets
// noise of up to ±2%.
func microText(seed uint64, value func(name string) (ns float64, bytes, allocs int)) string {
	rng := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // G404: a test's seeded sequence.
	var b strings.Builder
	b.WriteString("goos: linux\ngoarch: amd64\npkg: github.com/hmdsefi/tenure/bench\ncpu: Test CPU\n")
	for _, name := range e1Names() {
		ns, bytes, allocs := value(name)
		for range 10 {
			_, _ = fmt.Fprintf(&b, "%s-8 \t 1000000\t %.4f ns/op\t %d B/op\t %d allocs/op\n", name, ns*(0.98+0.04*rng.Float64()), bytes, allocs)
		}
	}
	b.WriteString("PASS\n")
	return b.String()
}

// e1Names returns every benchmark an E1 set must have.
func e1Names() []string {
	names := slices.Clone(e1Alone)
	for _, g := range e1Groups() {
		for _, p := range g.pairs {
			names = append(names, p.tenure, p.other)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// even gives tenure half of Ringpop's time and no allocations.
func even(name string) (float64, int, int) {
	if strings.Contains(name, "Hashring") || strings.Contains(name, "go-farm") {
		return 200, 80, 3
	}
	return 100, 0, 0
}

const e1Set = "2026-12-01-e1-test"

// TestResultSetChecks checks the messages for badly named and incomplete sets (AT-BEN-16).
func TestResultSetChecks(t *testing.T) {
	micro := microText(1, even)
	full := map[string]string{"env.json": testEnv("e1"), "micro.txt": micro, "micro-purego.txt": micro}
	with := func(file, text string) map[string]string {
		files := make(map[string]string)
		for f, x := range full {
			files[f] = x
		}
		if text == "" {
			delete(files, file)
		} else {
			files[file] = text
		}
		return files
	}
	const badName = "name must be <YYYY-MM-DD>-<env>-<label>"
	for _, tc := range []struct {
		name  string
		files map[string]string
		want  string // after "benchreport: <dir>", or "" for success
	}{
		{e1Set, full, ""},
		{"2026-13-01-e1-x", full, ": " + badName},
		{"2026-02-30-e1-x", full, ": " + badName},
		{"2026-12-01-e5-x", full, ": " + badName},
		{"2026-12-01-e1-", full, ": " + badName},
		{"2026-12-01-e1-Upper", full, ": " + badName},
		{"2026-12-01-e1", full, ": " + badName},
		{"x2026-12-01-e1-x", full, ": " + badName},
		{e1Set, with("env.json", ""), ": missing env.json"},
		{e1Set, with("env.json", testEnv("e1", "cpu_model")), "/env.json: missing cpu_model"},
		{e1Set, with("env.json", testEnv("e1", "go_farm")), "/env.json: missing go_farm"},
		{e1Set, with("env.json", strings.Replace(testEnv("e1"), `"governor value"`, `""`, 1)), "/env.json: missing governor"},
		{e1Set, with("env.json", strings.Replace(testEnv("e1"), `["go test -bench . ./"]`, `[]`, 1)), "/env.json: missing commands"},
		{e1Set, with("micro-purego.txt", ""), ": missing micro-purego.txt"},
		{e1Set, with("micro.txt", strings.ReplaceAll(micro, "BenchmarkScore-8", "BenchmarkOther-8")), "/micro.txt: no result for BenchmarkScore"},
		{e1Set, with("micro.txt", strings.Replace(micro, "BenchmarkScore-8", "BenchmarkOther-8", 1)), "/micro.txt: BenchmarkScore has 9 results in sec/op, want at least 10"},
	} {
		t.Run(tc.name+tc.want, func(t *testing.T) {
			dir := writeSet(t, tc.name, tc.files)
			code, stderr, _ := runReport(t, dir)
			if tc.want == "" {
				if code != 0 || stderr != "" {
					t.Fatalf("benchreport exits %d with %q, want success", code, stderr)
				}
				return
			}
			if want := "benchreport: " + dir + tc.want + "\n"; code != 1 || stderr != want {
				t.Errorf("benchreport exits %d with\n%s\nwant 1 with\n%s", code, stderr, want)
			}
			if _, err := os.Stat(filepath.Join(dir, "summary.md")); err == nil {
				t.Error("a refused set got a summary.md")
			}
		})
	}
	for kind, key := range map[string]string{"e3": "probe_interval", "e4": "temporal_fork_commit"} {
		dir := writeSet(t, "2026-12-01-"+kind+"-x", map[string]string{"env.json": testEnv(kind, key)})
		if code, stderr, _ := runReport(t, dir); code != 1 || stderr != "benchreport: "+dir+"/env.json: missing "+key+"\n" {
			t.Errorf("%s without %s: exits %d with %q", kind, key, code, stderr)
		}
	}
}

// TestMicroNoise checks that two runs drawn from one distribution show no difference for any
// benchmark, and that a doubled BenchmarkScore shows one, alone (AT-BEN-04).
func TestMicroNoise(t *testing.T) {
	read := func(seed uint64, value func(string) (float64, int, int)) microResults {
		dir := writeSet(t, "x", map[string]string{"micro.txt": microText(seed, value)})
		res, err := readMicro(filepath.Join(dir, "micro.txt"))
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	differing := func(a, b microResults) []string {
		var names []string
		for _, name := range e1Names() {
			for _, m := range measures {
				base, err := a.sample(name, m.unit)
				if err != nil {
					t.Fatal(err)
				}
				value, err := b.sample(name, m.unit)
				if err != nil {
					t.Fatal(err)
				}
				c := compare(base, value)
				if c.significant() {
					names = append(names, name+" "+c.String())
				} else if c.String() != "none" {
					t.Errorf("%s: an insignificant difference prints %q", name, c)
				}
			}
		}
		return names
	}
	// At p < 0.05 one comparison in twenty of equal distributions differs by chance, so the two
	// runs are halves of one sample, interleaved by rank: equal distributions without the luck.
	a, b := read(1, even), microResults{}
	for name, units := range a {
		b[name] = make(map[string][]float64)
		for unit, values := range units {
			sorted := slices.Sorted(slices.Values(values))
			for i, v := range sorted {
				b[name][unit] = append(b[name][unit], v*(1+0.0001*float64(1-2*(i%2))))
			}
		}
	}
	if got := differing(a, b); len(got) != 0 {
		t.Errorf("two runs from one distribution differ in %v", got)
	}
	doubled := read(2, func(name string) (float64, int, int) {
		ns, bytes, allocs := even(name)
		if name == "BenchmarkScore" {
			ns *= 2
		}
		return ns, bytes, allocs
	})
	var got []string
	for _, d := range differing(a, doubled) {
		if strings.HasPrefix(d, "BenchmarkScore ") {
			got = append(got, d)
		}
	}
	if len(got) != 1 || !strings.Contains(got[0], "+") || !strings.Contains(got[0], "(p=0.000)") {
		t.Errorf("a doubled BenchmarkScore shows %v, want one significant increase", got)
	}
}

// lossSection returns the section "Where tenure loses" of a summary.
func lossSection(t *testing.T, summary string) string {
	t.Helper()
	_, after, ok := strings.Cut(summary, "\n## Where tenure loses\n")
	if !ok {
		t.Fatalf("the summary has no section on where tenure loses:\n%s", summary)
	}
	text, _, _ := strings.Cut(after, "\n## ")
	return text
}

// TestWhereTenureLoses checks that a significantly slower tenure benchmark is listed, per build
// and with its counterpart, that more memory is listed too, and that nothing else is
// (AT-BEN-17).
func TestWhereTenureLoses(t *testing.T) {
	slow := microText(3, func(name string) (float64, int, int) {
		switch name {
		case "BenchmarkRank/M=200/n=1":
			return 5700, 112, 1
		case "BenchmarkBalanced/M=3/n=64":
			return 150, 81, 1
		}
		return even(name)
	})
	dir := writeSet(t, e1Set, map[string]string{
		"env.json": testEnv("e1"), "micro.txt": slow, "micro-purego.txt": microText(4, even),
	})
	code, stderr, summary := runReport(t, dir)
	if code != 0 {
		t.Fatalf("benchreport exits %d: %s", code, stderr)
	}
	var rows []string
	for l := range strings.Lines(lossSection(t, summary)) {
		if strings.HasPrefix(l, "| Benchmark") {
			rows = append(rows, strings.TrimSpace(l))
		}
	}
	want := []struct{ prefix, contains string }{
		{"| BenchmarkRank/M=200/n=1 (default) | time per operation | 5.", "(BenchmarkHashringLookup/M=200) | +27"},
		{"| BenchmarkRank/M=200/n=1 (default) | bytes allocated per operation | 112 | 80 (BenchmarkHashringLookup/M=200)", "+40.0% (p=0.000)"},
		{"| BenchmarkBalanced/M=3/n=64 (default) | bytes allocated per operation | 81 | 80 (BenchmarkHashringAssign/M=3/n=64)", "+1.2% (p=0.000)"},
	}
	if len(rows) != len(want) {
		t.Fatalf("the section lists\n%s\nwant %d rows", strings.Join(rows, "\n"), len(want))
	}
	for i, w := range want {
		if !strings.HasPrefix(rows[i], w.prefix) || !strings.Contains(rows[i], w.contains) {
			t.Errorf("row %d is\n%s\nwant it to start with %q and contain %q", i, rows[i], w.prefix, w.contains)
		}
	}

	even := microText(5, even)
	dir = writeSet(t, e1Set, map[string]string{"env.json": testEnv("e1"), "micro.txt": even, "micro-purego.txt": even})
	if code, stderr, summary = runReport(t, dir); code != 0 {
		t.Fatalf("benchreport exits %d: %s", code, stderr)
	}
	if text := lossSection(t, summary); !strings.Contains(text, "On no measure") || strings.Contains(text, "|") {
		t.Errorf("a set without losses has the section\n%s", text)
	}
}

// TestE1Summary checks the tables of a summary: every pair of each build with tenure's value
// next to Ringpop's, the benchmarks without a counterpart, the method from env.json, the trial
// notice, and that a second run writes the same bytes.
func TestE1Summary(t *testing.T) {
	env := strings.Replace(testEnv("e1"), "{", `{"trial": "Measured on a laptop.", "note": "a|b",`, 1)
	dir := writeSet(t, e1Set, map[string]string{
		"env.json": env, "micro.txt": microText(6, even), "micro-purego.txt": microText(7, even),
	})
	code, stderr, summary := runReport(t, dir)
	if code != 0 {
		t.Fatalf("benchreport exits %d: %s", code, stderr)
	}
	if _, _, again := runReport(t, dir); again != summary {
		t.Error("a second run writes another summary")
	}
	for _, want := range []string{
		"# " + e1Set + "\n",
		"**Trial run, not a published result.** Measured on a laptop.\n",
		"## Finding the member of a key, default build\n",
		"## Finding the member of a key, with go-farm's generic code (purego)\n",
		"| `cpu_model` | cpu_model value |\n",
		"| `cpu_count` | 8 |\n",
		"| `note` | a\\|b |\n",
		"```shell\ngo test -bench . ./\n```\n",
		"Mann-Whitney",
	} {
		if !strings.Contains(summary, want) {
			t.Errorf("the summary lacks %q", want)
		}
	}
	for _, g := range e1Groups() {
		for _, p := range g.pairs {
			row := "| " + p.tenure + " | " + p.other + " | "
			if n := strings.Count(summary, row); n != 2 {
				t.Errorf("the summary has %d rows for %s next to %s, want one per build", n, p.tenure, p.other)
			}
			_, rest, _ := strings.Cut(summary, row)
			rest, _, _ = strings.Cut(rest, "\n")
			cells := strings.Split(rest, " | ")
			if len(cells) != 7 || !strings.Contains(cells[0], " ns ±") || cells[0][0] != '1' && cells[0][0] != '9' || cells[1][0] != '1' && cells[1][0] != '2' ||
				!strings.HasPrefix(cells[2], "-") || cells[3] != "0" || cells[4] != "80" || cells[5] != "0" || cells[6] != "3 |" {
				t.Errorf("%s next to %s has the cells %q", p.tenure, p.other, cells)
			}
		}
	}
	for _, name := range e1Alone {
		if strings.Count(summary, "| "+name+" | ") != 2 {
			t.Errorf("the summary lacks %s", name)
		}
	}
}

// TestE1GroupsCoverBench checks that the names E1's tables use are those of package bench's
// benchmarks: every benchmark is in a table, and every name in a table is a benchmark.
func TestE1GroupsCoverBench(t *testing.T) {
	data, err := os.ReadFile("../../micro_test.go")
	if err != nil {
		t.Fatal(err)
	}
	used := make(map[string]bool)
	for _, name := range e1Names() {
		base, _, _ := strings.Cut(name, "/")
		used[base] = true
	}
	defined := make(map[string]bool)
	for l := range strings.Lines(string(data)) {
		if rest, ok := strings.CutPrefix(l, "func Benchmark"); ok {
			name, _, _ := strings.Cut(rest, "(")
			defined["Benchmark"+name] = true
		}
	}
	for name := range defined {
		if !used[name] {
			t.Errorf("%s is in no table", name)
		}
	}
	for name := range used {
		if !defined[name] {
			t.Errorf("package bench has no %s", name)
		}
	}
}

// TestE1Pairs checks that both benchmarks of a pair have the same size: the same number of
// members, shards or bytes, and the same number of members per lookup.
func TestE1Pairs(t *testing.T) {
	param := func(name, key string) string {
		for part := range strings.SplitSeq(name, "/") {
			if v, ok := strings.CutPrefix(part, key+"="); ok {
				return v
			}
		}
		return ""
	}
	for _, g := range e1Groups() {
		for _, p := range g.pairs {
			members := param(p.tenure, "M")
			if p.tenure == "BenchmarkNodeRoute" {
				members = "3" // its group has three nodes
			}
			if members != param(p.other, "M") || param(p.tenure, "bytes") != param(p.other, "bytes") {
				t.Errorf("%s is compared with %s", p.tenure, p.other)
			}
			n, ring := param(p.tenure, "n"), strings.HasPrefix(p.other, "BenchmarkHashringLookup")
			switch {
			case ring && strings.HasPrefix(p.other, "BenchmarkHashringLookupN3/") != (n == "3" || strings.Contains(p.tenure, "LookupN3/")),
				!ring && n != param(p.other, "n"):
				t.Errorf("%s is compared with %s", p.tenure, p.other)
			}
		}
	}
}

// TestFormatSeconds checks the units and digits of times.
func TestFormatSeconds(t *testing.T) {
	for v, want := range map[float64]string{
		3.1416e-9: "3.142 ns", 115.74e-9: "115.7 ns", 999.4e-9: "999.4 ns", 5698e-9: "5.698 µs",
		66550167e-9: "66.55 ms", 2.5: "2.500 s", 0: "0.000 ns", 0.4e-9: "0.400 ns",
	} {
		if got := formatSeconds(v); got != want {
			t.Errorf("formatSeconds(%g) = %s, want %s", v, got, want)
		}
	}
}

// TestPublishedSets checks that every result set under bench/results is complete and no trial, and
// that benchreport writes its summary.md as it is committed.
func TestPublishedSets(t *testing.T) {
	for _, problem := range checkPublished("../../results") {
		t.Error(problem)
	}
}

// checkPublished returns what is wrong with the result sets in the directory results.
func checkPublished(results string) (problems []string) {
	entries, err := os.ReadDir(results)
	if os.IsNotExist(err) {
		return nil // nothing is published yet
	}
	if err != nil {
		return []string{err.Error()}
	}
	for _, e := range entries {
		got, set, err := summaryOf(filepath.Join(results, e.Name()))
		if err != nil {
			problems = append(problems, e.Name()+" is refused: "+err.Error())
			continue
		}
		want, err := os.ReadFile(filepath.Join(results, e.Name(), "summary.md")) //nolint:gosec // G304: a file of the set
		if err != nil || string(got) != string(want) {
			problems = append(problems, e.Name()+": summary.md is not what benchreport writes")
		}
		if set.env.text(trialKey) != "" {
			problems = append(problems, e.Name()+" is a trial")
		}
	}
	return problems
}

// TestCheckPublished checks checkPublished on sets that may and may not be published.
func TestCheckPublished(t *testing.T) {
	micro := microText(1, even)
	files := map[string]string{"env.json": testEnv("e1"), "micro.txt": micro, "micro-purego.txt": micro}
	good := writeSet(t, e1Set, files)
	results := filepath.Dir(good)
	check := func(want string) {
		t.Helper()
		if got := strings.Join(checkPublished(results), "\n"); got != want {
			t.Errorf("the problems are %q, want %q", got, want)
		}
	}
	check(e1Set + ": summary.md is not what benchreport writes") // there is none
	runReport(t, good)
	check("")
	if err := os.WriteFile(filepath.Join(good, "summary.md"), []byte("edited"), 0o600); err != nil {
		t.Fatal(err)
	}
	check(e1Set + ": summary.md is not what benchreport writes")
	if err := os.WriteFile(filepath.Join(good, "env.json"), []byte(strings.Replace(testEnv("e1"), "{", `{"trial": "A laptop.",`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	runReport(t, good)
	check(e1Set + " is a trial")
	if err := os.Remove(filepath.Join(good, "micro.txt")); err != nil {
		t.Fatal(err)
	}
	check(e1Set + " is refused: " + good + ": missing micro.txt")
	if got := checkPublished(filepath.Join(results, "none")); got != nil {
		t.Errorf("without any set the problems are %q", got)
	}
}
