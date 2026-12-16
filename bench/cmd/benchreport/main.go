// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command benchreport checks a result set and generates its summary.
//
// Usage:
//
//	go run ./cmd/benchreport <dir>...
//	go run ./cmd/benchreport budget <baseline micro.txt> <new micro.txt> <budgets.json>
//	go run ./cmd/benchreport new-budgets <baseline micro.txt> <time ratio>
//
// A result set is a directory named <YYYY-MM-DD>-<env>-<label>, where env is e1 (micro
// benchmarks), e2 (placement statistics), e3 (Kubernetes) or e4 (Temporal) and label is made of
// [a-z0-9-]. It holds the raw outputs of the runs and env.json, which describes the machine and
// the commands. benchreport refuses a set that is incomplete, and otherwise writes summary.md:
// the comparisons, a section "Where tenure loses" with every measure on which tenure did worse
// than what it is compared with, and the method. The summary depends only on the other files of
// the set, so running benchreport again on a committed set changes nothing.
//
// "benchreport budget" compares a new run of the micro benchmarks with the baseline and exits 1 when
// a benchmark is over its budget: when its median time is more than time_ratio times the
// baseline's, with p < 0.05, or its median allocations or bytes per operation are more than allocs
// or bytes. budgets.json maps names of benchmarks, without the GOMAXPROCS suffix, to objects with
// these three keys, each optional. It prints every benchmark of the run with its difference;
// those without a budget never fail. "benchreport new-budgets" prints a budgets.json for a
// baseline.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run runs the command with args and returns its exit status.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, "usage: benchreport <dir>...\n"+strings.Replace(budgetUsage, "usage:", "      ", 1))
		return 2
	}
	switch args[0] {
	case "budget":
		return runBudget(args[1:], stdout, stderr)
	case "new-budgets":
		return runNewBudgets(args[1:], stdout, stderr)
	}
	for _, dir := range args {
		if err := report(dir); err != nil {
			_, _ = fmt.Fprintf(stderr, "benchreport: %v\n", err)
			return 1
		}
	}
	return 0
}

// A resultSet is a checked result set: its name and environment are valid.
type resultSet struct {
	dir  string // as given on the command line
	name string
	kind string // "e1" … "e4"
	env  environment
}

// summarizers compute the summary of each kind of result set from its raw outputs.
var summarizers = map[string]func(*resultSet) (*summary, error){
	"e1": summarizeE1,
	"e2": summarizeE2,
	"e3": summarizeE3,
	"e4": summarizeE4,
}

// report checks the result set in dir and writes its summary.md.
func report(dir string) error {
	text, _, err := summaryOf(dir)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "summary.md"), text, 0o644) //nolint:gosec // G306: a file to publish
}

// summaryOf checks the result set in dir and returns the text of its summary.md.
func summaryOf(dir string) ([]byte, *resultSet, error) {
	set, err := open(dir)
	if err != nil {
		return nil, nil, err
	}
	s, err := summarizers[set.kind](set) // open has checked that the kind is one of them
	if err != nil {
		return nil, nil, err
	}
	return s.markdown(set), set, nil
}

var setName = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})-(e[1-4])-[a-z0-9-]+$`)

// open checks the name and env.json of the result set in dir.
func open(dir string) (*resultSet, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	name := filepath.Base(abs)
	m := setName.FindStringSubmatch(name)
	if m != nil {
		if _, err := time.Parse(time.DateOnly, m[1]); err != nil {
			m = nil
		}
	}
	if m == nil {
		return nil, fmt.Errorf("%s: name must be <YYYY-MM-DD>-<env>-<label>", dir)
	}
	set := &resultSet{dir: dir, name: name, kind: m[2]}
	path := filepath.Join(dir, "env.json")
	data, err := os.ReadFile(path) //nolint:gosec // G304: the result set the user names
	if err != nil {
		return nil, missingFile(err, dir, "env.json")
	}
	if err := json.Unmarshal(data, &set.env); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if key := set.env.missing(set.kind); key != "" {
		return nil, fmt.Errorf("%s: missing %s", path, key)
	}
	return set, nil
}

// missingFile turns the error of opening name in dir into one that says the set lacks the file,
// when it does.
func missingFile(err error, dir, name string) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%s: missing %s", dir, name)
	}
	return err
}
