// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
	"github.com/hmdsefi/tenure/bench/internal/e4"
)

// A temporalRun is a synthetic E4 run in which the history host c is replaced by d.
type temporalRun struct {
	run e4.Run
	// gap is how long each of c's shards has no host, converged when the last host refreshes its
	// ring, and slow how long the slowest workflows during the change take.
	gap, converged, slow time.Duration
	failed               int // workflows that fail during the change
	extraMoves           int // shards that move between the hosts that stay
	writes               int // to the Kubernetes API, in the 30 s of the run
}

// files returns the files of the run, by path in the set.
func (r *temporalRun) files(t *testing.T) map[string]string {
	t.Helper()
	at := func(d time.Duration) int64 { return trigger + int64(d) }
	const end = 30 * time.Second
	run := r.run
	run.Trigger, run.End, run.Before, run.Rate = trigger, at(end), e3.Duration(10*time.Second), 10
	run.Pods = []e3.Pod{
		{Name: "a", Seen: at(-time.Minute)}, {Name: "b", Seen: at(-time.Minute)},
		{Name: "c", Seen: at(-time.Minute), Leaving: at(time.Second), Deleted: at(2 * time.Second)}, {Name: "d", Seen: at(500 * time.Millisecond)},
	}
	run.Clocks = []e3.Clock{{Node: "n", When: "start", Offset: e3.Duration(time.Millisecond), RTT: e3.Duration(time.Millisecond)}}

	var lines []string
	shard := func(pod string, n int, event string, d time.Duration) {
		lines = append(lines, fmt.Sprintf(`{"pod":%q,"line":{"level":"info","tenure_bench":"shard","shard":%d,"event":%q,"host":"h","unix_nano":%d}}`, pod, n, event, at(d)))
	}
	ring := func(pod, sum string, d time.Duration) {
		lines = append(lines, fmt.Sprintf(`{"pod":%q,"line":{"tenure_bench":"ring","service":"history","members":3,"checksum":%q,"unix_nano":%d}}`, pod, sum, at(d)))
	}
	extra := r.extraMoves
	for n := 1; n <= run.HistoryShards; n++ {
		host := "abc"[n%3 : n%3+1]
		shard(host, n, "acquired", -50*time.Second)
		switch {
		case host == "c":
			shard("c", n, "closed", time.Second)
			shard("d", n, "acquired", time.Second+r.gap)
		case host == "a" && extra > 0:
			extra--
			shard("b", n, "acquired", 3*time.Second)
			shard("a", n, "closed", 4*time.Second)
		}
	}
	for _, p := range []string{"a", "b", "c"} {
		ring(p, "x", -50*time.Second)
	}
	ring("a", "y", time.Second)
	ring("b", "y", time.Second)
	ring("d", "y", r.converged)

	load := []string{e4.LoadHeader}
	for s := time.Duration(-15); s <= 35; s++ {
		n := int(s+15) * 10
		f := 0
		if s > 1 {
			f = r.failed
		}
		load = append(load, fmt.Sprintf("%d,%d,%d,%d", at(s*time.Second), n, n-f, f))
	}
	starts, workflows := []string{e4.StartHeader}, []string{e4.WorkflowHeader}
	for i := range 500 {
		start, took := time.Duration(i-150)*100*time.Millisecond, 50*time.Millisecond
		if start >= time.Second && start < 2*time.Second {
			took = r.slow
		}
		starts = append(starts, fmt.Sprintf("%d,%d", i, at(start)))
		workflows = append(workflows, fmt.Sprintf("%d,%d,Completed", i, at(start+took)))
	}
	text, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}
	dir := fmt.Sprintf("%s/%d-%d/%s/%d/", run.Experiment, run.HistoryShards, run.HistoryHosts, run.Configuration, run.Repetition)
	return map[string]string{
		dir + "run.json":          string(text),
		dir + "temporal.jsonl.gz": gz(t, strings.Join(lines, "\n")+"\n"),
		dir + "load.csv":          strings.Join(load, "\n") + "\n",
		dir + "starts.csv.gz":     gz(t, strings.Join(starts, "\n")+"\n"),
		dir + "workflows.csv.gz":  gz(t, strings.Join(workflows, "\n")+"\n"),
		dir + "apiserver.csv": fmt.Sprintf("%s\n%d,idle,start,10\n%d,idle,end,40\n%d,run,start,100\n%d,run,end,%d\n",
			e3.APIServerHeader, at(-3*time.Minute), at(-3*time.Minute+30*time.Second), at(0), at(end), 130+r.writes),
	}
}

// e4Files returns a set with three repetitions of one experiment and size for each of the named
// configurations, with the runs of runs.
func e4Files(t *testing.T, experiment string, shards int, runs map[string]temporalRun) map[string]string {
	t.Helper()
	files := map[string]string{"env.json": testEnv("e4")}
	for name, r := range runs {
		for rep := 1; rep <= 3; rep++ {
			r.run = e4.Run{Experiment: experiment, Configuration: name, HistoryShards: shards, HistoryHosts: 3, Repetition: rep}
			maps.Copy(files, r.files(t))
		}
	}
	return files
}

const e4Set = "2026-12-01-e4-test"

// fourRuns are runs in which tenure-k8s is worse than ringpop on gaps, convergence, errors,
// latency and API writes, tenure-gossip better on all, and tenure-k8s-ringcompat moves more.
func fourRuns() map[string]temporalRun {
	return map[string]temporalRun{
		"ringpop":               {gap: 400 * time.Millisecond, converged: 3 * time.Second, slow: 500 * time.Millisecond, failed: 3},
		"tenure-k8s":            {gap: 900 * time.Millisecond, converged: 5 * time.Second, slow: 2 * time.Second, failed: 6, writes: 75},
		"tenure-gossip":         {gap: 100 * time.Millisecond, converged: 2 * time.Second, slow: 100 * time.Millisecond},
		"tenure-k8s-ringcompat": {gap: 400 * time.Millisecond, converged: 3 * time.Second, slow: 500 * time.Millisecond, failed: 3, extraMoves: 20, writes: 60},
	}
}

// TestE4Summary checks a set with the four configurations: every measure for each, and the
// measures on which a configuration on tenure is worse than ringpop under "Where tenure loses"
// (AT-BEN-15).
func TestE4Summary(t *testing.T) {
	files := e4Files(t, e4.Deploy, 512, fourRuns())
	dir := writeSet(t, e4Set, files)
	code, stderr, summary := runReport(t, dir)
	if code != 0 {
		t.Fatalf("benchreport exits %d: %s", code, stderr)
	}
	if _, _, again := runReport(t, dir); again != summary {
		t.Error("a second run writes another summary")
	}
	const of = ": `deploy`, 512 history shards, 3 history hosts"
	// 170 shards are on a, 171 on b and 171 on c: n mod 3 for n from 1 to 512.
	for title, want := range map[string]map[string][]string{
		"Balance and moves" + of: { // fullest, ratio, moves, per host
			"ringpop":               {"171", "1.00", "171", "171.0"},
			"tenure-k8s":            {"171", "1.00", "171", "171.0"},
			"tenure-gossip":         {"171", "1.00", "171", "171.0"},
			"tenure-k8s-ringcompat": {"171", "1.00", "191", "191.0"},
		},
		"Shard gaps" + of: { // median, p99, max, sum, clock error
			"ringpop":               {"400 ms", "400 ms", "400 ms", "68.40", "2 ms"},
			"tenure-k8s":            {"900 ms", "900 ms", "900 ms", "153.90", "2 ms"},
			"tenure-gossip":         {"100 ms", "100 ms", "100 ms", "17.10", "2 ms"},
			"tenure-k8s-ringcompat": {"400 ms", "400 ms", "400 ms", "68.40", "2 ms"},
		},
		"Convergence and API writes" + of: {
			"ringpop":               {"3000 ms", "–", "–"},
			"tenure-k8s":            {"5000 ms", "75.0", "2.50"},
			"tenure-gossip":         {"2000 ms", "–", "–"},
			"tenure-k8s-ringcompat": {"3000 ms", "60.0", "2.00"},
		},
		"Workflows" + of: { // window, failed before, during, per 1000, not completed, slow before, during, p99 before, during
			"ringpop":               {"30.0 s", "0", "3", "10.00", "0", "0", "0", "50 ms", "500 ms"},
			"tenure-k8s":            {"30.0 s", "0", "6", "20.00", "0", "0", "10", "50 ms", "2000 ms"},
			"tenure-gossip":         {"30.0 s", "0", "0", "0.00", "0", "0", "0", "50 ms", "100 ms"},
			"tenure-k8s-ringcompat": {"30.0 s", "0", "3", "10.00", "0", "0", "0", "50 ms", "500 ms"},
		},
	} {
		columns := map[string][]string{
			"Balance and moves":          {mostShards, shardRatio, shardMoves, movesReplaced},
			"Shard gaps":                 {shardGapMedian, shardGapP99, shardGapMax, shardGapSum, shardGapError},
			"Convergence and API writes": {ringConverged, leaseWrites, leaseRate},
			"Workflows":                  {windowDuring, errorsBefore, errorsDuring, errorShare, unfinished, slowBefore, slowDuring, p99Before, p99During},
		}[strings.TrimSuffix(title, of)]
		for name, values := range want {
			row := tableRow(t, summary, title, "`"+name+"`")
			for i, c := range columns {
				if row[c] != values[i] {
					t.Errorf("%s, %s: %s is %s, want %s", title, name, c, row[c], values[i])
				}
			}
		}
	}

	losses := make(map[string][]string) // configuration → measures
	for l := range strings.Lines(lossSection(t, summary)) {
		if cells := strings.Split(l, " | "); strings.HasPrefix(l, "| `") {
			name, _, _ := strings.Cut(strings.TrimPrefix(cells[0], "| `"), "`")
			losses[name] = append(losses[name], cells[1])
		}
	}
	want := map[string][]string{
		"tenure-k8s":            {shardGapMedian, shardGapP99, shardGapMax, shardGapSum, ringConverged, errorsDuring, slowDuring, p99During, leaseWrites},
		"tenure-k8s-ringcompat": {shardMoves, movesReplaced, leaseWrites},
	}
	if !maps.EqualFunc(losses, want, slices.Equal) {
		t.Errorf("the losses are %v, want %v", losses, want)
	}
	if !strings.Contains(summary, "| `tenure-k8s`"+strings.TrimPrefix(of, ":")+" | median shard gap | 900 ms | 400 ms (`ringpop`) | +125.0% (p=") &&
		!strings.Contains(summary, "| `tenure-k8s`, "+strings.TrimPrefix(of, ": ")+" | median shard gap | 900 ms | 400 ms (`ringpop`) | +125.0% (p=") {
		t.Errorf("the loss on the median gap does not state both values:\n%s", lossSection(t, summary))
	}
	if !strings.Contains(summary, "## Shard gaps"+of+"\n\nA gap is not downtime for clients") {
		t.Error("the summary does not say what a shard gap means")
	}
	if !strings.Contains(summary, "This set does not have `deploy`, 512 history shards, 10 history hosts; ") {
		t.Error("the summary does not name the sizes it lacks")
	}
}

// TestE4SetChecks checks the sets that are refused, and one that lacks configurations.
func TestE4SetChecks(t *testing.T) {
	const ringpop = "deploy/512-3/ringpop/"
	for _, tc := range []struct {
		name   string
		change func(files map[string]string)
		want   string
	}{
		{"two repetitions", func(f map[string]string) { drop(f, ringpop+"3/") }, "/deploy/512-3/ringpop: 2 repetitions, want 3"},
		{"no ringpop", func(f map[string]string) { drop(f, ringpop) }, "/deploy/512-3: no ringpop to compare with"},
		{"another run's files", func(f map[string]string) { f[ringpop+"2/run.json"] = f["deploy/512-3/tenure-k8s/2/run.json"] }, "/deploy/512-3/ringpop/2: run.json is of repetition 2 of deploy with tenure-k8s, 512 shards and 3 hosts"},
		{"no experiment", func(f map[string]string) { drop(f, "deploy/") }, ": no experiment"},
		{"no load", func(f map[string]string) { delete(f, ringpop+"1/load.csv") }, "/deploy/512-3/ringpop/1/load.csv: no such file or directory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := e4Files(t, e4.Deploy, 512, fourRuns())
			tc.change(files)
			dir := writeSet(t, e4Set, files)
			code, stderr, _ := runReport(t, dir)
			if want := dir + tc.want + "\n"; code != 1 || !strings.HasSuffix(stderr, want) {
				t.Errorf("exits %d with %q, want 1 with %q", code, stderr, want)
			}
		})
	}
	// The hosts of these runs give their shards up before they go, which is no crash.
	dir := writeSet(t, e4Set, e4Files(t, e4.Crash, 512, fourRuns()))
	if code, stderr, _ := runReport(t, dir); code != 1 || !strings.HasSuffix(stderr, ": pod c gave shards up before it was gone, so it did not crash\n") {
		t.Errorf("a crash with a handover: exits %d with %q", code, stderr)
	}
	runs := fourRuns()
	delete(runs, "tenure-gossip")
	summary := summarize(t, e4Set, e4Files(t, e4.Deploy, 4096, runs))
	if !strings.Contains(summary, "This set does not have `tenure-gossip` here.") {
		t.Error("the summary does not name the configuration it lacks")
	}
}

// drop removes the files whose path starts with prefix.
func drop(files map[string]string, prefix string) {
	maps.DeleteFunc(files, func(path, _ string) bool { return strings.HasPrefix(path, prefix) })
}
