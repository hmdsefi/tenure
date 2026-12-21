// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
)

// e3Pairs are the experiments compared: a variant of tenure and the variant next to it. The
// first is the one tenure recommends for Deployments, a slot per replica.
var e3Pairs = []struct{ variant, base string }{
	{e3.DeploySlots, e3.DeployIDs},
	{e3.DeploySlots, e3.DeployStatefulSet},
	{e3.CrashSlots, e3.CrashIDs},
}

// A measured is one measure of an experiment: a value per repetition.
type measured struct {
	name   string
	format func(v float64) string
	values []float64
}

func (m *measured) median() float64 { return percentile(m.values, 50) }

// String returns the median over the repetitions, with the smallest and the largest value.
func (m *measured) String() string {
	lo, hi := m.format(slices.Min(m.values)), m.format(slices.Max(m.values))
	if lo == hi {
		return lo
	}
	return fmt.Sprintf("%s (%s to %s)", m.format(m.median()), lo, hi)
}

// percentile returns the p-th percentile of values: the middle of the two middle values for an
// even-sized median, and otherwise the smallest value that at least p percent do not exceed.
func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	v := slices.Sorted(slices.Values(values))
	if n := len(v); p == 50 && n%2 == 0 {
		return (v[n/2-1] + v[n/2]) / 2
	}
	return v[max(0, int(math.Ceil(p/100*float64(len(v))))-1)]
}

func formatCount(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }
func formatTenth(v float64) string { return strconv.FormatFloat(v, 'f', 1, 64) }
func formatHundredth(v float64) string {
	return strconv.FormatFloat(v, 'f', 2, 64)
}

// formatMillis formats seconds as whole milliseconds, or as seconds from 10 s up.
func formatMillis(v float64) string {
	if v >= 10 {
		return strconv.FormatFloat(v, 'f', 1, 64) + " s"
	}
	return strconv.FormatFloat(v*1000, 'f', 0, 64) + " ms"
}

func seconds(ds []time.Duration) []float64 {
	out := make([]float64, len(ds))
	for i, d := range ds {
		out[i] = d.Seconds()
	}
	return out
}

func sum(values []float64) float64 {
	s := 0.0
	for _, v := range values {
		s += v
	}
	return s
}

// The measures of a run, in the order of the tables. The compared ones are better when smaller.
const (
	probesMedian = "unavailability of the median shard (probes)"
	probesP99    = "unavailability of the 99th-percentile shard (probes)"
	probesMax    = "unavailability of the worst shard (probes)"
	probesSum    = "unavailable shard-seconds (probes)"
	gapMedian    = "median ownership gap (events)"
	gapP99       = "99th-percentile ownership gap (events)"
	gapMax       = "longest ownership gap (events)"
	gapSum       = "ownership gaps in shard-seconds (events)"
	gapError     = "clock error of the gaps"
	convergence  = "convergence"
	moves        = "shard moves"
	replaced     = "pods replaced"
	movesPerPod  = "shard moves per pod replaced"
	writes       = "API writes"
	expected     = "API writes expected"
	perMember    = "API writes per member per RetryPeriod"
	extraWrites  = "API writes beyond session renewals"
	memberTime   = "member-seconds covered"
	serverWrites = "Lease writes, API server"
	podWrites    = "Lease writes, pods"
)

// e3Compared are the measures variants are compared on. The 99th percentiles are not among them,
// because with up to 100 shards they are the worst shard's, nor are the API writes as a whole,
// because they grow with the length of a run.
var e3Compared = []string{
	probesMedian, probesMax, probesSum, gapMedian, gapMax, gapSum, convergence, moves, movesPerPod, extraWrites,
}

// An experiment holds the measures of one experiment over its repetitions.
type experiment struct {
	name     string
	run      e3.Run // the first repetition
	measures map[string]*measured
}

func (x *experiment) add(name string, format func(float64) string, v float64) {
	if x.measures[name] == nil {
		x.measures[name] = &measured{name: name, format: format}
	}
	x.measures[name].values = append(x.measures[name].values, v)
}

// cell returns a measure for a table, or a dash when the experiment does not have it.
func (x *experiment) cell(name string) string {
	if m := x.measures[name]; m != nil {
		return m.String()
	}
	return "–"
}

// readExperiment reads every repetition of an experiment and computes its measures. It returns
// nil when the set does not have the experiment.
func readExperiment(set *resultSet, name string) (*experiment, error) {
	dir := filepath.Join(set.dir, name)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if missingFile(err, "", "") != err { // it does not exist
			return nil, nil
		}
		return nil, err
	}
	if len(entries) != e3.Repetitions {
		return nil, fmt.Errorf("%s: %d repetitions, want %d", dir, len(entries), e3.Repetitions)
	}
	x := &experiment{name: name, measures: make(map[string]*measured)}
	for rep := 1; rep <= e3.Repetitions; rep++ {
		path := filepath.Join(dir, strconv.Itoa(rep))
		d, err := e3.Read(path)
		if err != nil {
			return nil, err
		}
		if d.Experiment != name || d.Repetition != rep {
			return nil, fmt.Errorf("%s: %s is of repetition %d of %s", path, e3.RunFile, d.Repetition, d.Experiment)
		}
		if rep == 1 {
			x.run = d.Run
		} else if d.Shards != x.run.Shards || d.Replicas != x.run.Replicas || d.Slots != x.run.Slots ||
			d.ProbeInterval != x.run.ProbeInterval || d.PollInterval != x.run.PollInterval || d.RetryPeriod != x.run.RetryPeriod {
			return nil, fmt.Errorf("%s: %s has other settings than repetition 1", path, e3.RunFile)
		}
		if err := x.measure(d); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	return x, nil
}

// measure adds the measures of one repetition.
func (x *experiment) measure(d *e3.Data) error {
	if pod := d.HandedOver(); pod != "" && (x.name == e3.CrashSlots || x.name == e3.CrashIDs) {
		return fmt.Errorf("pod %s handed its shards over, so it did not crash", pod)
	}
	down, err := d.Unavailability()
	if err != nil {
		return err
	}
	gaps, err := d.Gaps()
	if err != nil {
		return err
	}
	for _, t := range []struct {
		values           []float64
		median, p99, max string
		sum              string
	}{
		{seconds(down), probesMedian, probesP99, probesMax, probesSum},
		{seconds(gaps), gapMedian, gapP99, gapMax, gapSum},
	} {
		x.add(t.median, formatMillis, percentile(t.values, 50))
		x.add(t.p99, formatMillis, percentile(t.values, 99))
		x.add(t.max, formatMillis, percentile(t.values, 100))
		x.add(t.sum, formatHundredth, sum(t.values))
	}
	x.add(gapError, formatMillis, d.ClockError().Seconds())
	c, err := d.Convergence()
	if err != nil {
		return err
	}
	x.add(convergence, formatMillis, c.Seconds())
	x.add(moves, formatCount, float64(d.Moves()))
	if n := d.PodsReplaced(); n > 0 {
		x.add(replaced, formatCount, float64(n))
		x.add(movesPerPod, formatTenth, float64(d.Moves())/float64(n))
	}
	w, err := d.CountWrites()
	if err != nil {
		return err
	}
	x.add(writes, formatCount, float64(w.Measured))
	x.add(expected, formatCount, float64(w.Expected))
	x.add(perMember, formatHundredth, w.PerMember(time.Duration(d.RetryPeriod)))
	x.add(extraWrites, formatCount, math.Round(w.BeyondRenewals(time.Duration(d.RetryPeriod)))+0) // + 0: not "-0"
	x.add(memberTime, formatTenth, w.MemberTime.Seconds())
	server, pods, err := d.CrossCheck()
	if err != nil {
		return err
	}
	x.add(serverWrites, formatTenth, server)
	x.add(podWrites, formatTenth, pods)
	return nil
}

// summarizeE3 summarizes the Kubernetes runs.
func summarizeE3(set *resultSet) (*summary, error) {
	var found []*experiment
	var absent []string
	byName := make(map[string]*experiment)
	for _, name := range e3.Experiments {
		x, err := readExperiment(set, name)
		if err != nil {
			return nil, err
		}
		if x == nil {
			absent = append(absent, "`"+name+"`")
			continue
		}
		found = append(found, x)
		byName[name] = x
	}
	if len(found) == 0 {
		return nil, fmt.Errorf("%s: no experiment", set.dir)
	}
	run := found[0].run
	poll, probe, retry := time.Duration(run.PollInterval), time.Duration(run.ProbeInterval), time.Duration(run.RetryPeriod)

	s := new(summary)
	setup := section{title: "Experiments", head: []string{"Experiment", "Replicas", "Slots", "Shards", "Repetitions"}}
	for _, x := range found {
		setup.rows = append(setup.rows, []string{
			"`" + x.name + "`", strconv.Itoa(x.run.Replicas), strconv.Itoa(x.run.Slots), strconv.Itoa(x.run.Shards), strconv.Itoa(e3.Repetitions),
		})
	}
	if len(absent) > 0 {
		setup.note = "This set does not have " + strings.Join(absent, ", ") + "."
	}
	s.sections = append(s.sections, setup)

	for _, t := range []struct {
		title, intro string
		columns      []string
	}{
		{"Unavailability seen by clients",
			fmt.Sprintf("How long each shard had no owner that answered a probe within three hops, from the change to the end of the run: its failed probes times the probe interval of %v, which is also the resolution.", probe),
			[]string{probesMedian, probesP99, probesMax, probesSum}},
		{"Ownership gaps",
			"How long each shard that moved had no owner, by the pods' own events: from the end of one ownership (`shard.releasing`, `shard.expired`, `shard.lost`, or the deletion of a killed pod) to the next `shard.acquired`. Both times come from the clocks of the pods' nodes, so a gap may be off by the clock error.",
			[]string{gapMedian, gapP99, gapMax, gapSum, gapError}},
		{"Convergence",
			fmt.Sprintf("From the change until every pod agreed for good on one owner, holder and term per shard and routed to it, polled every %v. For a rolling update this includes the time Kubernetes takes to replace the pods.", poll),
			[]string{convergence}},
		{"Shard moves",
			"How often a shard got a new owner, and the pods the change replaced, added or removed.",
			[]string{moves, replaced, movesPerPod}},
		{"Kubernetes API writes",
			fmt.Sprintf("The writing requests the pods sent over the run, next to what the design says they need: one write per member per RetryPeriod (%v) for its session, plus two per move.", retry),
			[]string{memberTime, writes, expected, perMember, extraWrites}},
		{"API server cross-check",
			"The API server's own count of writes to Leases over the run, minus those of the cluster's other clients, estimated from a window without benchsvc pods, next to the pods' count over the same time.",
			[]string{serverWrites, podWrites}},
	} {
		sec := section{title: t.title, intro: t.intro, head: append([]string{"Experiment"}, t.columns...)}
		for _, x := range found {
			row := []string{"`" + x.name + "`"}
			for _, c := range t.columns {
				row = append(row, x.cell(c))
			}
			sec.rows = append(sec.rows, row)
		}
		s.sections = append(s.sections, sec)
	}

	for _, p := range e3Pairs {
		v, b := byName[p.variant], byName[p.base]
		if v == nil || b == nil {
			continue
		}
		s.losses = append(s.losses, worse("`"+p.variant+"`", "`"+p.base+"`", e3Compared, v.measures, b.measures)...)
	}
	s.method = []string{
		fmt.Sprintf("Each experiment ran %d times, each time with a new group in a new namespace that had converged before the change. "+
			"A value is the median over the repetitions, with the smallest and the largest in parentheses.", e3.Repetitions),
		"E3 compares variants of tenure with each other: a slot per replica, which tenure recommends for Deployments, against placing shards on pod names in a Deployment and in a StatefulSet. " +
			"A loss is a measure on which the variant with slots has the worse median; its p-value is that of the Mann-Whitney U test over the repetitions.",
		"The probes, the polls and the time of the change share one node's clock.",
	}
	return s, nil
}

// worse returns a loss for each of the named measures, of which smaller values are better, whose
// median is larger in variant than in base.
func worse(variant, base string, names []string, v, b map[string]*measured) []loss {
	var out []loss
	for _, name := range names {
		vm, bm := v[name], b[name]
		if vm == nil || bm == nil || vm.median() <= bm.median() {
			continue
		}
		p := compare(newSample(bm.values), newSample(vm.values)).test.P
		out = append(out, loss{
			what: variant, measure: name, tenure: vm.format(vm.median()),
			other: bm.format(bm.median()) + " (" + base + ")",
			by:    fmt.Sprintf("%s (p=%.3f)", relative(bm.median(), vm.median()), p),
		})
	}
	return out
}
