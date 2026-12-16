// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
	"github.com/hmdsefi/tenure/bench/internal/e4"
)

// The measures of an E4 run, each better when smaller.
const (
	mostShards     = "shards of the fullest host"
	shardRatio     = "fullest host over the mean"
	movesReplaced  = "shard moves per host replaced"
	shardMoves     = "shard moves"
	shardGapMedian = "median shard gap"
	shardGapP99    = "99th-percentile shard gap"
	shardGapMax    = "longest shard gap"
	shardGapSum    = "shard gaps in shard-seconds"
	shardGapError  = "clock error of the gaps"
	ringConverged  = "convergence of the ring"
	errorsBefore   = "failed workflows before"
	errorsDuring   = "failed workflows during"
	errorShare     = "failed workflows per 1000 during"
	unfinished     = "workflows not completed during"
	slowBefore     = "workflows slower than 1 s before"
	slowDuring     = "workflows slower than 1 s during"
	windowDuring   = "length of the window during"
	p99Before      = "99th-percentile workflow latency before"
	p99During      = "99th-percentile workflow latency during"
	leaseWrites    = "Kubernetes API writes"
	leaseRate      = "Kubernetes API writes per second"
)

// e4Compared are the measures on which a configuration on tenure is compared with upstream
// Ringpop. The API writes are compared on their own: Ringpop makes none.
var e4Compared = []string{
	mostShards, shardRatio, shardMoves, movesReplaced, shardGapMedian, shardGapP99, shardGapMax, shardGapSum,
	ringConverged, errorsDuring, unfinished, slowDuring, p99During,
}

// e4Tables are the tables of each case, with their columns.
var e4Tables = []struct {
	title, intro string
	columns      []string
}{
	{"Balance and moves", "", []string{mostShards, shardRatio, shardMoves, movesReplaced}},
	{"Shard gaps", "A gap is not downtime for clients: a history host takes a shard within milliseconds when a request for it arrives, and otherwise at its next look at all shards, once a minute. " +
		"What waits through a gap is the shard's background work, such as timers. What clients saw is in the table \"Workflows\".",
		[]string{shardGapMedian, shardGapP99, shardGapMax, shardGapSum, shardGapError}},
	{"Convergence and API writes", "", []string{ringConverged, leaseWrites, leaseRate}},
	{"Workflows", "", []string{windowDuring, errorsBefore, errorsDuring, errorShare, unfinished, slowBefore, slowDuring, p99Before, p99During}},
}

// readE4 reads every repetition of one experiment, size and configuration and computes its
// measures. It returns nil when the set does not have it.
func readE4(dir string, want e4.Run) (*experiment, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(entries) != e4.Repetitions {
		return nil, fmt.Errorf("%s: %d repetitions, want %d", dir, len(entries), e4.Repetitions)
	}
	x := &experiment{name: want.Configuration, measures: make(map[string]*measured)}
	var first e4.Run
	for rep := 1; rep <= e4.Repetitions; rep++ {
		path := filepath.Join(dir, strconv.Itoa(rep))
		d, err := e4.Read(path)
		if err != nil {
			return nil, err
		}
		if d.Experiment != want.Experiment || d.Configuration != want.Configuration || d.HistoryShards != want.HistoryShards ||
			d.HistoryHosts != want.HistoryHosts || d.Repetition != rep {
			return nil, fmt.Errorf("%s: %s is of repetition %d of %s with %s, %d shards and %d hosts",
				path, e3.RunFile, d.Repetition, d.Experiment, d.Configuration, d.HistoryShards, d.HistoryHosts)
		}
		if rep == 1 {
			first = d.Run
		} else if d.Rate != first.Rate || d.Before != first.Before {
			return nil, fmt.Errorf("%s: %s has another load than repetition 1", path, e3.RunFile)
		}
		if err := x.measureE4(d); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	return x, nil
}

// measureE4 adds the measures of one repetition.
func (x *experiment) measureE4(d *e4.Data) error {
	if pod := d.HandedOver(); pod != "" && d.Experiment == e4.Crash {
		return fmt.Errorf("pod %s gave shards up before it was gone, so it did not crash", pod)
	}
	perHost, err := d.ShardsPerHost()
	if err != nil {
		return err
	}
	most := float64(slices.Max(perHost))
	x.add(mostShards, formatCount, most)
	x.add(shardRatio, formatHundredth, most*float64(len(perHost))/float64(d.HistoryShards))
	x.add(shardMoves, formatCount, float64(d.Moves()))
	if n := d.PodsReplaced(); n > 0 {
		x.add(movesReplaced, formatTenth, float64(d.Moves())/float64(n))
	} else {
		return errors.New("no history host was replaced or added")
	}
	gaps, err := d.Gaps()
	if err != nil {
		return err
	}
	g := seconds(gaps)
	x.add(shardGapMedian, formatMillis, percentile(g, 50))
	x.add(shardGapP99, formatMillis, percentile(g, 99))
	x.add(shardGapMax, formatMillis, percentile(g, 100))
	x.add(shardGapSum, formatHundredth, sum(g))
	x.add(shardGapError, formatMillis, e3.ClockError(d.Clocks).Seconds())
	c, err := d.Convergence()
	if err != nil {
		return err
	}
	x.add(ringConverged, formatMillis, c.Seconds())
	before, err := d.LoadBefore()
	if err != nil {
		return err
	}
	during, err := d.LoadDuring()
	if err != nil {
		return err
	}
	x.add(windowDuring, formatMillis, during.Length.Seconds())
	x.add(errorsBefore, formatCount, float64(before.Failed))
	x.add(errorsDuring, formatCount, float64(during.Failed))
	x.add(errorShare, formatHundredth, 1000*float64(during.Failed)/float64(during.Started))
	x.add(unfinished, formatCount, float64(during.Unfinished))
	x.add(slowBefore, formatCount, float64(before.Slow))
	x.add(slowDuring, formatCount, float64(during.Slow))
	x.add(p99Before, formatMillis, before.P99.Seconds())
	x.add(p99During, formatMillis, during.P99.Seconds())
	if usesLeases(d.Configuration) {
		n, from, to, err := e3.ServerWrites(d.APIServer)
		if err != nil {
			return err
		}
		x.add(leaseWrites, formatTenth, n)
		x.add(leaseRate, formatHundredth, n/time.Duration(to-from).Seconds())
	}
	return nil
}

// usesLeases reports whether the members of a configuration write to the Kubernetes API.
func usesLeases(configuration string) bool {
	return configuration == e4.TenureK8s || configuration == e4.TenureK8sRingcompat
}

// summarizeE4 compares the configurations on tenure with upstream Ringpop.
func summarizeE4(set *resultSet) (*summary, error) {
	s := new(summary)
	var absent []string
	for _, name := range e4.Experiments {
		for _, shards := range e4.HistoryShards {
			for _, hosts := range e4.HistoryHosts {
				size := fmt.Sprintf("%d-%d", shards, hosts)
				title := fmt.Sprintf("`%s`, %d history shards, %d history hosts", name, shards, hosts)
				byName := make(map[string]*experiment)
				var found []*experiment
				var lacking []string
				for _, c := range e4.Configurations {
					x, err := readE4(filepath.Join(set.dir, name, size, c),
						e4.Run{Experiment: name, Configuration: c, HistoryShards: shards, HistoryHosts: hosts})
					if err != nil {
						return nil, err
					}
					if x == nil {
						lacking = append(lacking, "`"+c+"`")
						continue
					}
					byName[c] = x
					found = append(found, x)
				}
				if len(found) == 0 {
					absent = append(absent, title)
					continue
				}
				if byName[e4.Ringpop] == nil {
					return nil, fmt.Errorf("%s: no %s to compare with", filepath.Join(set.dir, name, size), e4.Ringpop)
				}
				for i, t := range e4Tables {
					sec := section{title: t.title + ": " + title, intro: t.intro, head: append([]string{"Configuration"}, t.columns...)}
					for _, x := range found {
						row := []string{"`" + x.name + "`"}
						for _, c := range t.columns {
							row = append(row, x.cell(c))
						}
						sec.rows = append(sec.rows, row)
					}
					if i == 0 && len(lacking) > 0 {
						sec.note = "This set does not have " + strings.Join(lacking, ", ") + " here."
					}
					s.sections = append(s.sections, sec)
				}
				for _, c := range e4.Configurations[1:] {
					if byName[c] != nil {
						s.losses = append(s.losses, e4Losses(title, byName[c], byName[e4.Ringpop])...)
					}
				}
			}
		}
	}
	if len(s.sections) == 0 {
		return nil, fmt.Errorf("%s: no experiment", set.dir)
	}
	if len(absent) > 0 {
		s.sections = append(s.sections, section{title: "Not measured", intro: "This set does not have " + strings.Join(absent, "; ") + "."})
	}
	s.method = []string{
		fmt.Sprintf("Each experiment ran %d times on each configuration, each time on a new Temporal cluster with its own PostgreSQL. A value is the median over the repetitions, with the smallest and the largest in parentheses. "+
			"The configurations differ in the server's membership settings, and `ringpop` is upstream Temporal at the revision the fork is based on.", e4.Repetitions),
		"Balance is the number of shards per history host before the change. A shard gap is the time no host had a shard that moved: from the old owner giving it up, or the deletion of its killed pod, to the new owner taking it; it is 0 when the old owner served until then. " +
			"The ring has converged when every history host has the same checksum and number of members for the history service. The times of two hosts may be off by the clock error.",
		"The load starts workflows at a constant rate. \"Before\" is the window of constant load that ended with the change, and \"during\" lasts from the change until the cluster had settled, but at least as long as \"before\". " +
			"A workflow's latency is from the moment the load generator set out to start it to its close in Temporal's visibility store, so it contains the time in which no host could take the request; a workflow that had not completed counts with the time it had waited. Failed workflows are those the load generator saw fail.",
		"Kubernetes API writes are the API server's count of writes to Leases during the run, minus those of the cluster's other clients, estimated from a window before the cluster was deployed. Ringpop and gossip make none.",
		fmt.Sprintf("A loss is a measure on which a configuration on tenure has a worse median than `ringpop`. With %d repetitions the Mann-Whitney U test cannot give p < 0.05 for any difference, so the p-values only show how the repetitions overlap.", e4.Repetitions),
	}
	return s, nil
}

// e4Losses returns the measures on which a configuration on tenure is worse than Ringpop, among
// them the writes to the Kubernetes API, which Ringpop does not need.
func e4Losses(title string, x, ringpop *experiment) []loss {
	out := worse("`"+x.name+"`, "+title, "`"+ringpop.name+"`", e4Compared, x.measures, ringpop.measures)
	if m := x.measures[leaseWrites]; m != nil {
		out = append(out, loss{
			what: "`" + x.name + "`, " + title, measure: leaseWrites, tenure: m.format(m.median()),
			other: "none (`" + ringpop.name + "`)", by: "from 0",
		})
	}
	return out
}
