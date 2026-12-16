// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Package e4 holds the raw files of environment E4, a Temporal cluster on each of four membership
// configurations: their formats, their readers and the measures computed from them. cmd/collect
// and bench/temporal/run.sh write the files and cmd/benchreport summarizes them.
//
// A result set has one directory per run,
// <experiment>/<history shards>-<history hosts>/<configuration>/<repetition>, with these files:
//
//   - run.json: a Run, what was run and when;
//   - temporal.jsonl.gz: a line {"pod": ..., "line": ...} per instrumentation line of a history
//     host, as the patches of bench/temporal write it;
//   - load.csv: the header LoadHeader and the load generator's counts of workflows, every second;
//   - starts.csv.gz: the header StartHeader and a line per workflow the load generator set out to
//     start, with the time on its own clock;
//   - workflows.csv.gz: the header WorkflowHeader and a line per workflow of the load, from
//     Temporal's visibility store, read at the time of load.csv's last line;
//   - apiserver.csv: the API server's count of writes to Leases, as in environment E3.
package e4

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/hmdsefi/tenure/bench/internal/e3"
)

// The names of a run's files that E3 does not have.
const (
	TemporalFile  = "temporal.jsonl.gz"
	LoadFile      = "load.csv"
	StartsFile    = "starts.csv.gz"
	WorkflowsFile = "workflows.csv.gz"
)

// The header lines of the CSV files.
const (
	LoadHeader     = "unix_nano,started,succeeded,failed"
	StartHeader    = "iteration,unix_nano"
	WorkflowHeader = "iteration,close_unix_nano,status"
)

// Repetitions is the number of times every experiment runs on every configuration.
const Repetitions = 3

// The experiments, each a change to the history service under a constant load of workflows.
const (
	Deploy  = "deploy"   // a rolling update
	Crash   = "crash"    // a history host is killed
	ScaleUp = "scale-up" // one more history host
)

// The configurations.
const (
	Ringpop             = "ringpop"               // upstream Temporal
	TenureK8s           = "tenure-k8s"            // the fork: Kubernetes Leases, rendezvous placement
	TenureGossip        = "tenure-gossip"         // the fork: gossip, rendezvous placement
	TenureK8sRingcompat = "tenure-k8s-ringcompat" // the fork: Kubernetes Leases, Ringpop's placement
)

// The experiments, configurations, history shard counts and history host counts in the order
// summaries list them.
var (
	Experiments    = []string{Deploy, Crash, ScaleUp}
	Configurations = []string{Ringpop, TenureK8s, TenureGossip, TenureK8sRingcompat}
	HistoryShards  = []int{512, 4096}
	HistoryHosts   = []int{3, 10}
)

// HistoryService is the name of Temporal's history service in "ring" lines.
const HistoryService = "history"

// A Run says what was run and when. Its times are nanoseconds since the Unix epoch on the clock
// of the node collect runs on.
type Run struct {
	Experiment    string `json:"experiment"`
	Configuration string `json:"configuration"`
	HistoryShards int    `json:"history_shards"`
	HistoryHosts  int    `json:"history_hosts"` // before the trigger
	Repetition    int    `json:"repetition"`
	// Rate is the number of workflows the load starts per second.
	Rate float64 `json:"rate"`
	// Before is how long before the trigger the load has run at least: the length of the window
	// that the window from Trigger to End is compared with, which is at least as long.
	Before  e3.Duration `json:"before"`
	Trigger int64       `json:"trigger_unix_nano"`
	End     int64       `json:"end_unix_nano"`
	// Pods are the pods of the history service.
	Pods   []e3.Pod   `json:"pods"`
	Clocks []e3.Clock `json:"clocks"`
}

// A ShardEvent says that a history host took or gave up a shard.
type ShardEvent struct {
	Pod      string
	Shard    int
	Acquired bool // false: closed
	UnixNano int64
}

// A RingEvent says that the resolver of a service refreshed its ring on a history host.
type RingEvent struct {
	Pod      string
	Service  string
	Members  int
	Checksum string
	UnixNano int64
}

// A LoadCount is the number of workflows the load generator had started, and how many of them
// had succeeded and failed, by UnixNano.
type LoadCount struct{ UnixNano, Started, Succeeded, Failed int64 }

// A Workflow is one workflow of the load. Start is when the load generator set out to start it.
// Temporal's own start time would hide an outage: the host of a shard sets it once it has the
// shard, however long the client has been trying by then. Close is when Temporal closed the
// workflow, 0 when it had not, or had never started it, by the end of the observation, and Status is
// its status then, "" for a workflow Temporal does not know.
type Workflow struct {
	Start, Close int64
	Status       string
}

// Data are the files of one run.
type Data struct {
	Run
	Shards    []ShardEvent
	Rings     []RingEvent
	Load      []LoadCount
	Workflows []Workflow
	APIServer []e3.APICount
}

// Read reads the run in dir. Its errors start with the path of the file they are about.
func Read(dir string) (*Data, error) {
	d := new(Data)
	if err := e3.ReadFile(dir, e3.RunFile, func(r io.Reader) error { return json.NewDecoder(r).Decode(&d.Run) }); err != nil {
		return nil, err
	}
	if d.Trigger <= 0 || d.End <= d.Trigger || d.HistoryShards <= 0 || d.Before <= 0 {
		return nil, fmt.Errorf("%s: incomplete: want a trigger before the end, history shards and the time before", filepath.Join(dir, e3.RunFile))
	}
	starts := make(map[int64]int) // iteration → its place in d.Workflows
	for _, f := range []struct {
		name string
		read func(io.Reader) error
	}{
		{TemporalFile, d.readTemporal},
		{LoadFile, d.readLoad},
		{StartsFile, func(r io.Reader) error { return d.readStarts(r, starts) }},
		{WorkflowsFile, func(r io.Reader) error { return d.readWorkflows(r, starts) }},
		{e3.APIServerFile, func(r io.Reader) (err error) {
			d.APIServer, err = e3.ReadAPICounts(r)
			return err
		}},
	} {
		if err := e3.ReadFile(dir, f.name, f.read); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// ParseLine reads an instrumentation line of pod. It returns a ShardEvent or a RingEvent, or nil
// for a line that is neither.
func ParseLine(pod string, line []byte) (any, error) {
	var l struct {
		Kind     string `json:"tenure_bench"`
		Shard    int    `json:"shard"`
		Event    string `json:"event"`
		Service  string `json:"service"`
		Members  int    `json:"members"`
		Checksum string `json:"checksum"`
		UnixNano int64  `json:"unix_nano"`
	}
	if err := json.Unmarshal(line, &l); err != nil {
		return nil, err
	}
	switch {
	case l.Kind == "shard" && (l.Event == "acquired" || l.Event == "closed") && l.Shard > 0 && l.UnixNano > 0:
		return ShardEvent{Pod: pod, Shard: l.Shard, Acquired: l.Event == "acquired", UnixNano: l.UnixNano}, nil
	case l.Kind == "ring" && l.Service != "" && l.Checksum != "" && l.UnixNano > 0:
		return RingEvent{Pod: pod, Service: l.Service, Members: l.Members, Checksum: l.Checksum, UnixNano: l.UnixNano}, nil
	case l.Kind != "":
		return nil, fmt.Errorf("an instrumentation line that is neither of a shard nor of a ring: %s", line)
	}
	return nil, nil
}

func (d *Data) readTemporal(r io.Reader) error {
	return e3.ReadLines(r, func(b []byte) error {
		var l struct {
			Pod  string          `json:"pod"`
			Line json.RawMessage `json:"line"`
		}
		if err := json.Unmarshal(b, &l); err != nil {
			return err
		}
		if l.Pod == "" {
			return errors.New("want a pod")
		}
		e, err := ParseLine(l.Pod, l.Line)
		switch e := e.(type) {
		case ShardEvent:
			d.Shards = append(d.Shards, e)
		case RingEvent:
			d.Rings = append(d.Rings, e)
		}
		return err
	})
}

func (d *Data) readLoad(r io.Reader) error {
	return e3.ReadCSV(r, LoadHeader, func(f []string) error {
		n, err := parseInts(f)
		if err != nil {
			return err
		}
		c := LoadCount{n[0], n[1], n[2], n[3]}
		if i := len(d.Load); i > 0 {
			if p := d.Load[i-1]; c.UnixNano <= p.UnixNano || c.Started < p.Started || c.Succeeded < p.Succeeded || c.Failed < p.Failed {
				return errors.New("a count goes down: the load generator has started again")
			}
		}
		d.Load = append(d.Load, c)
		return nil
	})
}

func (d *Data) readStarts(r io.Reader, starts map[int64]int) error {
	return e3.ReadCSV(r, StartHeader, func(f []string) error {
		n, err := parseInts(f)
		if err != nil {
			return err
		}
		if _, ok := starts[n[0]]; ok {
			return fmt.Errorf("iteration %d starts twice", n[0])
		}
		starts[n[0]] = len(d.Workflows)
		d.Workflows = append(d.Workflows, Workflow{Start: n[1]})
		return nil
	})
}

// readWorkflows adds what the visibility store says to the workflows readStarts has read. A
// workflow that started after the end of the observation is not among them.
func (d *Data) readWorkflows(r io.Reader, starts map[int64]int) error {
	return e3.ReadCSV(r, WorkflowHeader, func(f []string) error {
		n, err := parseInts(f[:2])
		if err != nil {
			return err
		}
		if i, ok := starts[n[0]]; ok {
			d.Workflows[i].Close, d.Workflows[i].Status = n[1], strings.Clone(f[2])
		}
		return nil
	})
}

func parseInts(fields []string) ([]int64, error) {
	out := make([]int64, len(fields))
	for i, f := range fields {
		n, err := strconv.ParseInt(f, 10, 64)
		if err != nil {
			return nil, err
		}
		out[i] = n
	}
	return out, nil
}
