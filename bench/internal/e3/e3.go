// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Package e3 holds the raw files of environment E3, benchsvc on Kubernetes: their formats, their
// readers, and the rule that says when a group has converged. cmd/benchsvc, cmd/prober and
// cmd/collect write the files and cmd/benchreport summarizes them.
//
// A result set has one directory <experiment>/<repetition> per run, repetitions counted from 1,
// with these files:
//
//   - run.json: a Run, what was run and when;
//   - probes.csv.gz: the header ProbeHeader and a line per probe, written by prober;
//   - events.jsonl.gz: a line {"pod": ..., "event": ...} per event of a benchsvc pod;
//   - writes.csv: the header WriteHeader and the cumulative request counts of each pod;
//   - tables.jsonl.gz: a Sample per line: the ownership tables of every pod at one poll, written
//     only for the first poll and for each poll that differs from the one before;
//   - apiserver.csv: the header APIServerHeader and the API server's own count of writes to
//     Leases at four instants;
//   - shards.csv: the shards prober probed, for the reader.
package e3

import (
	"bufio"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The names of a run's files.
const (
	RunFile       = "run.json"
	ProbesFile    = "probes.csv.gz"
	EventsFile    = "events.jsonl.gz"
	WritesFile    = "writes.csv"
	TablesFile    = "tables.jsonl.gz"
	APIServerFile = "apiserver.csv"
	ShardsFile    = "shards.csv"
)

// The header lines of the CSV files.
const (
	ProbeHeader     = "unix_nano,shard,ok,hops,pod"
	WriteHeader     = "unix_nano,pod,method,path,count"
	APIServerHeader = "unix_nano,window,edge,count"
)

// ProbeInterval is the time between two probes of one shard.
const ProbeInterval = 100 * time.Millisecond

// Repetitions is the number of times every experiment runs.
const Repetitions = 5

// The experiments. Each starts from a converged group on a new namespace.
const (
	Steady            = "steady"             // nothing happens
	DeploySlots       = "deploy-slots"       // a rolling update of a Deployment, one slot per replica
	DeployIDs         = "deploy-ids"         // the same without slots: shards are placed on pod names
	DeployStatefulSet = "deploy-statefulset" // a rolling update of a StatefulSet, without slots
	CrashSlots        = "crash-slots"        // a pod is killed without a grace period, with slots
	CrashIDs          = "crash-ids"          // the same without slots
	ScaleUp           = "scale-up"           // one more replica, without slots
	ScaleDown         = "scale-down"         // one replica fewer, without slots
)

// Experiments are the experiments in the order summaries list them.
var Experiments = []string{Steady, DeploySlots, DeployIDs, DeployStatefulSet, CrashSlots, CrashIDs, ScaleUp, ScaleDown}

// A Run says what was run and when. Its times are nanoseconds since the Unix epoch on the clock
// of the node that prober and collect share.
type Run struct {
	Experiment string `json:"experiment"`
	Repetition int    `json:"repetition"`
	Shards     int    `json:"shards"`
	Slots      int    `json:"slots"`
	// Replicas is the number of replicas before the trigger.
	Replicas int `json:"replicas"`
	// Trigger is when collect saw the change reach the API server, or, in an experiment without
	// one, when the observation began, and End when it stopped.
	Trigger int64 `json:"trigger_unix_nano"`
	End     int64 `json:"end_unix_nano"`
	// The intervals between two probes of one shard and between two polls of the tables, and the
	// RetryPeriod of the group's timing.
	ProbeInterval Duration `json:"probe_interval"`
	PollInterval  Duration `json:"poll_interval"`
	RetryPeriod   Duration `json:"retry_period"`
	// Polls is the number of polls of the tables, including those TablesFile leaves out.
	Polls int `json:"polls"`
	// Pods are the benchsvc pods seen, in the order they appeared.
	Pods []Pod `json:"pods"`
	// Clocks are the offsets of the nodes' clocks at the start and the end of the run.
	Clocks []Clock `json:"clocks"`
}

// A Pod is one benchsvc pod of a run. A StatefulSet's pods keep their names, so the UID tells a
// pod from its replacement.
type Pod struct {
	Name string `json:"name"`
	UID  string `json:"uid"`
	Node string `json:"node"`
	// Seen is when collect first saw the pod, Leaving when it first saw the pod being deleted,
	// and Deleted when it saw the pod object gone; the last two are 0 when that did not happen
	// before the end of the run. A pod killed without a grace period leaves no shard.releasing
	// event: its shards' gaps start at Deleted.
	Seen    int64 `json:"seen_unix_nano"`
	Leaving int64 `json:"leaving_unix_nano,omitempty"`
	Deleted int64 `json:"deleted_unix_nano,omitempty"`
}

// A Clock is the offset of a node's clock from the clock of the node collect runs on, measured
// through a benchsvc pod of the node: the pod's clock minus the middle of the request, from the
// request with the shortest round trip. The true offset is within RTT/2 of it.
type Clock struct {
	Node   string   `json:"node"`
	When   string   `json:"when"` // "start" or "end"
	Offset Duration `json:"offset"`
	RTT    Duration `json:"rtt"`
}

// A Duration is a time.Duration that JSON holds as text, such as "100ms".
type Duration time.Duration

// MarshalText returns the duration in time.Duration's format.
func (d Duration) MarshalText() ([]byte, error) { return []byte(time.Duration(d).String()), nil }

// UnmarshalText reads a duration in time.Duration's format.
func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(string(b))
	*d = Duration(v)
	return err
}

// A Probe is one probe of a shard: whether its owner answered within three hops.
type Probe struct {
	UnixNano int64
	Shard    int
	OK       bool
	Hops     int
	Pod      string // the pod that answered last, or was asked last
}

// An Event is an event of a benchsvc pod: the fields summaries need of the JSON object debughttp
// defines.
type Event struct {
	Pod   string
	Time  time.Time
	Kind  string
	Shard int // -1 when the event names none
	Term  uint64
}

// A Write is the number of requests of one kind a pod had sent by UnixNano, since it started.
type Write struct {
	UnixNano int64
	Pod      string
	Method   string
	Path     string
	Count    int64
}

// Mutates reports whether the requests change an object.
func (w Write) Mutates() bool {
	return slices.Contains([]string{"POST", "PUT", "PATCH", "DELETE"}, w.Method)
}

// An APICount is the API server's count of requests that write Leases, of every client of the
// cluster, at the start or the end (Edge) of a window: "idle", with no benchsvc pod, or "run".
type APICount struct {
	UnixNano     int64
	Window, Edge string
	Count        int64
}

// A Sample holds the ownership tables of the pods at one poll.
type Sample struct {
	UnixNano int64      `json:"unix_nano"`
	Pods     []PodTable `json:"pods"`
}

// A PodTable is one pod's ownership table, as far as convergence needs it.
type PodTable struct {
	Pod string `json:"pod"`
	// Leaving says that the pod is being deleted.
	Leaving bool `json:"leaving,omitempty"`
	// Rows has a row per shard, or nothing when the pod did not answer.
	Rows []Row `json:"rows,omitempty"`
}

// A Row is the part of a row of tenure.Table that convergence needs.
type Row struct {
	State  string `json:"s"`
	Holder string `json:"h"`
	Term   uint64 `json:"t"`
	Route  string `json:"r"`
}

// Converged reports whether the pods agree on one owner for every shard: exactly one pod's row
// is "owned", every pod that knows the shard's record names that owner's holder and term, and every
// pod routes the shard to the owner. A row without a holder and a term says that the pod does not
// know the record: a member learns of the writes made after it started, so a new pod knows nothing
// of the shards that have not moved since, and still routes them right. A pod that does not answer disagrees. A pod that is being deleted may lack an answer and
// is not asked where it routes or what it knows, but a shard it owns is owned.
func Converged(pods []PodTable, shards int) bool {
	owners := make([]*Row, shards)
	names := make([]string, shards)
	staying := 0
	for _, p := range pods {
		if len(p.Rows) != shards {
			if p.Leaving && len(p.Rows) == 0 {
				continue
			}
			return false
		}
		if !p.Leaving {
			staying++
		}
		for s := range p.Rows {
			if p.Rows[s].State != "owned" {
				continue
			}
			if owners[s] != nil {
				return false
			}
			owners[s], names[s] = &p.Rows[s], p.Pod
		}
	}
	for s, o := range owners {
		if o == nil {
			return false
		}
		for _, p := range pods {
			if p.Leaving {
				continue
			}
			r := p.Rows[s]
			known := r.Holder != "" || r.Term != 0
			if r.Route != names[s] || known && (r.Holder != o.Holder || r.Term != o.Term) {
				return false
			}
		}
	}
	return staying > 0
}

// Data are the files of one run.
type Data struct {
	Run
	Probes    []Probe
	Events    []Event
	Writes    []Write
	Samples   []Sample
	APIServer []APICount
}

// Read reads the run in dir. Its errors start with the path of the file they are about.
func Read(dir string) (*Data, error) {
	d := new(Data)
	if err := ReadFile(dir, RunFile, func(r io.Reader) error {
		return json.NewDecoder(r).Decode(&d.Run)
	}); err != nil {
		return nil, err
	}
	if d.Trigger <= 0 || d.End <= d.Trigger || d.Shards <= 0 || d.ProbeInterval <= 0 || d.PollInterval <= 0 || d.RetryPeriod <= 0 {
		return nil, fmt.Errorf("%s: incomplete: want a trigger before the end, shards and intervals", filepath.Join(dir, RunFile))
	}
	for _, f := range []struct {
		name string
		read func(io.Reader) error
	}{
		{ProbesFile, d.readProbes},
		{EventsFile, d.readEvents},
		{WritesFile, d.readWrites},
		{TablesFile, d.readSamples},
		{APIServerFile, d.readAPIServer},
	} {
		if err := ReadFile(dir, f.name, f.read); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// ReadFile calls read with the content of a file, decompressed when its name ends in ".gz".
func ReadFile(dir, name string, read func(io.Reader) error) error {
	path := filepath.Join(dir, name)
	f, err := os.Open(path) //nolint:gosec // G304: a file of the result set the user names
	if err != nil {
		return err // names the path
	}
	defer func() { _ = f.Close() }()
	var r io.Reader = bufio.NewReader(f)
	if strings.HasSuffix(name, ".gz") {
		if r, err = gzip.NewReader(r); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	if err := read(r); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// ReadCSV calls row for each line after the header, which must be header.
func ReadCSV(r io.Reader, header string, row func(f []string) error) error {
	c := csv.NewReader(r)
	c.ReuseRecord = true
	first, err := c.Read()
	if err != nil {
		return fmt.Errorf("no header: %w", err)
	}
	if got := strings.Join(first, ","); got != header {
		return fmt.Errorf("header %q, want %q", got, header)
	}
	for {
		f, err := c.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := row(f); err != nil {
			line, _ := c.FieldPos(0)
			return fmt.Errorf("line %d: %w", line, err)
		}
	}
}

// ReadLines calls line for each line of r.
func ReadLines(r io.Reader, line func(b []byte) error) error {
	s := bufio.NewScanner(r)
	s.Buffer(nil, 64<<20)
	for n := 1; s.Scan(); n++ {
		if err := line(s.Bytes()); err != nil {
			return fmt.Errorf("line %d: %w", n, err)
		}
	}
	return s.Err()
}

func parseInt(s string) (int64, error) { return strconv.ParseInt(s, 10, 64) }

func (d *Data) readProbes(r io.Reader) error {
	return ReadCSV(r, ProbeHeader, func(f []string) error {
		t, err1 := parseInt(f[0])
		shard, err2 := strconv.Atoi(f[1])
		ok, err3 := strconv.ParseBool(f[2])
		hops, err4 := strconv.Atoi(f[3])
		d.Probes = append(d.Probes, Probe{t, shard, ok, hops, strings.Clone(f[4])})
		return errors.Join(err1, err2, err3, err4)
	})
}

func (d *Data) readEvents(r io.Reader) error {
	return ReadLines(r, func(b []byte) error {
		var l struct {
			Pod   string `json:"pod"`
			Event struct {
				Time  time.Time `json:"time"`
				Kind  string    `json:"kind"`
				Shard *int      `json:"shard"`
				Term  uint64    `json:"term"`
			} `json:"event"`
		}
		if err := json.Unmarshal(b, &l); err != nil {
			return err
		}
		e := Event{Pod: l.Pod, Time: l.Event.Time, Kind: l.Event.Kind, Shard: -1, Term: l.Event.Term}
		if l.Event.Shard != nil {
			e.Shard = *l.Event.Shard
		}
		if e.Pod == "" || e.Kind == "" || e.Time.IsZero() {
			return errors.New("want a pod and an event with a time and a kind")
		}
		d.Events = append(d.Events, e)
		return nil
	})
}

func (d *Data) readWrites(r io.Reader) error {
	return ReadCSV(r, WriteHeader, func(f []string) error {
		t, err1 := parseInt(f[0])
		n, err2 := parseInt(f[4])
		d.Writes = append(d.Writes, Write{t, strings.Clone(f[1]), strings.Clone(f[2]), strings.Clone(f[3]), n})
		return errors.Join(err1, err2)
	})
}

func (d *Data) readSamples(r io.Reader) error {
	return ReadLines(r, func(b []byte) error {
		var s Sample
		err := json.Unmarshal(b, &s)
		d.Samples = append(d.Samples, s)
		return err
	})
}

func (d *Data) readAPIServer(r io.Reader) (err error) {
	d.APIServer, err = ReadAPICounts(r)
	return err
}

// ReadAPICounts reads the content of APIServerFile.
func ReadAPICounts(r io.Reader) (counts []APICount, err error) {
	err = ReadCSV(r, APIServerHeader, func(f []string) error {
		t, err1 := parseInt(f[0])
		n, err2 := parseInt(f[3])
		counts = append(counts, APICount{t, strings.Clone(f[1]), strings.Clone(f[2]), n})
		return errors.Join(err1, err2)
	})
	return counts, err
}
