// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package e4

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
)

const ms = int64(time.Millisecond)

// at returns a time ms milliseconds after the trigger of the tests' runs.
func at(after int64) int64 { return 1_000_000*ms + after*ms }

// rest returns a run of three shards on the hosts a, b and c, from the trigger to 10 s after it.
func rest() *Data {
	d := &Data{Run: Run{HistoryShards: 3, HistoryHosts: 3, Trigger: at(0), End: at(10_000), Before: e3.Duration(5 * time.Second)}}
	for i, p := range []string{"a", "b", "c"} {
		d.Pods = append(d.Pods, e3.Pod{Name: p, Seen: at(-60_000)})
		d.Shards = append(d.Shards, ShardEvent{p, i + 1, true, at(-50_000)})
		d.Rings = append(d.Rings, RingEvent{p, HistoryService, 3, "x", at(-50_000)})
	}
	return d
}

func (d *Data) shard(pod string, shard int, acquired bool, after int64) {
	d.Shards = append(d.Shards, ShardEvent{pod, shard, acquired, at(after)})
}

// TestParseLine checks the two kinds of instrumentation lines, with the keys Temporal's logger
// adds, and lines that are neither.
func TestParseLine(t *testing.T) {
	for _, tc := range []struct {
		line string
		want any
		err  bool
	}{
		{`{"level":"info","ts":"x","msg":"tenure_bench","tenure_bench":"shard","shard":7,"event":"acquired","host":"10.0.0.1:7234","unix_nano":12}`, ShardEvent{"p", 7, true, 12}, false},
		{`{"tenure_bench":"shard","shard":7,"event":"closed","host":"h","unix_nano":13}`, ShardEvent{"p", 7, false, 13}, false},
		{`{"tenure_bench":"ring","service":"history","members":3,"checksum":"00ff","unix_nano":14}`, RingEvent{"p", "history", 3, "00ff", 14}, false},
		{`{"level":"warn","msg":"something else"}`, nil, false},
		{`{"tenure_bench":"shard","shard":7,"event":"lost","unix_nano":13}`, nil, true},
		{`{"tenure_bench":"shard","event":"closed","unix_nano":13}`, nil, true},
		{`{"tenure_bench":"ring","service":"history","members":3,"unix_nano":14}`, nil, true},
		{`{"tenure_bench":"other"}`, nil, true},
		{`no JSON`, nil, true},
	} {
		got, err := ParseLine("p", []byte(tc.line))
		if got != tc.want || (err != nil) != tc.err {
			t.Errorf("ParseLine(%s) = %+v, %v, want %+v, error %v", tc.line, got, err, tc.want, tc.err)
		}
	}
}

// TestShardsPerHost checks the balance at the trigger: a shard that moved before it counts for its
// new host, one that moved after it does not, and a host without shards counts with 0.
func TestShardsPerHost(t *testing.T) {
	d := rest()
	d.shard("a", 2, true, -20_000) // b gives shard 2 up only after a has taken it
	d.shard("b", 2, false, -19_000)
	d.shard("c", 1, true, 1000)
	if got, err := d.ShardsPerHost(); err != nil || !slices.Equal(got, []int{0, 1, 2}) {
		t.Errorf("ShardsPerHost = %v, %v, want 0, 1 and 2", got, err)
	}
	d.Pods[0].Leaving, d.Pods[0].Deleted = at(0), at(5) // killed: the trigger is when it was seen to go
	d.shard("a", 2, false, 0)
	if got, err := d.ShardsPerHost(); err != nil || !slices.Equal(got, []int{0, 1, 2}) {
		t.Errorf("with a host killed at the trigger, ShardsPerHost = %v, %v, want 0, 1 and 2", got, err)
	}
	d.shard("c", 3, false, -1000)
	if _, err := d.ShardsPerHost(); err == nil || err.Error() != "2 of 3 shards had an owner at the trigger" {
		t.Errorf("a shard without an owner gives %v", err)
	}
}

// TestGapsAndMoves checks the gap of each way a shard changes hosts.
func TestGapsAndMoves(t *testing.T) {
	d := rest()
	d.shard("a", 1, false, 1000) // given up, then taken
	d.shard("b", 1, true, 1350)
	d.shard("a", 2, true, 2000) // taken, and given up only after
	d.shard("b", 2, false, 2100)
	d.Pods[2].Deleted = at(3000) // killed
	d.Pods = append(d.Pods, e3.Pod{Name: "d", Seen: at(3100)})
	d.shard("d", 3, true, 9000)
	d.shard("d", 3, true, 11_000) // after the end
	gaps, err := d.Gaps()
	if want := []time.Duration{350 * time.Millisecond, 0, 6 * time.Second}; err != nil || !slices.Equal(gaps, want) {
		t.Errorf("Gaps = %v, %v, want %v", gaps, err, want)
	}
	if n := d.Moves(); n != 3 {
		t.Errorf("Moves = %d, want 3", n)
	}
	if n := d.PodsReplaced(); n != 1 {
		t.Errorf("PodsReplaced = %d, want 1", n)
	}

	// A host that loses a shard and takes it again leaves a gap, but the shard has not moved.
	d = rest()
	d.shard("a", 1, false, 1000)
	d.shard("a", 1, true, 1200)
	if gaps, err := d.Gaps(); err != nil || !slices.Equal(gaps, []time.Duration{200 * time.Millisecond}) || d.Moves() != 0 {
		t.Errorf("a shard taken again: gaps %v, %v, %d moves, want 200 ms and none", gaps, err, d.Moves())
	}

	for name, change := range map[string]func(d *Data){
		"given up": func(d *Data) { d.shard("a", 1, false, 5000) },
		"killed":   func(d *Data) { d.Pods[0].Deleted = at(5000) },
	} {
		d := rest()
		change(d)
		if _, err := d.Gaps(); err == nil || err.Error() != "shard 1: no owner at the end" {
			t.Errorf("a shard whose host was %s for good gives %v", name, err)
		}
	}
}

// TestRingsAgree checks that the hosts must agree on both the checksum and the number of members.
func TestRingsAgree(t *testing.T) {
	pods := []e3.Pod{{Name: "a", Seen: 1}, {Name: "b", Seen: 1}}
	ring := func(members int, sum string) RingEvent {
		return RingEvent{Service: HistoryService, Members: members, Checksum: sum}
	}
	for _, tc := range []struct {
		a, b RingEvent
		want bool
	}{
		{ring(2, "x"), ring(2, "x"), true}, {ring(2, "x"), ring(2, "y"), false}, {ring(2, "x"), ring(3, "x"), false},
	} {
		if got := RingsAgree(pods, map[string]RingEvent{"a": tc.a, "b": tc.b}, 5); got != tc.want {
			t.Errorf("the rings %+v and %+v agree: %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
	if RingsAgree(nil, nil, 5) {
		t.Error("no host agrees on a ring")
	}
}

// TestRingConvergence checks the end of the last disagreement through a host's replacement.
func TestRingConvergence(t *testing.T) {
	d := rest()
	if v, err := d.Convergence(); err != nil || v != 0 {
		t.Errorf("a service at rest converges in %v, %v, want 0", v, err)
	}
	ring := func(pod string, after int64, members int, sum string) {
		d.Rings = append(d.Rings, RingEvent{pod, HistoryService, members, sum, at(after)})
	}
	d.Pods[2].Leaving, d.Pods[2].Deleted = at(1000), at(4000)
	d.Pods = append(d.Pods, e3.Pod{Name: "d", Seen: at(500)})
	ring("a", 1200, 4, "y")
	ring("b", 1300, 4, "y")
	ring("d", 1300, 4, "y") // all but the one leaving agree here, and disagree again after
	ring("a", 2000, 3, "z")
	ring("b", 2500, 3, "z")
	d.Rings = append(d.Rings, RingEvent{"a", "frontend", 1, "f", at(6000)})
	if _, err := d.Convergence(); err == nil || err.Error() != "the history hosts had not agreed on a ring at the end" {
		t.Errorf("a host with an old ring at the end gives %v", err)
	}
	ring("d", 3000, 3, "z")
	if v, err := d.Convergence(); err != nil || v != 3*time.Second {
		t.Errorf("Convergence = %v, %v, want 3 s", v, err)
	}
	ring("d", 10_001, 3, "late")
	if v, err := d.Convergence(); err != nil || v != 3*time.Second {
		t.Errorf("with a ring after the end, Convergence = %v, %v, want 3 s", v, err)
	}
	for _, p := range []string{"a", "b", "d"} { // all agree, on a ring that still has the old host
		ring(p, 8000, 4, "w")
	}
	if _, err := d.Convergence(); err == nil || !strings.Contains(err.Error(), "the ring had 4 hosts at the end and the service 3 pods") {
		t.Errorf("a ring with a host too many gives %v", err)
	}
}

// TestLoadWindows checks the counts and latencies of the windows before and during a change, with
// workflows that run across the trigger and workflows that never complete.
func TestLoadWindows(t *testing.T) {
	build := func() *Data {
		d := rest()
		d.Rate = 100
		for s := int64(-6); s <= 30; s++ { // 100 workflows a second, one of them failing from 2 s on
			d.Load = append(d.Load, LoadCount{at(s * 1000), (s + 6) * 100, (s + 6) * 99, max(0, s-1)})
		}
		for i := int64(-600); i < 1200; i++ { // every workflow takes 20 ms
			d.Workflows = append(d.Workflows, Workflow{at(i * 10), at(i*10 + 20), "Completed"})
		}
		return d
	}
	d := build()
	// Of the 500 workflows before, the last two are still running at the trigger; they count to
	// the window during.
	before, err := d.LoadBefore()
	if want := (LoadWindow{Length: 5 * time.Second, Started: 500, P99: 20 * time.Millisecond}); err != nil || before != want {
		t.Errorf("LoadBefore = %+v, %v, want %+v", before, err, want)
	}
	during, err := d.LoadDuring()
	if want := (LoadWindow{Length: 10 * time.Second, Started: 1000, Failed: 9, P99: 20 * time.Millisecond}); err != nil || during != want {
		t.Errorf("LoadDuring = %+v, %v, want %+v", during, err, want)
	}

	// An outage of 3 s from 1 s on: workflows that start in it close when it ends, one never
	// starts in Temporal, one fails and one is held up that started before the trigger.
	d = build()
	for i, x := range d.Workflows {
		if x.Start >= at(1000) && x.Start < at(4000) {
			d.Workflows[i].Close = at(4000)
		}
	}
	d.Workflows[800].Close, d.Workflows[800].Status = 0, "" // started at 2 s
	d.Workflows[801].Status = "Failed"
	d.Workflows[599].Close = at(4000) // started at -10 ms
	if during, err = d.LoadDuring(); err != nil {
		t.Fatal(err)
	}
	// 199 start more than 1 s before 4 s (1.00 to 2.99 s; the one at 3.00 s takes exactly 1 s),
	// one of which never completes, and one started before the trigger.
	if during.Unfinished != 2 || during.Slow != 201 {
		t.Errorf("an outage leaves %d workflows unfinished and %d slow, want 2 and 201", during.Unfinished, during.Slow)
	}
	// 1002 workflows: the 99th percentile is the 992nd; above it are the one that runs until 30 s,
	// the one from before and the nine that started first in the outage.
	if want := 2920 * time.Millisecond; during.P99 < want-20*time.Millisecond || during.P99 > want+20*time.Millisecond {
		t.Errorf("the 99th percentile in an outage is %v, want about %v", during.P99, want)
	}
	if again, err := d.LoadBefore(); err != nil || again.Slow != 0 || again.Unfinished != 0 {
		t.Errorf("an outage after the trigger changes the window before: %+v, %v", again, err)
	}

	for name, change := range map[string]func(d *Data){
		"a load that started late":    func(d *Data) { d.Load = d.Load[3:] },
		"a load that ended early":     func(d *Data) { d.Load = d.Load[:12] },
		"a hole in the log of starts": func(d *Data) { d.Workflows = slices.Delete(d.Workflows, 650, 1000) },
		"a load that stands still": func(d *Data) {
			for i := range d.Load {
				d.Load[i].Started = 7
			}
		},
		"a log that says more than true": func(d *Data) { d.Workflows = append(d.Workflows, d.Workflows...) },
	} {
		d := build()
		change(d)
		_, err1 := d.LoadBefore()
		_, err2 := d.LoadDuring()
		if err1 == nil && err2 == nil {
			t.Errorf("%s gives no error", name)
		}
	}
}

// TestReadLoad checks how the files of the load are read and joined, and that a load generator
// that started again is refused.
func TestReadLoad(t *testing.T) {
	d := new(Data)
	starts := make(map[int64]int)
	if err := d.readStarts(strings.NewReader(StartHeader+"\n1,100\n2,200\n3,300\n"), starts); err != nil {
		t.Fatal(err)
	}
	if err := d.readWorkflows(strings.NewReader(WorkflowHeader+"\n1,150,Completed\n3,0,Running\n9,950,Completed\n"), starts); err != nil {
		t.Fatal(err)
	}
	if want := []Workflow{{100, 150, "Completed"}, {200, 0, ""}, {300, 0, "Running"}}; !slices.Equal(d.Workflows, want) {
		t.Errorf("the workflows are %+v, want %+v", d.Workflows, want)
	}
	if err := d.readStarts(strings.NewReader(StartHeader+"\n3,400\n"), starts); err == nil {
		t.Error("an iteration that starts twice gives no error")
	}
	if err := d.readLoad(strings.NewReader(LoadHeader + "\n10,5,4,1\n20,5,5,1\n")); err != nil || len(d.Load) != 2 {
		t.Errorf("the load reads as %+v, %v", d.Load, err)
	}
	for _, line := range []string{"30,4,5,1", "30,5,4,1", "30,5,5,0", "20,6,5,1"} {
		if err := new(Data).readLoad(strings.NewReader(LoadHeader + "\n20,5,5,1\n" + line + "\n")); err == nil {
			t.Errorf("the counts 20,5,5,1 and then %s give no error", line)
		}
	}
}

// TestHandedOver checks that a host that gives a shard up before it is gone has not crashed.
func TestHandedOver(t *testing.T) {
	d := rest()
	d.Pods[2].Deleted = at(3000)
	d.shard("a", 1, false, 2000) // a move between hosts that stay
	d.shard("c", 3, false, -2000)
	if pod := d.HandedOver(); pod != "" {
		t.Errorf("host %s counts as having handed over", pod)
	}
	d.shard("c", 3, false, 10)
	if pod := d.HandedOver(); pod != "c" {
		t.Errorf("a host that gave a shard up before it was gone is reported as %q", pod)
	}
}
