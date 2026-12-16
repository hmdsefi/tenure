// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package e4

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
)

// byTime returns the shard events in time order. Of two at one instant, a closed one comes first.
func (d *Data) byTime() []ShardEvent {
	events := slices.Clone(d.Shards)
	slices.SortStableFunc(events, func(a, b ShardEvent) int {
		if c := cmp.Compare(a.UnixNano, b.UnixNano); c != 0 || a.Acquired == b.Acquired {
			return c
		}
		if b.Acquired {
			return -1
		}
		return 1
	})
	return events
}

// alive reports whether the pod exists at t and is not being deleted.
func alive(p e3.Pod, t int64) bool {
	return p.Seen <= t && (p.Deleted == 0 || p.Deleted > t) && (p.Leaving == 0 || p.Leaving > t)
}

// gone returns when the pod named pod was deleted, or 0.
func (d *Data) gone(pod string) int64 {
	for _, p := range d.Pods {
		if p.Name == pod {
			return p.Deleted
		}
	}
	return 0
}

// ShardsPerHost returns how many shards each history host had taken and not given up right before
// the trigger, when the cluster had long been at rest. In a crash the trigger is the very instant
// at which the killed host was seen to go.
func (d *Data) ShardsPerHost() ([]int, error) {
	owner := make(map[int]string)
	for _, e := range d.byTime() {
		if e.UnixNano >= d.Trigger {
			break
		}
		if e.Acquired {
			owner[e.Shard] = e.Pod
		} else if owner[e.Shard] == e.Pod {
			delete(owner, e.Shard)
		}
	}
	if len(owner) != d.HistoryShards {
		return nil, fmt.Errorf("%d of %d shards had an owner at the trigger", len(owner), d.HistoryShards)
	}
	counts := make(map[string]int)
	for _, p := range d.Pods {
		if alive(p, d.Trigger-1) {
			counts[p.Name] = 0
		}
	}
	for shard, pod := range owner {
		if _, ok := counts[pod]; !ok {
			return nil, fmt.Errorf("shard %d was on pod %s at the trigger, which did not exist", shard, pod)
		}
		counts[pod]++
	}
	return slices.Sorted(maps.Values(counts)), nil
}

// Moves returns how often a shard went to another host from the trigger to the end.
func (d *Data) Moves() int {
	owner := make(map[int]string)
	n := 0
	for _, e := range d.byTime() {
		if !e.Acquired {
			continue
		}
		if e.UnixNano > d.Trigger && e.UnixNano <= d.End && owner[e.Shard] != e.Pod {
			n++
		}
		owner[e.Shard] = e.Pod
	}
	return n
}

// PodsReplaced returns the number of history hosts deleted or, when that is more, added from the
// trigger to the end.
func (d *Data) PodsReplaced() int {
	return (&e3.Data{Run: e3.Run{Trigger: d.Trigger, Pods: d.Pods}}).PodsReplaced()
}

// Gaps returns, for each time a host took a shard from the trigger to the end, how long no host
// had the shard before: from the owner's closed line, or the deletion of its pod when it was
// killed and wrote none. Temporal lets the old owner go on serving until the new one has taken the
// shard, so the closed line can come later; then there was no gap and it is 0. The times are those
// of two hosts, so each gap may be off by the clock error.
func (d *Data) Gaps() ([]time.Duration, error) {
	byShard := make(map[int][]ShardEvent)
	for _, e := range d.byTime() {
		if e.UnixNano <= d.End {
			byShard[e.Shard] = append(byShard[e.Shard], e)
		}
	}
	var gaps []time.Duration
	for _, shard := range slices.Sorted(maps.Keys(byShard)) {
		events := byShard[shard]
		last := -1 // the last acquired event so far
		for i, e := range events {
			if !e.Acquired {
				continue
			}
			if e.UnixNano > d.Trigger {
				if last < 0 {
					return nil, fmt.Errorf("shard %d: no owner before the trigger", shard)
				}
				gaps = append(gaps, max(0, time.Duration(e.UnixNano-d.givenUp(events[last:], e.UnixNano))))
			}
			last = i
		}
		if last >= 0 && d.givenUp(events[last:], d.End+1) <= d.End {
			return nil, fmt.Errorf("shard %d: no owner at the end", shard)
		}
	}
	return gaps, nil
}

// givenUp returns when the host that took a shard in the first of events gave it up, or otherwise.
func (d *Data) givenUp(events []ShardEvent, otherwise int64) int64 {
	pod := events[0].Pod
	for _, e := range events[1:] {
		if e.Pod == pod && !e.Acquired {
			return e.UnixNano
		}
	}
	if at := d.gone(pod); at > 0 {
		return at
	}
	return otherwise
}

// HandedOver returns the name of a history host that was deleted after the trigger and gave shards up
// first, or "". A host that crashed has written nothing about its end.
func (d *Data) HandedOver() string {
	for _, e := range d.Shards {
		if at := d.gone(e.Pod); !e.Acquired && e.UnixNano >= d.Trigger && at > 0 && at >= d.Trigger {
			return e.Pod
		}
	}
	return ""
}

// RingsAgree reports whether the pods have the same ring of the history service at t: each has
// refreshed it, and the last refreshes have one checksum and one number of members. Pods being
// deleted are not asked.
func RingsAgree(pods []e3.Pod, last map[string]RingEvent, t int64) bool {
	var first *RingEvent
	for _, p := range pods {
		if !alive(p, t) {
			continue
		}
		r, ok := last[p.Name]
		if !ok {
			return false
		}
		if first == nil {
			first = &r
		} else if r.Checksum != first.Checksum || r.Members != first.Members {
			return false
		}
	}
	return first != nil
}

// Convergence returns the time from the trigger to the end of the last disagreement on the ring
// of the history service among the history hosts, 0 when there was none after the trigger.
func (d *Data) Convergence() (time.Duration, error) {
	type change struct {
		at   int64
		ring *RingEvent // nil when a pod appeared or left
	}
	changes := []change{{at: d.Trigger}}
	for i := range d.Rings {
		if r := &d.Rings[i]; r.Service == HistoryService && r.UnixNano <= d.End {
			changes = append(changes, change{r.UnixNano, r})
		}
	}
	for _, p := range d.Pods {
		for _, at := range []int64{p.Seen, p.Leaving, p.Deleted} {
			if at > d.Trigger && at <= d.End {
				changes = append(changes, change{at: at})
			}
		}
	}
	slices.SortStableFunc(changes, func(a, b change) int { return cmp.Compare(a.at, b.at) })
	last := make(map[string]RingEvent)
	agreed, since := false, int64(0) // since when they have agreed
	for _, c := range changes {
		if c.ring != nil {
			last[c.ring.Pod] = *c.ring
		}
		switch now := RingsAgree(d.Pods, last, c.at); {
		case now && !agreed:
			agreed, since = true, c.at
		case !now:
			agreed = false
		}
	}
	if !agreed {
		return 0, errors.New("the history hosts had not agreed on a ring at the end")
	}
	hosts, members := 0, 0
	for _, p := range d.Pods {
		if alive(p, d.End) {
			hosts++
			members = last[p.Name].Members // the same on every host
		}
	}
	if members != hosts {
		return 0, fmt.Errorf("the ring had %d hosts at the end and the service %d pods", members, hosts)
	}
	return max(0, time.Duration(since-d.Trigger)), nil
}

// A LoadWindow is what the load saw in a window of time.
type LoadWindow struct {
	// Length is the length of the window.
	Length time.Duration
	// Started and Failed are the numbers of workflows the load generator started, and saw fail.
	Started, Failed int64
	// Unfinished is the number of the window's workflows that Temporal had not completed when the
	// observation was over, Slow the number that took longer than SlowWorkflow, and P99 the 99th
	// percentile of what they took, from the load generator's start to Temporal's close. A
	// workflow that had not completed counts with the time it had taken until then.
	Unfinished, Slow int
	P99              time.Duration
}

// SlowWorkflow is the time above which a workflow counts as slow. At rest, a workflow of the load
// takes a small part of it.
const SlowWorkflow = time.Second

// LoadBefore returns the window of length Before that ends at the trigger. Workflows still running
// at the trigger are left out: the change may already have held them up.
func (d *Data) LoadBefore() (LoadWindow, error) {
	return d.load(d.Trigger-int64(d.Before), d.Trigger, func(x Workflow) bool {
		return x.Start >= d.Trigger-int64(d.Before) && x.Start < d.Trigger && x.Close != 0 && x.Close <= d.Trigger
	})
}

// LoadDuring returns the window from the trigger to the end, with the workflows still running at
// the trigger.
func (d *Data) LoadDuring() (LoadWindow, error) {
	return d.load(d.Trigger, d.End, func(x Workflow) bool {
		return x.Start < d.End && (x.Start >= d.Trigger || x.Start >= d.Trigger-int64(d.Before) && (x.Close == 0 || x.Close > d.Trigger))
	})
}

// load returns what the load saw from one time to another, with the workflows in selects.
func (d *Data) load(from, to int64, in func(x Workflow) bool) (LoadWindow, error) {
	w := LoadWindow{Length: time.Duration(to - from)}
	start, ok1 := d.countAt(from)
	end, ok2 := d.countAt(to)
	if !ok1 || !ok2 {
		return w, fmt.Errorf("%s does not cover the %v before the change and the run", LoadFile, time.Duration(d.Before))
	}
	w.Started, w.Failed = end.Started-start.Started, end.Failed-start.Failed
	if w.Started == 0 {
		return w, errors.New("the load started no workflow in a window")
	}
	observed := d.Load[len(d.Load)-1].UnixNano
	var took []time.Duration
	started := int64(0)
	for _, x := range d.Workflows {
		if x.Start >= from && x.Start < to {
			started++
		}
		if !in(x) {
			continue
		}
		t := time.Duration(x.Close - x.Start)
		if x.Close == 0 {
			t = time.Duration(observed - x.Start)
		}
		if x.Status != "Completed" {
			w.Unfinished++
		}
		if t > SlowWorkflow {
			w.Slow++
		}
		took = append(took, t)
	}
	// The counts come every second, so the two may differ by what starts in two seconds, but not by
	// a hole in the log the starts are read from.
	if tolerance := w.Started/20 + int64(2*d.Rate) + 1; started < w.Started-tolerance || started > w.Started+tolerance {
		return w, fmt.Errorf("%s has %d workflows in a window in which the load generator counts %d", StartsFile, started, w.Started)
	}
	if len(took) == 0 {
		return w, errors.New("no workflow in a window")
	}
	slices.Sort(took)
	w.P99 = took[(len(took)*99+99)/100-1]
	return w, nil
}

// countAt returns the load generator's last counts at t, and false when it had not started by
// then or had ended before.
func (d *Data) countAt(t int64) (LoadCount, bool) {
	for i, c := range d.Load {
		if c.UnixNano > t {
			if i == 0 {
				return LoadCount{}, false
			}
			return d.Load[i-1], true
		}
	}
	return LoadCount{}, false
}
