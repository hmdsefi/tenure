// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package e3

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// Unavailability returns, for each probed shard in order, the time for which it had no owner that
// answered: the number of its failed probes from the trigger to the end times the probe interval.
func (d *Data) Unavailability() ([]time.Duration, error) {
	failed := make(map[int]int)
	for _, p := range d.Probes {
		if p.UnixNano < d.Trigger || p.UnixNano > d.End {
			continue
		}
		if !p.OK {
			failed[p.Shard]++
		} else {
			failed[p.Shard] += 0
		}
	}
	if len(failed) == 0 {
		return nil, errors.New("no probe between the trigger and the end")
	}
	var out []time.Duration
	for _, s := range slices.Sorted(maps.Keys(failed)) {
		out = append(out, time.Duration(failed[s])*time.Duration(d.ProbeInterval))
	}
	return out, nil
}

// acquisitions returns the shard.acquired events from the trigger to the end.
func (d *Data) acquisitions() []Event {
	var out []Event
	for _, e := range d.Events {
		if t := e.Time.UnixNano(); e.Kind == "shard.acquired" && t >= d.Trigger && t <= d.End {
			out = append(out, e)
		}
	}
	return out
}

// Moves returns the number of times a shard got a new owner from the trigger to the end.
func (d *Data) Moves() int { return len(d.acquisitions()) }

// PodsReplaced returns the number of pods deleted or, when that is more, added from the trigger to
// the end: the pods a rolling update replaced, or by which the group grew or shrank.
func (d *Data) PodsReplaced() int {
	added, deleted := 0, 0
	for _, p := range d.Pods {
		if p.Seen > d.Trigger {
			added++
		}
		if p.Deleted > d.Trigger {
			deleted++
		}
	}
	return max(added, deleted)
}

// Gaps returns the time each shard that moved had no owner, by the pods' events: from the end of
// one term to the shard.acquired event of the next. A term ends with the first of its
// shard.releasing, shard.expired and shard.lost events or, when the owner was killed and wrote
// none, with the deletion of its pod. The times are those of two pods, so each gap may be off by
// ClockError: a gap below 0 by no more than that counts as 0.
func (d *Data) Gaps() ([]time.Duration, error) {
	ended := make(map[int]map[uint64]int64) // shard → term → its end
	acquired := make(map[int][]Event)       // shard → acquisitions, by term
	for _, e := range d.Events {
		switch e.Kind {
		case "shard.releasing", "shard.expired", "shard.lost":
			if ended[e.Shard] == nil {
				ended[e.Shard] = make(map[uint64]int64)
			}
			if at, ok := ended[e.Shard][e.Term]; !ok || e.Time.UnixNano() < at {
				ended[e.Shard][e.Term] = e.Time.UnixNano()
			}
		case "shard.acquired":
			acquired[e.Shard] = append(acquired[e.Shard], e)
		}
	}
	var gaps []time.Duration
	for _, shard := range slices.Sorted(maps.Keys(acquired)) {
		as := acquired[shard]
		slices.SortFunc(as, func(a, b Event) int { return cmp.Compare(a.Term, b.Term) })
		for i, a := range as {
			t := a.Time.UnixNano()
			if t < d.Trigger || t > d.End {
				continue
			}
			if i == 0 {
				return nil, fmt.Errorf("shard %d: no event of the owner before term %d", shard, a.Term)
			}
			before := as[i-1]
			from, ok := ended[shard][before.Term]
			if !ok {
				if from, ok = d.deletion(before); !ok {
					return nil, fmt.Errorf("shard %d: term %d of %s has neither an event of its end nor a deleted pod", shard, before.Term, before.Pod)
				}
			}
			gap := time.Duration(t - from)
			if gap < -d.ClockError() {
				return nil, fmt.Errorf("shard %d: term %d began %v before term %d of %s had ended", shard, a.Term, -gap, before.Term, before.Pod)
			}
			gaps = append(gaps, max(0, gap))
		}
	}
	return gaps, nil
}

// deletion returns when the pod that acquired a shard in e was deleted: the first deletion of a pod
// of its name after e.
func (d *Data) deletion(e Event) (int64, bool) {
	var at int64
	for _, p := range d.Pods {
		if p.Name == e.Pod && p.Deleted > e.Time.UnixNano() && (at == 0 || p.Deleted < at) {
			at = p.Deleted
		}
	}
	return at, at != 0
}

// HandedOver returns the name of a pod that was deleted between the trigger and the end and drained
// first, or "". A pod that crashed has written nothing about its end.
func (d *Data) HandedOver() string {
	for _, p := range d.Pods {
		if p.Deleted < d.Trigger {
			continue
		}
		for _, e := range d.Events {
			if e.Pod == p.Name && e.Kind == "node.draining" && e.Time.UnixNano() >= d.Trigger {
				return p.Name
			}
		}
	}
	return ""
}

// ClockError returns how much the clocks of the pods' nodes can distort a time between events of
// two pods.
func (d *Data) ClockError() time.Duration { return ClockError(d.Clocks) }

// ClockError returns how much the difference of two nodes' clocks can distort a time between
// events of two pods: the spread of the measured offsets plus their uncertainty.
func ClockError(clocks []Clock) time.Duration {
	var lo, hi, rtt time.Duration // the node of collect itself has offset 0
	for _, c := range clocks {
		lo, hi = min(lo, time.Duration(c.Offset)), max(hi, time.Duration(c.Offset))
		rtt = max(rtt, time.Duration(c.RTT))
	}
	return hi - lo + rtt
}

// Convergence returns the time from the trigger to the end of the last disagreement: to the
// first poll at which the group had converged for good, or 0 when no poll after the trigger found
// a disagreement. It is late by up to PollInterval.
func (d *Data) Convergence() (time.Duration, error) {
	if len(d.Samples) == 0 {
		return 0, errors.New("no table")
	}
	if !slices.IsSortedFunc(d.Samples, func(a, b Sample) int { return cmp.Compare(a.UnixNano, b.UnixNano) }) {
		return 0, errors.New("the polls are not in order")
	}
	last := -1 // the last poll that found a disagreement
	for i, s := range d.Samples {
		if !Converged(s.Pods, d.Shards) {
			last = i
		}
	}
	if last == len(d.Samples)-1 {
		return 0, errors.New("the group had not converged at the last poll")
	}
	if last == -1 {
		return 0, nil
	}
	return max(0, time.Duration(d.Samples[last+1].UnixNano-d.Trigger)), nil
}

// WriteCount is how many requests that write the pods sent, and how many tenure's design says
// they need.
type WriteCount struct {
	// Measured is the number of writing requests of all pods.
	Measured int64
	// MemberTime is the time covered, summed over the pods. Pods count their requests in
	// intervals, so each pod is counted from its last count before the window to its first count
	// after it.
	MemberTime time.Duration
	// Expected is one write per member per RetryPeriod, for its session, plus two per move, one to
	// release the shard and one to acquire it.
	Expected int64
}

// PerMember returns the measured writes per member per RetryPeriod.
func (w WriteCount) PerMember(retry time.Duration) float64 {
	if w.MemberTime == 0 {
		return 0
	}
	return float64(w.Measured) * float64(retry) / float64(w.MemberTime)
}

// BeyondRenewals returns the measured writes without those that keep the members' sessions, one
// per member per RetryPeriod. Unlike the total it does not grow with the length of the window.
func (w WriteCount) BeyondRenewals(retry time.Duration) float64 {
	return float64(w.Measured) - float64(w.MemberTime)/float64(retry)
}

// CountWrites counts the writes from the trigger to the end.
func (d *Data) CountWrites() (WriteCount, error) {
	totals := d.writeTotals()
	var w WriteCount
	for _, counts := range totals {
		from := counts[0]
		to := counts[len(counts)-1]
		for _, c := range counts {
			if c.at <= d.Trigger {
				from = c
			}
			if c.at >= d.End {
				to = c
				break
			}
		}
		if from.at >= d.End || to.at <= d.Trigger {
			continue
		}
		w.Measured += to.n - from.n
		w.MemberTime += time.Duration(to.at - from.at)
	}
	if w.MemberTime == 0 {
		return w, errors.New("no count of requests between the trigger and the end")
	}
	retry := time.Duration(d.RetryPeriod)
	w.Expected = int64((w.MemberTime+retry/2)/retry) + 2*int64(d.Moves())
	return w, nil
}

// A total is the number of writes a pod had sent at one time.
type total struct{ at, n int64 }

// writeTotals returns the counts of writes of each pod in time order. A pod of a StatefulSet has
// the name of the one it replaces, so a count below the one before it starts another pod.
func (d *Data) writeTotals() [][]total {
	sums := make(map[string]map[int64]int64)
	for _, w := range d.Writes {
		if sums[w.Pod] == nil {
			sums[w.Pod] = make(map[int64]int64)
		}
		if w.Mutates() {
			sums[w.Pod][w.UnixNano] += w.Count
		} else {
			sums[w.Pod][w.UnixNano] += 0
		}
	}
	var out [][]total
	for _, pod := range slices.Sorted(maps.Keys(sums)) {
		var counts []total
		for _, at := range slices.Sorted(maps.Keys(sums[pod])) {
			n := sums[pod][at]
			if len(counts) > 0 && n < counts[len(counts)-1].n {
				out = append(out, counts)
				counts = nil
			}
			counts = append(counts, total{at, n})
		}
		out = append(out, counts)
	}
	return out
}

// interpolate returns the number of writes at time t, interpolated between the counts around it.
func interpolate(counts []total, t int64) float64 {
	if t <= counts[0].at {
		return float64(counts[0].n)
	}
	for i, c := range counts {
		if c.at >= t {
			prev := counts[i-1]
			return float64(prev.n) + float64(c.n-prev.n)*float64(t-prev.at)/float64(c.at-prev.at)
		}
	}
	return float64(counts[len(counts)-1].n)
}

// CrossCheck compares two counts of the writes to Leases over the run window of APIServerFile:
// server is ServerWrites, and pods is the pods' own count.
func (d *Data) CrossCheck() (server, pods float64, err error) {
	server, from, to, err := ServerWrites(d.APIServer)
	if err != nil {
		return 0, 0, err
	}
	for _, counts := range d.writeTotals() {
		pods += interpolate(counts, to) - d.atRest(counts, from)
	}
	return server, pods, nil
}

// atRest returns the number of writes at t, when the group was at rest: the last count before it
// plus the session renewals since. Interpolating would move part of the burst of writes with
// which a pod hands its shards over after t to the time before.
func (d *Data) atRest(counts []total, t int64) float64 {
	if t <= counts[0].at {
		return float64(counts[0].n)
	}
	last := counts[0]
	for _, c := range counts {
		if c.at > t {
			return min(float64(c.n), float64(last.n)+float64(t-last.at)/float64(d.RetryPeriod))
		}
		last = c
	}
	return float64(last.n)
}

// ServerWrites returns the API server's count of the writes to Leases in the run window, from one
// time to another, minus those of the cluster's other clients, which it takes from the idle window
// at the same rate.
func ServerWrites(counts []APICount) (writes float64, from, to int64, err error) {
	at := make(map[string]APICount)
	for _, c := range counts {
		at[c.Window+" "+c.Edge] = c
	}
	for _, k := range []string{"idle start", "idle end", "run start", "run end"} {
		if _, ok := at[k]; !ok {
			return 0, 0, 0, fmt.Errorf("%s: no %s", APIServerFile, k)
		}
	}
	from, to = at["run start"].UnixNano, at["run end"].UnixNano
	idle := at["idle end"].UnixNano - at["idle start"].UnixNano
	if idle <= 0 || to <= from {
		return 0, 0, 0, fmt.Errorf("%s: a window does not end after its start", APIServerFile)
	}
	for _, k := range []string{"idle", "run"} {
		// A count of 0 is a failed or forbidden request: every cluster has writes to Leases.
		if at[k+" start"].Count <= 0 || at[k+" end"].Count < at[k+" start"].Count {
			return 0, 0, 0, fmt.Errorf("%s: the %s window goes from %d to %d writes", APIServerFile, k, at[k+" start"].Count, at[k+" end"].Count)
		}
	}
	others := float64(at["idle end"].Count-at["idle start"].Count) * float64(to-from) / float64(idle)
	return float64(at["run end"].Count-at["run start"].Count) - others, from, to, nil
}
