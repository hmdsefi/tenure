// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/hmdsefi/tenure/bench"
	"github.com/hmdsefi/tenure/core"
)

var (
	memberCounts = []int{3, 10, 50, 200}
	churnMembers = []int{10, 50}
)

const (
	churnShards = 4096
	churnSteps  = 100
)

// epoch is the wall-clock time at which the members of the slot views are judged.
var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

var (
	balanceHeader = []string{"placement", "members", "input", "keys", "min", "max", "mean", "stddev", "max_over_mean", "counts"}
	movesHeader   = []string{"placement", "members", "input", "keys", "change", "events", "moves_mean", "moves_max", "minimal_mean", "excess_mean", "excess_max"}
	churnHeader   = []string{"placement", "members", "step", "change", "member", "live", "moves", "minimal"}
)

// writeCSV writes rows to w.
func writeCSV(w io.Writer, rows [][]string) error {
	return csv.NewWriter(w).WriteAll(rows)
}

// upTo returns 0 … n-1.
func upTo(n int) []int {
	s := make([]int, n)
	for i := range s {
		s[i] = i
	}
	return s
}

func dec2(v float64) string { return strconv.FormatFloat(v, 'f', 2, 64) }

// balanceRows returns balance.csv for the member counts ms.
func balanceRows(ms []int) [][]string {
	rows := [][]string{balanceHeader}
	for _, p := range placements() {
		for _, m := range ms {
			for _, in := range p.inputs {
				counts := make([]int, m)
				for _, owner := range p.bind(in, bench.Members(m))(upTo(m)) {
					counts[owner]++
				}
				rows = append(rows, append([]string{p.name, strconv.Itoa(m), in.name, strconv.Itoa(len(in.keys))}, spread(counts)...))
			}
		}
	}
	return rows
}

// spread returns balance.csv's statistics of the per-member counts.
func spread(counts []int) []string {
	sum := 0
	text := make([]string, len(counts))
	for i, c := range counts {
		sum += c
		text[i] = strconv.Itoa(c)
	}
	mean := float64(sum) / float64(len(counts))
	variance := 0.0
	for _, c := range counts {
		d := float64(c) - mean
		variance += float64(d * d) // the conversion forbids a fused multiply-add, which would make the sum depend on the platform
	}
	variance /= float64(len(counts))
	hi := slices.Max(counts)
	return []string{
		strconv.Itoa(slices.Min(counts)), strconv.Itoa(hi), dec2(mean), dec2(math.Sqrt(variance)),
		dec2(float64(hi) / mean), strings.Join(text, " "),
	}
}

// moved compares two assignments of the same keys around the join or leave of member who: it
// returns the keys whose member changed, and the fewest that can change: those who has in the
// assignment it is part of.
func moved(before, after []int, who int) (moves, minimal int) {
	for k := range before {
		if before[k] != after[k] {
			moves++
		}
		if before[k] == who || after[k] == who {
			minimal++
		}
	}
	return moves, minimal
}

// movesRows returns moves.csv for the member counts ms.
func movesRows(ms []int) [][]string {
	rows := [][]string{movesHeader}
	for _, p := range placements() {
		for _, m := range ms {
			for _, in := range p.inputs {
				assign := p.bind(in, bench.Members(2*m))
				base := assign(upTo(m))
				head := func(change string) []string {
					return []string{p.name, strconv.Itoa(m), in.name, strconv.Itoa(len(in.keys)), change, strconv.Itoa(m)}
				}
				rows = append(rows,
					append(head("join"), summarize(m, func(i int) (int, int) {
						return moved(base, assign(append(upTo(m), m+i)), m+i)
					})...),
					append(head("leave"), summarize(m, func(i int) (int, int) {
						return moved(base, assign(slices.Delete(upTo(m), i, i+1)), i)
					})...))
				if p.name == "balanced" {
					replace := slotReplacer(m, len(in.keys))
					rows = append(rows, append(head("slot-replace"), summarize(m, func(i int) (int, int) {
						return replace(i), 0
					})...))
				}
			}
		}
	}
	return rows
}

// summarize runs n events in parallel and returns moves.csv's statistics of the moves and minimal
// moves event returns.
func summarize(n int, event func(i int) (moves, minimal int)) []string {
	moves, minimal := make([]int, n), make([]int, n)
	parallel(n, func(i int) { moves[i], minimal[i] = event(i) })
	var sum, sumMin, maxExcess int
	for i := range n {
		sum += moves[i]
		sumMin += minimal[i]
		maxExcess = max(maxExcess, moves[i]-minimal[i])
	}
	mean := func(s int) string { return dec2(float64(s) / float64(n)) }
	return []string{mean(sum), strconv.Itoa(slices.Max(moves)), mean(sumMin), mean(sum - sumMin), strconv.Itoa(maxExcess)}
}

// slotReplacer places n shards on m slots held by members 0 … m-1 and returns a function that
// returns how many shards change their slot when the member of slot s is replaced by member m.
func slotReplacer(m, n int) func(s int) int {
	members := bench.Members(m + 1)
	keysOf := func(holders []core.Member) []string {
		v := core.View{Version: 1, Slots: m, SlotHolders: make([]string, m)}
		for s, h := range holders {
			h.Slot = s
			v.Members = append(v.Members, h)
			v.SlotHolders[s] = h.ID + "/1"
		}
		slices.SortFunc(v.Members, func(a, b core.Member) int { return strings.Compare(a.ID, b.ID) })
		if err := v.Validate(); err != nil {
			panic(fmt.Sprintf("placement: slot view: %v", err))
		}
		keys, _ := core.PlacementKeys(v, epoch, nil)
		return keys
	}
	before := keysOf(members[:m])
	placed := core.Balanced(namespace, n, before)
	return func(s int) int {
		holders := slices.Clone(members[:m])
		holders[s] = members[m]
		after := keysOf(holders)
		if slices.Equal(before, after) {
			return 0 // core.Balanced depends on nothing but the space, n and the keys
		}
		moves := 0
		for shard, k := range core.Balanced(namespace, n, after) {
			if after[k] != before[placed[shard]] {
				moves++
			}
		}
		return moves
	}
}

// A churnStep is a change of the member list: the join or leave of member, after which live are
// the members.
type churnStep struct {
	join   bool
	member int
	live   []int
}

// churnSequence returns the churn steps that start from members 0 … m-1. Each step adds the next
// member never seen before or removes one of the live members, with equal chance, except that it
// adds at m/2 members and removes at 2m, so that the group stays near its size.
func churnSequence(m int) []churnStep {
	rng := rand.New(rand.NewPCG(0x7465_6e75, 0x6368_7572)) //nolint:gosec // G404: a fixed sequence on purpose
	live, next := upTo(m), m
	steps := make([]churnStep, churnSteps)
	for i := range steps {
		join, victim := rng.IntN(2) == 0, rng.IntN(len(live))
		switch len(live) {
		case m / 2:
			join = true
		case 2 * m:
			join = false
		}
		live = slices.Clone(live)
		who := next
		if join {
			live = append(live, next)
			next++
		} else {
			who = live[victim]
			live = slices.Delete(live, victim, victim+1)
		}
		steps[i] = churnStep{join: join, member: who, live: live}
	}
	return steps
}

// churnRows returns churn.csv.
func churnRows() [][]string {
	rows := [][]string{churnHeader}
	in := shardInput(churnShards)
	for _, p := range placements() {
		for _, m := range churnMembers {
			steps := churnSequence(m)
			assign := p.bind(in, bench.Members(m+churnSteps))
			assignments := make([][]int, len(steps)+1)
			parallel(len(assignments), func(i int) {
				if i == 0 {
					assignments[0] = assign(upTo(m))
					return
				}
				assignments[i] = assign(steps[i-1].live)
			})
			for i, s := range steps {
				change := "leave"
				if s.join {
					change = "join"
				}
				moves, minimal := moved(assignments[i], assignments[i+1], s.member)
				rows = append(rows, []string{
					p.name, strconv.Itoa(m), strconv.Itoa(i + 1), change, bench.MemberAddr(s.member),
					strconv.Itoa(len(s.live)), strconv.Itoa(moves), strconv.Itoa(minimal),
				})
			}
		}
	}
	return rows
}
