// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/hmdsefi/tenure/bench"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/core/ringcompat"
)

// namespace is the namespace of rank and the space name of balanced: Temporal's history service.
const namespace = "history"

// An input is a set of keys to place.
type input struct {
	name   string // "shards" or "corpus"
	keys   []string
	shards bool // keys are the shard keys "1" … "n"
}

func shardInput(n int) input {
	return input{name: "shards", keys: bench.ShardKeys(n), shards: true}
}

func corpusInput() input {
	return input{name: "corpus", keys: bench.KeyCorpus()}
}

// An assignFunc places the keys of one input on the members live, given as indices in a pool of
// members in ascending order, and returns the index in the pool of each key's member.
type assignFunc func(live []int) []int

// A placement is one of the placements compared.
type placement struct {
	name string
	// bind returns the assignFunc of the placement for in over pool. The assignFunc is safe for
	// concurrent use.
	bind func(in input, pool []core.Member) assignFunc
	// inputs are what the placement places.
	inputs []input
}

// placements returns the placements in the order of their rows, which is their names' order.
func placements() []placement {
	corpus := corpusInput()
	keyed := []input{corpus, shardInput(512), shardInput(4096)}
	return []placement{
		{"balanced", bindBalanced, []input{shardInput(64), shardInput(512), shardInput(1024), shardInput(4096)}},
		{"hashring", bindRing(func(ms []core.Member) lookuper {
			addrs := make([]string, len(ms))
			for i, m := range ms {
				addrs[i] = m.Addr
			}
			return bench.NewRefRing(ringcompat.DefaultReplicaPoints, addrs)
		}), keyed},
		{"rank", bindRank, keyed},
		{"ringcompat", bindRing(func(ms []core.Member) lookuper {
			return ringcompat.New(ringcompat.DefaultReplicaPoints, ms)
		}), keyed},
	}
}

// bindBalanced places the shards of in with core.Balanced.
func bindBalanced(in input, pool []core.Member) assignFunc {
	return func(live []int) []int {
		keys := make([]string, len(live))
		for i, m := range live {
			keys[i] = pool[m].ID
		}
		a := core.Balanced(namespace, len(in.keys), keys)
		for s, k := range a {
			a[s] = live[k]
		}
		return a
	}
}

// bindRank places the keys of in as core.Rank's first choice does: the member with the highest
// core.Score, and of equal scores the lowest ID. It computes the scores of every key and member of
// the pool once, which makes thousands of member lists affordable; the tests compare it with
// core.Rank.
func bindRank(in input, pool []core.Member) assignFunc {
	p := len(pool)
	scores := make([]uint64, len(in.keys)*p)
	parallel(len(in.keys), func(k int) {
		row := scores[k*p : (k+1)*p]
		for m := range row {
			row[m] = core.Score(namespace, in.keys[k], pool[m].ID)
		}
	})
	return func(live []int) []int {
		a := make([]int, len(in.keys))
		for k := range a {
			row := scores[k*p : (k+1)*p]
			best := live[0]
			for _, m := range live[1:] {
				if row[m] > row[best] || row[m] == row[best] && pool[m].ID < pool[best].ID {
					best = m
				}
			}
			a[k] = best
		}
		return a
	}
}

// lookuper is the method both rings place a key with.
type lookuper interface {
	Lookup(key string) (string, bool)
}

// bindRing places the keys of in on the ring that build returns for the live members.
func bindRing(build func(ms []core.Member) lookuper) func(input, []core.Member) assignFunc {
	return func(in input, pool []core.Member) assignFunc {
		index := make(map[string]int, len(pool))
		for i, m := range pool {
			index[m.Addr] = i
		}
		return func(live []int) []int {
			ms := make([]core.Member, len(live))
			for i, m := range live {
				ms[i] = pool[m]
			}
			ring := build(ms)
			a := make([]int, len(in.keys))
			for k, key := range in.keys {
				addr, ok := ring.Lookup(key)
				if !ok {
					panic("placement: a ring with members has no member for key " + key)
				}
				a[k] = index[addr]
			}
			return a
		}
	}
}

// parallel calls f(0) … f(n-1) on GOMAXPROCS goroutines and returns when all have returned.
func parallel(n int, f func(i int)) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(n, runtime.GOMAXPROCS(0)) {
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				f(i)
			}
		})
	}
	wg.Wait()
}
