// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	farm "github.com/dgryski/go-farm"
	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/core/ringcompat"
	"github.com/hmdsefi/tenure/memstore"
	"github.com/hmdsefi/tenure/static"
)

// The benchmarks of environment E1. Sub-benchmark names say what varies: M is the number of
// members; n is the number of shards in BenchmarkKeyShard, BenchmarkBalanced and
// BenchmarkHashringAssign, and the number of members asked for in BenchmarkRank and
// BenchmarkPlacementRank. Every benchmark of tenure with a counterpart in Temporal's hashring gets
// the same members and the same keys in the same order as that counterpart, so cmd/benchreport can
// put the two next to each other.

var (
	benchM      = []int{3, 10, 50, 200}     // member counts
	benchShards = []int{64, 512, 4096}      // shard counts
	benchRanks  = []int{1, 3}               // ranks asked for
	benchBytes  = []int{4, 12, 16, 64}      // input lengths, one per length class of Fingerprint32
	corpus      = sync.OnceValue(KeyCorpus) // the keys of the lookup benchmarks
)

const corpusMask = CorpusSize - 1

// The benchmarks store their last result here, so that the compiler cannot drop the calls.
var (
	sinkInt     int
	sinkUint    uint64
	sinkAny     any
	sinkString  string
	sinkMember  tenure.Member
	sinkMembers []tenure.Member
	sinkStrings []string
	sinkErr     error
)

func BenchmarkKeyShard(b *testing.B) {
	for _, n := range benchShards {
		b.Run("n="+strconv.Itoa(n), func(b *testing.B) {
			keys := corpus()
			b.ReportAllocs()
			b.ResetTimer()
			s := 0
			for i := range b.N {
				s += core.KeyShard(keys[i&corpusMask], n)
			}
			sinkInt = s
		})
	}
}

func BenchmarkScore(b *testing.B) {
	keys, id := corpus(), MemberAddr(0)
	b.ReportAllocs()
	b.ResetTimer()
	var s uint64
	for i := range b.N {
		s += core.Score("history", keys[i&corpusMask], id)
	}
	sinkUint = s
}

// BenchmarkRank measures core.Rank, rendezvous hashing with no state kept between calls.
func BenchmarkRank(b *testing.B) {
	for _, m := range benchM {
		for _, n := range benchRanks {
			b.Run(fmt.Sprintf("M=%d/n=%d", m, n), func(b *testing.B) {
				keys, ms := corpus(), Members(m)
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					sinkMembers = core.Rank("history", keys[i&corpusMask], ms, n)
				}
			})
		}
	}
}

// BenchmarkNewRendezvous measures building the placement a Resolver builds once per list of
// eligible members. Its counterpart is BenchmarkHashringNew.
func BenchmarkNewRendezvous(b *testing.B) {
	for _, m := range benchM {
		b.Run("M="+strconv.Itoa(m), func(b *testing.B) {
			ms := Members(m)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				sinkAny = core.NewRendezvous(ms)
			}
		})
	}
}

// BenchmarkPlacementRank measures Placement.Rank of tenure's two placements, each built once.
func BenchmarkPlacementRank(b *testing.B) {
	for _, pl := range []struct {
		name string
		make func(ms []core.Member) core.Placement
	}{
		{"rendezvous", core.NewRendezvous},
		{"ringcompat", func(ms []core.Member) core.Placement { return ringcompat.New(ringcompat.DefaultReplicaPoints, ms) }},
	} {
		for _, m := range benchM {
			for _, n := range benchRanks {
				b.Run(fmt.Sprintf("placement=%s/M=%d/n=%d", pl.name, m, n), func(b *testing.B) {
					keys, p := corpus(), pl.make(Members(m))
					b.ReportAllocs()
					b.ResetTimer()
					for i := range b.N {
						sinkMembers = p.Rank("history", keys[i&corpusMask], n)
					}
				})
			}
		}
	}
}

// newBenchResolver returns a Resolver over a static group of m members, once it has their view.
func newBenchResolver(b *testing.B, m int) *tenure.Resolver {
	b.Helper()
	group, err := static.New(Members(m))
	if err != nil {
		b.Fatal(err)
	}
	r, err := tenure.NewResolver(group, tenure.WithNamespace("history"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = r.Close() })
	waitFor(b, "the Resolver's first view", func() bool { return len(r.Members()) == m })
	return r
}

// waitFor polls ok until it is true, for at most 30 s.
func waitFor(tb testing.TB, what string, ok func() bool) {
	tb.Helper()
	for deadline := time.Now().Add(30 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			tb.Fatalf("timed out waiting for %s", what)
		}
	}
}

func BenchmarkResolverLookup(b *testing.B) {
	for _, m := range benchM {
		b.Run("M="+strconv.Itoa(m), func(b *testing.B) {
			keys, r := corpus(), newBenchResolver(b, m)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sinkMember, sinkErr = r.Lookup(keys[i&corpusMask])
			}
			b.StopTimer()
			if sinkErr != nil {
				b.Fatal(sinkErr)
			}
		})
	}
}

func BenchmarkResolverLookupN3(b *testing.B) {
	for _, m := range benchM {
		b.Run("M="+strconv.Itoa(m), func(b *testing.B) {
			keys, r := corpus(), newBenchResolver(b, m)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sinkMembers, sinkErr = r.LookupN(keys[i&corpusMask], 3)
			}
			b.StopTimer()
			if sinkErr != nil {
				b.Fatal(sinkErr)
			}
		})
	}
}

// benchNodeShards is the shard count of the node benchmarks' one space.
const benchNodeShards = 64

// startBenchNodes starts three nodes on one memstore and one shared static list and returns them
// once every shard is owned by the member that every node routes it to.
func startBenchNodes(b *testing.B) []*tenure.Node {
	b.Helper()
	const m = 3
	group, err := static.New(nil)
	if err != nil {
		b.Fatal(err)
	}
	store := memstore.New(nil)
	space := tenure.Space{
		Name:   "history",
		Shards: benchNodeShards,
		Run: func(ctx context.Context, _ *tenure.Shard) error {
			<-ctx.Done()
			return nil
		},
	}
	nodes := make([]*tenure.Node, m)
	for i, self := range Members(m) {
		n, err := tenure.Start(context.Background(), tenure.Config{
			Self:       self,
			Membership: group.Share(),
			Store:      store,
			Spaces:     []tenure.Space{space},
		})
		if err != nil {
			b.Fatal(err)
		}
		nodes[i] = n
		b.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := n.Close(ctx); err != nil {
				b.Error(err)
			}
		})
	}
	waitFor(b, "three converged nodes", func() bool { return nodesConverged(nodes) })
	return nodes
}

// nodesConverged reports whether each shard is owned on exactly one node and every node routes it
// there.
func nodesConverged(nodes []*tenure.Node) bool {
	owners := make([]string, benchNodeShards)
	tables := make([]tenure.Table, len(nodes))
	for i, n := range nodes {
		tables[i] = n.Table()
		for _, row := range tables[i].Spaces[0].Rows {
			if row.State != core.ShardStateOwned.String() {
				continue
			}
			if owners[row.Shard] != "" {
				return false
			}
			owners[row.Shard] = tables[i].Member.ID
		}
	}
	for _, t := range tables {
		for _, row := range t.Spaces[0].Rows {
			if owners[row.Shard] == "" || row.Route != owners[row.Shard] {
				return false
			}
		}
	}
	return true
}

// BenchmarkNodeRoute measures Node.Route on one of three converged nodes. Its counterpart is
// BenchmarkHashringLookup/M=3.
func BenchmarkNodeRoute(b *testing.B) {
	keys, n := corpus(), startBenchNodes(b)[0]
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		sinkMember, sinkErr = n.Route("history", keys[i&corpusMask])
	}
	b.StopTimer()
	if sinkErr != nil {
		b.Fatal(sinkErr)
	}
}

// BenchmarkShardCheck measures Shard.Check of an owned shard, the call a service makes before
// each write.
func BenchmarkShardCheck(b *testing.B) {
	n := startBenchNodes(b)[0]
	var shards []*tenure.Shard
	for _, k := range corpus() {
		if s, err := n.Local("history", k); err == nil {
			if shards = append(shards, s); len(shards) == 16 {
				break
			}
		}
	}
	if len(shards) != 16 {
		b.Fatalf("found %d owned shards, want 16", len(shards))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		sinkErr = shards[i&15].Check()
	}
	b.StopTimer()
	if sinkErr != nil {
		b.Fatal(sinkErr)
	}
}

// BenchmarkBalanced measures core.Balanced, the assignment of every shard of a space, which a
// member computes once per change of the placement keys. Its counterpart is
// BenchmarkHashringAssign.
func BenchmarkBalanced(b *testing.B) {
	for _, m := range benchM {
		for _, n := range benchShards {
			b.Run(fmt.Sprintf("M=%d/n=%d", m, n), func(b *testing.B) {
				addrs := Addrs(m)
				b.ReportAllocs()
				b.ResetTimer()
				s := 0
				for range b.N {
					s += core.Balanced("history", n, addrs)[0]
				}
				sinkInt = s
			})
		}
	}
}

// BenchmarkHashringAssign measures what Temporal's ring does for the job of core.Balanced: a new
// ring for a new member list and one lookup for each of n shards.
func BenchmarkHashringAssign(b *testing.B) {
	for _, m := range benchM {
		for _, n := range benchShards {
			b.Run(fmt.Sprintf("M=%d/n=%d", m, n), func(b *testing.B) {
				addrs, keys := Addrs(m), ShardKeys(n)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					r := NewRefRing(ringcompat.DefaultReplicaPoints, addrs)
					for _, k := range keys {
						sinkString, _ = r.Lookup(k)
					}
				}
			})
		}
	}
}

func BenchmarkRingcompatNew(b *testing.B) {
	for _, m := range benchM {
		b.Run("M="+strconv.Itoa(m), func(b *testing.B) {
			ms := Members(m)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				sinkAny = ringcompat.New(ringcompat.DefaultReplicaPoints, ms)
			}
		})
	}
}

func BenchmarkHashringNew(b *testing.B) {
	for _, m := range benchM {
		b.Run("M="+strconv.Itoa(m), func(b *testing.B) {
			addrs := Addrs(m)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				sinkAny = NewRefRing(ringcompat.DefaultReplicaPoints, addrs)
			}
		})
	}
}

// benchLookup measures r.Lookup of corpus keys for each member count.
func benchLookup(b *testing.B, ring func(m int) lookupRing) {
	for _, m := range benchM {
		b.Run("M="+strconv.Itoa(m), func(b *testing.B) {
			keys, r := corpus(), ring(m)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sinkString, _ = r.Lookup(keys[i&corpusMask])
			}
		})
	}
}

// benchLookupN3 measures r.LookupN of corpus keys with n = 3 for each member count.
func benchLookupN3(b *testing.B, ring func(m int) lookupRing) {
	for _, m := range benchM {
		b.Run("M="+strconv.Itoa(m), func(b *testing.B) {
			keys, r := corpus(), ring(m)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sinkStrings = r.LookupN(keys[i&corpusMask], 3)
			}
		})
	}
}

func ringcompatRing(m int) lookupRing {
	return ringcompat.New(ringcompat.DefaultReplicaPoints, Members(m))
}

func hashringRing(m int) lookupRing {
	return NewRefRing(ringcompat.DefaultReplicaPoints, Addrs(m))
}

func BenchmarkRingcompatLookup(b *testing.B)   { benchLookup(b, ringcompatRing) }
func BenchmarkHashringLookup(b *testing.B)     { benchLookup(b, hashringRing) }
func BenchmarkRingcompatLookupN3(b *testing.B) { benchLookupN3(b, ringcompatRing) }
func BenchmarkHashringLookupN3(b *testing.B)   { benchLookupN3(b, hashringRing) }

// BenchmarkFingerprint32 measures ringcompat's Fingerprint32 and go-farm's on inputs of one length
// per length class of the hash. On amd64 go-farm runs assembly unless built with the purego tag.
func BenchmarkFingerprint32(b *testing.B) {
	for _, im := range []struct {
		name string
		hash func([]byte) uint32
	}{
		{"ringcompat", ringcompat.Fingerprint32},
		{"go-farm", farm.Fingerprint32},
	} {
		for _, l := range benchBytes {
			b.Run(fmt.Sprintf("impl=%s/bytes=%d", im.name, l), func(b *testing.B) {
				inputs := fingerprintInputs(l)
				b.SetBytes(int64(l))
				b.ReportAllocs()
				b.ResetTimer()
				var s uint32
				for i := range b.N {
					s += im.hash(inputs[i&(len(inputs)-1)])
				}
				sinkUint = uint64(s)
			})
		}
	}
}

// fingerprintInputs returns 1024 inputs of l bytes, cut from the corpus.
func fingerprintInputs(l int) [][]byte {
	var text []byte
	for _, k := range corpus() {
		if text = append(text, k...); len(text) >= 1024*l {
			break
		}
	}
	inputs := make([][]byte, 1024)
	for i := range inputs {
		inputs[i] = text[i*l : (i+1)*l : (i+1)*l]
	}
	return inputs
}
