// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package ringcompat

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/hmdsefi/tenure/core"
)

// DefaultReplicaPoints is the number of points Temporal gives each member on its ring.
const DefaultReplicaPoints = 100

// Ring places keys on members as Ringpop's hash ring does. It is keyed by address: each
// distinct Addr gets replicaPoints points on a ring of 32-bit hashes, and a key belongs to the
// member of the first point at or after the key's hash, wrapping around. Build one per member
// list with New and reuse it for every lookup.
//
// A Ring is immutable and safe for concurrent use. Its lookups equal those of Ringpop's ring
// built from the same addresses and replica-point count on a 64-bit platform, on every
// platform, for every n Ringpop accepts; for a negative n, where Ringpop's ring panics, a Ring
// returns nil. The zero Ring is an empty ring with DefaultReplicaPoints replica points.
type Ring struct {
	replicaPoints int
	members       []core.Member // one per distinct Addr, sorted by Addr
	points        []point       // sorted by hash, then address, then index
}

// point is one replica point: its hash and the index in Ring.members of the member it belongs to.
type point struct {
	hash   uint32
	member int
	index  int
}

var _ core.Placement = (*Ring)(nil)

// New returns the ring over members with replicaPoints points per member. Members that share
// an Addr take one place on the ring, as on Ringpop's ring: New keeps the one with the
// smallest ID. Point i of a member is at Fingerprint32 of its Addr followed by i in decimal.
// New copies what it keeps, so later changes to the slice do not affect the ring.
//
// New panics if replicaPoints is less than 1, or if two members share an ID.
func New(replicaPoints int, members []core.Member) *Ring {
	if replicaPoints < 1 {
		panic(fmt.Errorf("ringcompat: replicaPoints must be at least 1, got %d", replicaPoints))
	}
	ids := make([]string, len(members))
	for i, m := range members {
		ids[i] = m.ID
	}
	slices.Sort(ids)
	for i := 1; i < len(ids); i++ {
		if ids[i] == ids[i-1] {
			panic(fmt.Errorf("ringcompat: duplicate member ID %q", ids[i]))
		}
	}

	sorted := slices.Clone(members)
	//tenure:totalorder Addr, ID; IDs are distinct
	slices.SortFunc(sorted, func(a, b core.Member) int {
		if c := strings.Compare(a.Addr, b.Addr); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	kept := sorted[:0]
	for i, m := range sorted {
		if i == 0 || m.Addr != sorted[i-1].Addr {
			kept = append(kept, m)
		}
	}
	r := &Ring{replicaPoints: replicaPoints}
	if len(kept) == 0 {
		return r
	}
	r.members = slices.Clip(kept)

	r.points = make([]point, 0, len(r.members)*replicaPoints)
	var buf []byte
	for mi, m := range r.members {
		for i := range replicaPoints {
			buf = strconv.AppendInt(append(buf[:0], m.Addr...), int64(i), 10)
			r.points = append(r.points, point{hash: Fingerprint32(buf), member: mi, index: i})
		}
	}
	//tenure:totalorder hash, address, index
	slices.SortFunc(r.points, func(a, b point) int {
		if c := cmp.Compare(a.hash, b.hash); c != 0 {
			return c
		}
		if c := strings.Compare(r.members[a.member].Addr, r.members[b.member].Addr); c != 0 {
			return c
		}
		return cmp.Compare(a.index, b.index)
	})
	return r
}

// ReplicaPoints returns the number of points each member has on the ring.
func (r *Ring) ReplicaPoints() int {
	if r.replicaPoints == 0 {
		return DefaultReplicaPoints
	}
	return r.replicaPoints
}

// Members returns the members on the ring, one per distinct Addr, sorted by Addr, as a new
// slice; nil for an empty ring.
func (r *Ring) Members() []core.Member {
	return slices.Clone(r.members)
}

// Lookup returns the address of the member that owns key and true, or "" and false for an
// empty ring.
func (r *Ring) Lookup(key string) (addr string, ok bool) {
	if len(r.members) == 0 {
		return "", false
	}
	return r.members[r.points[r.start(key)].member].Addr, true
}

// LookupN returns the addresses of the first min(n, M) distinct members found walking the ring
// from key's place, where M is the number of members on the ring, as a new slice; nil when n is
// less than 1 or the ring is empty. Its first element is Lookup's address, and LookupN(key, a)
// is a prefix of LookupN(key, b) for a <= b.
func (r *Ring) LookupN(key string, n int) []string {
	var out []string
	if k := min(n, len(r.members)); k > 0 {
		out = make([]string, 0, k)
	}
	r.walk(key, n, func(m int) { out = append(out, r.members[m].Addr) })
	return out
}

// Rank returns the members whose addresses LookupN(key, n) returns, in that order, as a new
// slice. It ignores namespace: Ringpop's ring has none. Members that share an Addr take one
// place, so Rank returns at most one member per distinct Addr.
func (r *Ring) Rank(namespace, key string, n int) []core.Member {
	var out []core.Member
	if k := min(n, len(r.members)); k > 0 {
		out = make([]core.Member, 0, k)
	}
	r.walk(key, n, func(m int) { out = append(out, r.members[m]) })
	return out
}

// start returns the index of the first point whose hash is at least key's, or 0 if none is:
// where a lookup of key starts. The ring must not be empty.
func (r *Ring) start(key string) int {
	h := Fingerprint32([]byte(key))
	i, _ := slices.BinarySearchFunc(r.points, h, func(p point, h uint32) int { return cmp.Compare(p.hash, h) })
	if i == len(r.points) {
		return 0
	}
	return i
}

// walk calls take with the index of each of the first min(n, M) distinct members found walking
// the points from key's start, wrapping around. It calls nothing when n < 1 or the ring is empty.
func (r *Ring) walk(key string, n int, take func(m int)) {
	n = min(n, len(r.members))
	if n < 1 {
		return
	}
	i := r.start(key)
	if n == 1 {
		take(r.points[i].member)
		return
	}
	seen := make([]bool, len(r.members))
	for got := 0; got < n; i++ {
		if i == len(r.points) {
			i = 0
		}
		if m := r.points[i].member; !seen[m] {
			seen[m] = true
			take(m)
			got++
		}
	}
}
