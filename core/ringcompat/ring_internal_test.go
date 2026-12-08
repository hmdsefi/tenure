// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package ringcompat

import (
	"slices"
	"strconv"
	"testing"

	"github.com/hmdsefi/tenure/core"
)

// testRing returns a ring of m members, addresses 10.0.0.1:7234 on, with rp points each.
func testRing(rp, m int) *Ring {
	ms := make([]core.Member, m)
	for i := range ms {
		ms[i] = core.Member{ID: "m" + strconv.Itoa(i), Addr: "10.0.0." + strconv.Itoa(i+1) + ":7234"}
	}
	return New(rp, ms)
}

// walkFrom returns the first n distinct addresses met walking r's points from index i,
// wrapping around.
func walkFrom(r *Ring, i, n int) []string {
	var out []string
	for j := range r.points {
		a := r.members[r.points[(i+j)%len(r.points)].member].Addr
		if len(out) < n && !slices.Contains(out, a) {
			out = append(out, a)
		}
	}
	return out
}

// TestRingPoints checks the points New builds: R per member, at Fingerprint32 of the address
// and the index, sorted by hash, then address, then index.
func TestRingPoints(t *testing.T) {
	r := testRing(7, 5)
	if len(r.points) != 35 {
		t.Fatalf("%d points, want 35", len(r.points))
	}
	seen := map[[2]int]bool{}
	for k, p := range r.points {
		m := r.members[p.member]
		if want := Fingerprint32([]byte(m.Addr + strconv.Itoa(p.index))); p.hash != want {
			t.Errorf("point %d of %s: hash %#08x, want %#08x", p.index, m.Addr, p.hash, want)
		}
		seen[[2]int{p.member, p.index}] = true
		if k > 0 {
			q := r.points[k-1]
			if q.hash > p.hash || q.hash == p.hash && (r.members[q.member].Addr > m.Addr ||
				q.member == p.member && q.index > p.index) {
				t.Errorf("points %d and %d are out of order", k-1, k)
			}
		}
	}
	if len(seen) != 35 {
		t.Errorf("%d distinct (member, index) pairs, want 35", len(seen))
	}
	for i := 1; i < len(r.members); i++ {
		if r.members[i-1].Addr >= r.members[i].Addr {
			t.Errorf("members are not sorted by address: %q before %q", r.members[i-1].Addr, r.members[i].Addr)
		}
	}
}

// TestRingWrapAround checks keys that hash above the last point: they belong to the member of
// the first point, and their walk goes on from the start of the ring (AT-RCP-03).
func TestRingWrapAround(t *testing.T) {
	r := testRing(3, 4)
	last := r.points[len(r.points)-1].hash
	found := 0
	for k := 0; found < 5 && k < 1_000_000; k++ {
		key := "w" + strconv.Itoa(k)
		if Fingerprint32([]byte(key)) <= last {
			continue
		}
		found++
		want := walkFrom(r, 0, 4)
		if got, ok := r.Lookup(key); !ok || got != want[0] {
			t.Errorf("Lookup(%q) = %q, %v, want %q, the first point's member", key, got, ok, want[0])
		}
		if got := r.LookupN(key, 4); !slices.Equal(got, want) {
			t.Errorf("LookupN(%q, 4) = %q, want %q", key, got, want)
		}
	}
	if found < 5 {
		t.Fatalf("found %d keys above the last point %#08x", found, last)
	}

	// A key just below the last point starts there and wraps for the rest of its walk.
	for k := 0; k < 1_000_000; k++ {
		key := "v" + strconv.Itoa(k)
		h := Fingerprint32([]byte(key))
		if h <= r.points[len(r.points)-2].hash || h > last {
			continue
		}
		want := walkFrom(r, len(r.points)-1, 4)
		if got := r.LookupN(key, 4); !slices.Equal(got, want) {
			t.Errorf("LookupN(%q, 4) = %q, want %q", key, got, want)
		}
		return
	}
	t.Fatal("found no key between the last two points")
}

// TestRingInclusiveStart checks that a key whose hash equals a point's starts at that point:
// a member's replica string, used as a key, is owned by that member (AT-RCP-04).
func TestRingInclusiveStart(t *testing.T) {
	r := testRing(DefaultReplicaPoints, 5)
	for k, p := range r.points {
		if k > 0 && r.points[k-1].hash == p.hash {
			continue // an earlier point with the same hash comes first
		}
		m := r.members[p.member]
		key := m.Addr + strconv.Itoa(p.index)
		if got, ok := r.Lookup(key); !ok || got != m.Addr {
			t.Fatalf("Lookup(%q) = %q, %v, want %q: the walk must start at the point with the key's hash", key, got, ok, m.Addr)
		}
		if got := r.LookupN(key, 5); !slices.Equal(got, walkFrom(r, k, 5)) {
			t.Fatalf("LookupN(%q, 5) = %q, want %q", key, got, walkFrom(r, k, 5))
		}
	}

	// Of two points with one hash, the one with the lower address comes first.
	d := New(11, []core.Member{{ID: "1", Addr: "a1"}, {ID: "2", Addr: "a"}})
	i := slices.IndexFunc(d.points, func(p point) bool { return p.hash == Fingerprint32([]byte("a10")) })
	if i < 0 || i+1 >= len(d.points) || d.points[i+1].hash != d.points[i].hash {
		t.Fatal("the shared hash of a10 is not on the ring twice")
	}
	if a, b := d.members[d.points[i].member], d.members[d.points[i+1].member]; a.Addr != "a" || b.Addr != "a1" ||
		d.points[i].index != 10 || d.points[i+1].index != 0 {
		t.Errorf("points with the shared hash: %s/%d then %s/%d, want a/10 then a1/0",
			a.Addr, d.points[i].index, b.Addr, d.points[i+1].index)
	}
}
