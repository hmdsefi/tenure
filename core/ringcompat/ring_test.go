// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package ringcompat_test

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/core/ringcompat"
)

// members returns one member per address, with IDs m0, m1, … in that order.
func members(addrs ...string) []core.Member {
	ms := make([]core.Member, len(addrs))
	for i, a := range addrs {
		ms[i] = core.Member{ID: "m" + strconv.Itoa(i), Addr: a, Slot: -1}
	}
	return ms
}

// addrsOf returns the addresses of ms.
func addrsOf(ms []core.Member) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = m.Addr
	}
	return out
}

// ringAAddrs are the addresses of ring A (AT-RCP-02).
var ringAAddrs = []string{"10.0.0.1:7234", "10.0.0.2:7234", "10.0.0.3:7234", "10.0.0.4:7234"}

// TestRingALookups checks ring A, four hosts with 100 replica points, against the owners
// Ringpop's ring (ringpop-go v0.1.1 with go-farm 3414d57e47da) gives for shard keys 1 to 16,
// in full order (AT-RCP-02).
func TestRingALookups(t *testing.T) {
	want := []struct{ key, order string }{
		{"1", "10.0.0.4:7234,10.0.0.2:7234,10.0.0.1:7234,10.0.0.3:7234"},
		{"2", "10.0.0.4:7234,10.0.0.2:7234,10.0.0.3:7234,10.0.0.1:7234"},
		{"3", "10.0.0.1:7234,10.0.0.4:7234,10.0.0.3:7234,10.0.0.2:7234"},
		{"4", "10.0.0.1:7234,10.0.0.3:7234,10.0.0.4:7234,10.0.0.2:7234"},
		{"5", "10.0.0.4:7234,10.0.0.3:7234,10.0.0.1:7234,10.0.0.2:7234"},
		{"6", "10.0.0.1:7234,10.0.0.3:7234,10.0.0.4:7234,10.0.0.2:7234"},
		{"7", "10.0.0.1:7234,10.0.0.2:7234,10.0.0.4:7234,10.0.0.3:7234"},
		{"8", "10.0.0.2:7234,10.0.0.3:7234,10.0.0.1:7234,10.0.0.4:7234"},
		{"9", "10.0.0.2:7234,10.0.0.3:7234,10.0.0.1:7234,10.0.0.4:7234"},
		{"10", "10.0.0.3:7234,10.0.0.4:7234,10.0.0.2:7234,10.0.0.1:7234"},
		{"11", "10.0.0.4:7234,10.0.0.3:7234,10.0.0.1:7234,10.0.0.2:7234"},
		{"12", "10.0.0.1:7234,10.0.0.4:7234,10.0.0.2:7234,10.0.0.3:7234"},
		{"13", "10.0.0.2:7234,10.0.0.3:7234,10.0.0.4:7234,10.0.0.1:7234"},
		{"14", "10.0.0.3:7234,10.0.0.4:7234,10.0.0.2:7234,10.0.0.1:7234"},
		{"15", "10.0.0.3:7234,10.0.0.4:7234,10.0.0.1:7234,10.0.0.2:7234"},
		{"16", "10.0.0.2:7234,10.0.0.1:7234,10.0.0.4:7234,10.0.0.3:7234"},
	}
	r := ringcompat.New(ringcompat.DefaultReplicaPoints, members(ringAAddrs...))
	for _, w := range want {
		order := strings.Split(w.order, ",")
		if got := r.LookupN(w.key, 4); !slices.Equal(got, order) {
			t.Errorf("LookupN(%q, 4) = %q, want %q", w.key, got, order)
		}
		for n := 1; n <= 4; n++ {
			if got := r.LookupN(w.key, n); !slices.Equal(got, order[:n]) {
				t.Errorf("LookupN(%q, %d) = %q, want %q", w.key, n, got, order[:n])
			}
		}
		if got, ok := r.Lookup(w.key); !ok || got != order[0] {
			t.Errorf("Lookup(%q) = %q, %v, want %q, true", w.key, got, ok, order[0])
		}
	}
}

// TestRingDuplicatePoints checks points with equal hashes: a's point 10 and a1's point 0 both
// hash "a10", and the lower address comes first whatever the input order, as on Ringpop's
// ring, which returns [a a1] (and [b b1] for b and b1); so do two unrelated addresses whose
// points collide, where the lower address is the longer one (AT-RCP-05).
func TestRingDuplicatePoints(t *testing.T) {
	if ringcompat.Fingerprint32([]byte("a"+"10")) != ringcompat.Fingerprint32([]byte("a1"+"0")) {
		t.Fatal("the replica strings differ")
	}
	if ringcompat.Fingerprint32([]byte("10.0.2.55:7234"+"68")) != ringcompat.Fingerprint32([]byte("10.0.2.215:7234"+"64")) {
		t.Fatal("the replica strings of 10.0.2.55:7234 and 10.0.2.215:7234 do not collide")
	}
	for _, tc := range []struct {
		addrs []string
		key   string
		want  []string
	}{
		{[]string{"a1", "a"}, "a10", []string{"a", "a1"}},
		{[]string{"a", "a1"}, "a10", []string{"a", "a1"}},
		{[]string{"b1", "b"}, "b10", []string{"b", "b1"}},
		{[]string{"b", "b1"}, "b10", []string{"b", "b1"}},
		// Unrelated addresses: point 68 of 10.0.2.55:7234 and point 64 of 10.0.2.215:7234 both
		// hash to 0x4c915535, and "10.0.2.215:7234" < "10.0.2.55:7234" although it is longer.
		{[]string{"10.0.2.55:7234", "10.0.2.215:7234"}, "10.0.2.55:723468", []string{"10.0.2.215:7234", "10.0.2.55:7234"}},
		{[]string{"10.0.2.215:7234", "10.0.2.55:7234"}, "10.0.2.215:723464", []string{"10.0.2.215:7234", "10.0.2.55:7234"}},
	} {
		rp := 11
		if len(tc.addrs[0]) > 2 {
			rp = ringcompat.DefaultReplicaPoints
		}
		r := ringcompat.New(rp, members(tc.addrs...))
		if got := r.LookupN(tc.key, 2); !slices.Equal(got, tc.want) {
			t.Errorf("ring %q: LookupN(%q, 2) = %q, want %q", tc.addrs, tc.key, got, tc.want)
		}
		if rp != 11 {
			continue
		}
		// With 10 points the shorter address has no point 10, so the key is the longer one's.
		r = ringcompat.New(10, members(tc.addrs...))
		if got, ok := r.Lookup(tc.key); !ok || got != tc.want[1] {
			t.Errorf("ring %q with 10 points: Lookup(%q) = %q, %v, want %q", tc.addrs, tc.key, got, ok, tc.want[1])
		}
	}
}

// TestRingRemovalIsRebuild checks that a ring without one member equals the full ring with that
// member left out of every walk, for every member, key and n: removing a member only moves the
// keys it owned (AT-RCP-06).
func TestRingRemovalIsRebuild(t *testing.T) {
	addrs := make([]string, 12)
	for i := range addrs {
		addrs[i] = "10.0." + strconv.Itoa(i/250) + "." + strconv.Itoa(i%250+1) + ":7234"
	}
	full := ringcompat.New(ringcompat.DefaultReplicaPoints, members(addrs...))
	for gone := range addrs {
		rest := slices.Delete(slices.Clone(addrs), gone, gone+1)
		r := ringcompat.New(ringcompat.DefaultReplicaPoints, members(rest...))
		for k := 1; k <= 512; k++ {
			key := strconv.Itoa(k)
			want := slices.DeleteFunc(full.LookupN(key, len(addrs)), func(a string) bool { return a == addrs[gone] })
			if got := r.LookupN(key, len(addrs)); !slices.Equal(got, want) {
				t.Fatalf("without %s: LookupN(%q, %d) = %q, want %q", addrs[gone], key, len(addrs), got, want)
			}
		}
	}
}

// panicText returns the text f panics with, or "" if it returns.
func panicText(f func()) (text string) {
	defer func() {
		if v := recover(); v != nil {
			text = fmt.Sprint(v)
		}
	}()
	f()
	return ""
}

// TestRingEdgeCases checks New's panics and their order, n below 1, empty and zero rings, n
// above the member count, one replica point, and members sharing an address (AT-RCP-07).
func TestRingEdgeCases(t *testing.T) {
	dup := []core.Member{{ID: "b", Addr: "x"}, {ID: "a", Addr: "y"}, {ID: "b", Addr: "z"}, {ID: "a", Addr: "w"}}
	for _, tc := range []struct {
		r       int
		members []core.Member
		want    string
	}{
		{0, nil, "ringcompat: replicaPoints must be at least 1, got 0"},
		{-3, nil, "ringcompat: replicaPoints must be at least 1, got -3"},
		{0, dup, "ringcompat: replicaPoints must be at least 1, got 0"},
		{1, dup, `ringcompat: duplicate member ID "a"`},
		{100, []core.Member{{ID: "x\n", Addr: "1"}, {ID: "x\n", Addr: "2"}}, `ringcompat: duplicate member ID "x\n"`},
		{1, []core.Member{{ID: "a", Addr: "x"}, {ID: "b", Addr: "x"}, {ID: "b", Addr: "y"}}, `ringcompat: duplicate member ID "b"`},
		{1, []core.Member{{ID: "a", Addr: "x"}, {ID: "a", Addr: "x"}}, `ringcompat: duplicate member ID "a"`},
	} {
		got := panicText(func() { ringcompat.New(tc.r, tc.members) })
		if got != tc.want {
			t.Errorf("New(%d, %d members) panics with %q, want %q", tc.r, len(tc.members), got, tc.want)
		}
	}
	if v := panicText(func() {
		defer func() {
			if e, ok := recover().(error); !ok || e == nil {
				panic("not an error")
			}
		}()
		ringcompat.New(0, nil)
	}); v != "" {
		t.Errorf("New's panic value is not an error: %s", v)
	}

	var zero ringcompat.Ring
	empty := ringcompat.New(7, nil)
	emptySlice := ringcompat.New(1, []core.Member{})
	for name, r := range map[string]*ringcompat.Ring{"zero": &zero, "New(7, nil)": empty, "New(1, [])": emptySlice} {
		if got, ok := r.Lookup("k"); got != "" || ok {
			t.Errorf("%s: Lookup = %q, %v, want \"\", false", name, got, ok)
		}
		for _, n := range []int{-1, 0, 1, 5} {
			if got := r.LookupN("k", n); got != nil {
				t.Errorf("%s: LookupN(k, %d) = %q, want nil", name, n, got)
			}
			if got := r.Rank("ns", "k", n); got != nil {
				t.Errorf("%s: Rank(ns, k, %d) = %v, want nil", name, n, got)
			}
		}
		if got := r.Members(); got != nil {
			t.Errorf("%s: Members = %v, want nil", name, got)
		}
	}
	if got := zero.ReplicaPoints(); got != ringcompat.DefaultReplicaPoints {
		t.Errorf("zero Ring: ReplicaPoints = %d, want %d", got, ringcompat.DefaultReplicaPoints)
	}
	if got := empty.ReplicaPoints(); got != 7 {
		t.Errorf("New(7, nil): ReplicaPoints = %d, want 7", got)
	}

	r := ringcompat.New(1, members(ringAAddrs...))
	if got := r.ReplicaPoints(); got != 1 {
		t.Errorf("ReplicaPoints = %d, want 1", got)
	}
	for _, n := range []int{-5, -1, 0} {
		if got := r.LookupN("k", n); got != nil {
			t.Errorf("LookupN(k, %d) = %q, want nil", n, got)
		}
		if got := r.Rank("", "k", n); got != nil {
			t.Errorf("Rank(\"\", k, %d) = %v, want nil", n, got)
		}
	}
	for _, n := range []int{4, 5, 100} {
		got := r.LookupN("k", n)
		if len(got) != 4 || !slices.Equal(slices.Sorted(slices.Values(got)), ringAAddrs) {
			t.Errorf("LookupN(k, %d) = %q, want all four addresses", n, got)
		}
	}

	// Members sharing an address take one place; the smallest ID stays, whatever the order.
	shared := []core.Member{
		{ID: "z", Addr: "10.0.0.2:7234", Meta: map[string]string{"v": "z"}},
		{ID: "c", Addr: "10.0.0.1:7234"},
		{ID: "b", Addr: "10.0.0.2:7234", Meta: map[string]string{"v": "b"}},
		{ID: "y", Addr: "10.0.0.2:7234"},
	}
	for range 4 {
		shared = append(shared[1:], shared[0])
		r := ringcompat.New(ringcompat.DefaultReplicaPoints, shared)
		got := r.Members()
		if len(got) != 2 || got[0].ID != "c" || got[1].ID != "b" || got[1].Meta["v"] != "b" {
			t.Errorf("Members of %v = %v, want c then b", shared, got)
		}
		two := ringcompat.New(ringcompat.DefaultReplicaPoints, members("10.0.0.1:7234", "10.0.0.2:7234"))
		for k := range 64 {
			key := strconv.Itoa(k)
			if g, w := r.LookupN(key, 3), two.LookupN(key, 3); !slices.Equal(g, w) {
				t.Fatalf("LookupN(%q, 3) = %q, want %q", key, g, w)
			}
		}
	}
	// An empty address is an address like any other.
	e := ringcompat.New(3, []core.Member{{ID: "e"}, {ID: "f", Addr: "x"}})
	if got := e.LookupN("k", 2); len(got) != 2 || !slices.Contains(got, "") {
		t.Errorf("ring with an empty address: LookupN(k, 2) = %q", got)
	}
}

// TestRingPlacementContract checks the Placement contract on rings of 1 to 6 members: Rank
// returns min(n, M) members, a prefix of every longer Rank, nil when n < 1; a new slice each
// call; the namespace is ignored; Rank's addresses are LookupN's; New copies its input; and
// concurrent lookups agree (AT-RCP-08).
func TestRingPlacementContract(t *testing.T) {
	for m := 1; m <= 6; m++ {
		ms := members(ringAAddrs[:min(m, 4)]...)
		for i := 4; i < m; i++ {
			ms = append(ms, core.Member{ID: "x" + strconv.Itoa(i), Addr: "host-" + strconv.Itoa(i)})
		}
		r := ringcompat.New(5, ms)
		var p core.Placement = r
		for k := range 50 {
			key := "key-" + strconv.Itoa(k)
			full := p.Rank("history", key, m+3)
			if len(full) != m {
				t.Fatalf("M=%d: Rank(%q, %d) has %d members", m, key, m+3, len(full))
			}
			for n := -1; n <= m+1; n++ {
				got := p.Rank("history", key, n)
				if n < 1 {
					if got != nil {
						t.Errorf("M=%d: Rank(%q, %d) = %v, want nil", m, key, n, got)
					}
					continue
				}
				if !slices.EqualFunc(got, full[:min(n, m)], sameMember) {
					t.Errorf("M=%d: Rank(%q, %d) = %v, not a prefix of %v", m, key, n, got, full)
				}
				if other := p.Rank("matching", key, n); !slices.EqualFunc(got, other, sameMember) {
					t.Errorf("M=%d: Rank depends on the namespace: %v and %v", m, got, other)
				}
				if a := r.LookupN(key, n); !slices.Equal(a, addrsOf(got)) {
					t.Errorf("M=%d: LookupN(%q, %d) = %q, Rank's addresses %q", m, key, n, a, addrsOf(got))
				}
			}
			// New slices: changing a result changes neither the ring nor later results.
			got := p.Rank("", key, m)
			got[0] = core.Member{ID: "changed"}
			addrs := r.LookupN(key, m)
			addrs[0] = "changed"
			mem := r.Members()
			mem[0].Addr = "changed"
			if again := p.Rank("", key, m); !slices.EqualFunc(again, full, sameMember) {
				t.Errorf("M=%d: Rank after changing a result = %v, want %v", m, again, full)
			}
			if again := r.LookupN(key, m); !slices.Equal(again, addrsOf(full)) {
				t.Errorf("M=%d: LookupN after changing a result = %q", m, again)
			}
		}
		if got := r.Members(); len(got) != m || got[0].Addr == "changed" {
			t.Errorf("M=%d: Members = %v", m, got)
		}
	}

	// New copies its input.
	in := members(ringAAddrs...)
	r := ringcompat.New(ringcompat.DefaultReplicaPoints, in)
	before := r.LookupN("7", 4)
	in[0].Addr, in[1].ID = "10.9.9.9:1", "other"
	if after := r.LookupN("7", 4); !slices.Equal(after, before) {
		t.Errorf("LookupN after changing New's input = %q, want %q", after, before)
	}
	if got := r.Members(); got[0].Addr != "10.0.0.1:7234" || got[1].ID != "m1" {
		t.Errorf("Members after changing New's input = %v", got)
	}

	// Rank and Members return the members as New got them, every field included.
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	full := []core.Member{
		{ID: "h1", Addr: "10.0.0.1:7234", Meta: map[string]string{"zone": "a"}, Slot: 3, JoinAt: t0},
		{ID: "h2", Addr: "10.0.0.2:7234", Draining: true, Slot: -1, LeaveAt: t0.Add(time.Minute)},
		{ID: "h3", Addr: "10.0.0.3:7234", Meta: map[string]string{"zone": "b"}, Slot: 0},
	}
	fr := ringcompat.New(ringcompat.DefaultReplicaPoints, full)
	if got := fr.Members(); !reflect.DeepEqual(got, full) {
		t.Errorf("Members = %+v, want %+v", got, full)
	}
	for k := range 50 {
		key := strconv.Itoa(k)
		for _, m := range fr.Rank("", key, 3) {
			i := slices.IndexFunc(full, func(f core.Member) bool { return f.Addr == m.Addr })
			if i < 0 || !reflect.DeepEqual(m, full[i]) {
				t.Fatalf("Rank(\"\", %q, 3) returned %+v, want the member New got at %s", key, m, m.Addr)
			}
		}
	}

	// Concurrent use: every goroutine sees the same results (run with -race).
	var wg sync.WaitGroup
	results := make([][]string, 8)
	for g := range results {
		wg.Go(func() {
			var all []string
			for k := range 200 {
				key := strconv.Itoa(k)
				all = append(all, r.LookupN(key, 3)...)
				all = append(all, addrsOf(r.Rank("", key, 2))...)
				a, _ := r.Lookup(key)
				all = append(all, a)
			}
			results[g] = all
		})
	}
	wg.Wait()
	for g := 1; g < len(results); g++ {
		if !slices.Equal(results[g], results[0]) {
			t.Fatalf("goroutine %d saw different results", g)
		}
	}
}

// sameMember reports whether a and b are the same member of a ring.
func sameMember(a, b core.Member) bool { return a.ID == b.ID && a.Addr == b.Addr }

// modelPoint is a replica point of the naive model.
type modelPoint struct {
	hash  uint32
	addr  string
	index int
}

// modelLookupN is a naive model of Ringpop's ring written from its description alone: every
// point of every distinct address, sorted by hash, address and index; the walk starts at the
// first point whose hash is at least the key's, wraps once, and takes each address once.
func modelLookupN(replicaPoints int, addrs []string, key string, n int) []string {
	var pts []modelPoint
	for _, a := range slices.Compact(slices.Sorted(slices.Values(addrs))) {
		for i := range replicaPoints {
			pts = append(pts, modelPoint{ringcompat.Fingerprint32([]byte(a + strconv.Itoa(i))), a, i})
		}
	}
	slices.SortStableFunc(pts, func(a, b modelPoint) int {
		return cmp.Or(cmp.Compare(a.hash, b.hash), strings.Compare(a.addr, b.addr), cmp.Compare(a.index, b.index))
	})
	h := ringcompat.Fingerprint32([]byte(key))
	start := 0
	for start < len(pts) && pts[start].hash < h {
		start++
	}
	var out []string
	for i := range pts {
		a := pts[(start+i)%len(pts)].addr
		if len(out) < n && !slices.Contains(out, a) {
			out = append(out, a)
		}
	}
	return out
}

// TestRingProperties checks seeded random rings against the naive model, and that the result
// does not depend on the order of New's input: distinct addresses, min(n, M) of them, and
// Lookup equal to the first (AT-RCP-09).
func TestRingProperties(t *testing.T) {
	for seed := uint64(1); seed <= 60; seed++ {
		rng := rand.New(rand.NewPCG(seed, 0x7072_6f70)) //nolint:gosec // G404: a test's seeded sequence.
		m := 1 + rng.IntN(16)
		rp := 1 + rng.IntN(60)
		var ms []core.Member
		var addrs []string
		for i := range m {
			var a string
			switch rng.IntN(4) {
			case 0:
				a = "10.0.0." + strconv.Itoa(rng.IntN(20)) + ":7234"
			case 1:
				c := rng.IntN(3)
				a = "abc"[c : c+1]
			case 2:
				c := rng.IntN(3)
				a = "abc"[c:c+1] + strconv.Itoa(rng.IntN(3))
			default:
				a = "host-" + strconv.Itoa(rng.IntN(1000))
			}
			ms = append(ms, core.Member{ID: "id-" + strconv.Itoa(i), Addr: a})
			addrs = append(addrs, a)
		}
		r := ringcompat.New(rp, ms)
		shuffled := slices.Clone(ms)
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		r2 := ringcompat.New(rp, shuffled)
		distinct := len(slices.Compact(slices.Sorted(slices.Values(addrs))))
		for range 200 {
			key := "k" + strconv.Itoa(rng.IntN(1_000_000))
			n := 1 + rng.IntN(distinct+2)
			got := r.LookupN(key, n)
			ctx := fmt.Sprintf("seed %d, members %q, R %d, key %q, n %d", seed, addrs, rp, key, n)
			if want := modelLookupN(rp, addrs, key, n); !slices.Equal(got, want) {
				t.Fatalf("%s: LookupN = %q, model %q", ctx, got, want)
			}
			if len(got) != min(n, distinct) || len(slices.Compact(slices.Sorted(slices.Values(got)))) != len(got) {
				t.Fatalf("%s: LookupN = %q: not %d distinct addresses", ctx, got, min(n, distinct))
			}
			if a, ok := r.Lookup(key); !ok || a != got[0] {
				t.Fatalf("%s: Lookup = %q, %v, want %q", ctx, a, ok, got[0])
			}
			if g2 := r2.LookupN(key, n); !slices.Equal(g2, got) {
				t.Fatalf("%s: shuffled input gives %q, want %q", ctx, g2, got)
			}
		}
	}
}
