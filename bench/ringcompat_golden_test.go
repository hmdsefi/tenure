// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	farm "github.com/dgryski/go-farm"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/core/ringcompat"
	"github.com/temporalio/ringpop-go/membership"
)

// TestGoldenFingerprint32 checks ringcompat.Fingerprint32 against go-farm's on every length
// from 0 to 300 bytes, on the unit test's vectors and on the replica strings of 1000 hosts
// with 100 points each. Without the purego tag it compares with go-farm's amd64 assembly on
// amd64, with it with go-farm's generic code (AT-RCP-11).
func TestGoldenFingerprint32(t *testing.T) {
	skip32(t)
	check := func(b []byte) {
		t.Helper()
		if got, want := ringcompat.Fingerprint32(b), farm.Fingerprint32(b); got != want {
			t.Fatalf("Fingerprint32(%q) (%d bytes) = %#08x, go-farm %#08x", b, len(b), got, want)
		}
	}
	rng := rand.New(rand.NewPCG(0x6661_726d, 1)) //nolint:gosec // G404: a test's seeded sequence.
	for n := 0; n <= 300; n++ {
		for range 64 {
			b := make([]byte, n)
			for i := range b {
				b[i] = byte(rng.Uint32()) //nolint:gosec // G115: keeps the low byte on purpose
			}
			check(b)
		}
	}
	for _, s := range []string{
		"", "a", "\xff", "é", "abcd", "\x80\x81\xfe\xff", "abcde", "abcdefghijkl", "0123456789~01",
		"10.0.0.1:7234", "10.0.0.1:72340", "abcdefghijklmnopqrstuvwx", "abcdefghijklmnopqrstuvwxy",
		"I wouldn't marry him with a ten foot pole.", strings.Repeat("0123456789", 10),
	} {
		check([]byte(s))
	}
	for h := range 1000 {
		addr := hostAddr(h)
		for i := range 100 {
			check([]byte(addr + strconv.Itoa(i)))
		}
	}
}

// hostAddr is the address of Temporal host i in these tests: 10.0.<i/250>.<i%250+1>:7234.
func hostAddr(i int) string {
	return "10.0." + strconv.Itoa(i/250) + "." + strconv.Itoa(i%250+1) + ":7234"
}

// ringMembers returns the ringcompat members at addrs, with IDs id-0, id-1, … in that order.
func ringMembers(addrs []string) []core.Member {
	ms := make([]core.Member, len(addrs))
	for i, a := range addrs {
		ms[i] = core.Member{ID: "id-" + strconv.Itoa(i), Addr: a, Slot: -1}
	}
	return ms
}

// randomAddr returns an address for a random ring: an IPv4 address with a port, a short
// string whose replica strings collide with its neighbours' ("a" point 10 and "a1" point 0),
// or the empty string.
func randomAddr(rng *rand.Rand) string {
	switch rng.IntN(8) {
	case 0, 1, 2, 3:
		return "10." + strconv.Itoa(rng.IntN(2)) + "." + strconv.Itoa(rng.IntN(4)) + "." + strconv.Itoa(rng.IntN(40)) + ":" + strconv.Itoa(7233+rng.IntN(3))
	case 4, 5:
		c := rng.IntN(4)
		return "abcd"[c:c+1] + strconv.Itoa(rng.IntN(30))
	case 6:
		c := rng.IntN(4)
		return "abcd"[c : c+1]
	default:
		return ""
	}
}

// randomKey returns a lookup key: random bytes of 0 to 40, or a decimal number.
func randomKey(rng *rand.Rand) string {
	if rng.IntN(2) == 0 {
		return strconv.Itoa(rng.IntN(100_000))
	}
	b := make([]byte, rng.IntN(41))
	for i := range b {
		b[i] = byte(rng.Uint32()) //nolint:gosec // G115: keeps the low byte on purpose
	}
	return string(b)
}

// TestGoldenRandomRings checks, for seeds 1 to 256, a random ring of 1 to 64 members (some at
// the same address) with 1 to 200 points each against Ringpop's: Lookup and LookupN for random
// and shard keys and every n from 1 to M+2; then, after removing a random subset of members
// from Ringpop's ring with RemoveMembers, a new ringcompat ring without them (AT-RCP-12).
func TestGoldenRandomRings(t *testing.T) {
	skip32(t)
	for seed := uint64(1); seed <= 256; seed++ {
		rng := rand.New(rand.NewPCG(seed, 0x7269_6e67)) //nolint:gosec // G404: a test's seeded sequence.
		m := 1 + rng.IntN(64)
		rp := 1 + rng.IntN(200)
		addrs := make([]string, m)
		for i := range addrs {
			addrs[i] = randomAddr(rng)
		}
		ref := NewRefRing(rp, addrs)
		compareRings(t, fmt.Sprintf("seed %d", seed), rng, ref, addrs, rp)

		var gone []membership.Member
		var kept []string
		for _, a := range addrs {
			if rng.IntN(3) == 0 {
				gone = append(gone, RefMember(a))
			} else {
				kept = append(kept, a)
			}
		}
		// An address another member keeps is still removed from Ringpop's ring: it is keyed by
		// address alone.
		kept = slices.DeleteFunc(kept, func(a string) bool {
			return slices.ContainsFunc(gone, func(g membership.Member) bool { return g.GetAddress() == a })
		})
		ref.RemoveMembers(gone...)
		compareRings(t, fmt.Sprintf("seed %d after removing %d members", seed, len(gone)), rng, ref, kept, rp)
	}
}

// lookupRing is what compareRings needs of Ringpop's ring.
type lookupRing interface {
	Lookup(key string) (string, bool)
	LookupN(key string, n int) []string
}

// compareRings checks that a ringcompat ring over addrs with rp points equals ref for 256
// random keys and the shard keys "1" … "64", each with a random n from 1 to M+2 and n = M.
func compareRings(t *testing.T, what string, rng *rand.Rand, ref lookupRing, addrs []string, rp int) {
	t.Helper()
	r := ringcompat.New(rp, ringMembers(addrs))
	m := len(r.Members())
	keys := make([]string, 0, 320)
	for range 256 {
		keys = append(keys, randomKey(rng))
	}
	for k := 1; k <= 64; k++ {
		keys = append(keys, strconv.Itoa(k))
	}
	for _, key := range keys {
		for _, n := range []int{1 + rng.IntN(m+2), max(m, 1)} {
			if got, want := r.LookupN(key, n), ref.LookupN(key, n); !slices.Equal(got, want) {
				t.Fatalf("%s, members %q, R %d: LookupN(%q, %d) = %q, Ringpop %q", what, addrs, rp, key, n, got, want)
			}
		}
		got, ok := r.Lookup(key)
		want, wantOK := ref.Lookup(key)
		if got != want || ok != wantOK {
			t.Fatalf("%s, members %q, R %d: Lookup(%q) = %q, %v, Ringpop %q, %v (n 1)", what, addrs, rp, key, got, ok, want, wantOK)
		}
	}
}

// TestGoldenTemporalHistory checks the placement of Temporal's history shards: 1, 2, 3, 5, 10,
// 20 and 50 hosts with DefaultReplicaPoints points each, shard keys "1" … "4096" (Temporal
// looks a shard up by its ID in decimal, from 1), Lookup and LookupN with n = 3 (AT-RCP-13).
func TestGoldenTemporalHistory(t *testing.T) {
	skip32(t)
	for _, m := range []int{1, 2, 3, 5, 10, 20, 50} {
		addrs := make([]string, m)
		for i := range addrs {
			addrs[i] = hostAddr(i)
		}
		ref := NewRefRing(ringcompat.DefaultReplicaPoints, addrs)
		r := ringcompat.New(ringcompat.DefaultReplicaPoints, ringMembers(addrs))
		for shard := 1; shard <= 4096; shard++ {
			key := strconv.Itoa(shard)
			got, _ := r.Lookup(key)
			want, _ := ref.Lookup(key)
			if got != want {
				t.Fatalf("seed none, members %q, R %d: Lookup(%q) = %q, Ringpop %q (n 1)", addrs, ringcompat.DefaultReplicaPoints, key, got, want)
			}
			if got, want := r.LookupN(key, 3), ref.LookupN(key, 3); !slices.Equal(got, want) {
				t.Fatalf("seed none, members %q, R %d: LookupN(%q, 3) = %q, Ringpop %q", addrs, ringcompat.DefaultReplicaPoints, key, got, want)
			}
		}
	}
}

// collidingHosts are pairs of host addresses with one replica point each that hash alike
// (address, point index, address, point index, hash). In some pairs the lower address is the
// longer one and in others the shorter, so only the address order Ringpop uses puts every
// pair's points in Ringpop's order.
var collidingHosts = []struct {
	a    string
	ai   int
	b    string
	bi   int
	hash uint32
}{
	{"10.0.2.55:7234", 68, "10.0.2.215:7234", 64, 0x4c915535},
	{"10.0.3.31:7234", 65, "10.0.5.185:7234", 2, 0xec9ad102},
	{"10.0.1.127:7234", 22, "10.0.6.11:7234", 62, 0x224a7b5b},
	{"10.0.4.132:7234", 42, "10.0.6.21:7234", 62, 0xfed7a8ff},
	{"10.0.5.113:7234", 72, "10.0.6.126:7234", 29, 0x4b880913},
	{"10.0.1.187:7234", 14, "10.0.6.213:7234", 16, 0x0a4065c2},
}

// TestGoldenCollidingHosts checks rings of hosts whose replica points collide, against
// Ringpop's: each pair alone and all twelve hosts together, with 100 points each, for the
// colliding replica strings as keys and shard keys "1" … "4096" (AT-RCP-12).
func TestGoldenCollidingHosts(t *testing.T) {
	skip32(t)
	var all, keys []string
	for _, c := range collidingHosts {
		ha := farm.Fingerprint32([]byte(c.a + strconv.Itoa(c.ai)))
		if hb := farm.Fingerprint32([]byte(c.b + strconv.Itoa(c.bi))); ha != hb || ha != c.hash {
			t.Fatalf("%s point %d and %s point %d hash to %#08x and %#08x, want one hash", c.a, c.ai, c.b, c.bi, ha, hb)
		}
		all = append(all, c.a, c.b)
		keys = append(keys, c.a+strconv.Itoa(c.ai), c.b+strconv.Itoa(c.bi))
	}
	for k := 1; k <= 4096; k++ {
		keys = append(keys, strconv.Itoa(k))
	}
	rings := [][]string{all}
	for _, c := range collidingHosts {
		rings = append(rings, []string{c.a, c.b}, []string{c.b, c.a})
	}
	for _, addrs := range rings {
		ref := NewRefRing(ringcompat.DefaultReplicaPoints, addrs)
		r := ringcompat.New(ringcompat.DefaultReplicaPoints, ringMembers(addrs))
		for _, key := range keys {
			if got, want := r.LookupN(key, 3), ref.LookupN(key, 3); !slices.Equal(got, want) {
				t.Fatalf("seed none, members %q, R %d: LookupN(%q, 3) = %q, Ringpop %q", addrs, ringcompat.DefaultReplicaPoints, key, got, want)
			}
		}
	}
}
