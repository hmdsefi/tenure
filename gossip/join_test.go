// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"context"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure/gossip"
)

// silentTCP is memberlist's TCPTimeout in the tests of this file: long enough that a join which
// waits for an address that never answers is clearly slower than viewBound.
const silentTCP = 3 * time.Second

// viewBound is how long a new member may take, from the start of Join, to see every member the
// others see when at least one seed answers. Join waits at most ProbeTimeout (50ms in fastTune)
// after the first answer; the rest is room for loaded CI runners under the race detector.
const viewBound = time.Second

// silentTune is fastTune with silentTCP.
func silentTune(c *memberlist.Config) {
	fastTune(c)
	c.TCPTimeout = silentTCP
}

// silentAddr returns an address of 127.0.0.1 that completes TCP handshakes and never answers,
// like the address of a deleted pod whose connections are neither accepted nor reset: the
// kernel queues the connections and nobody reads them. It is closed when the test ends.
func silentAddr(t *testing.T, port int) string {
	t.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen on %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return addr
}

// TestJoinNotHeldBySilentSeeds checks that Join returns once a seed answers, with that seed's
// members in the view, while other seeds have not answered yet: memberlist's Join contacts the
// addresses one after the other and waits up to TCPTimeout for each.
func TestJoinNotHeldBySilentSeeds(t *testing.T) {
	cfg := testConfig()
	cfg.Tune = silentTune
	a := newMembership(t, cfg)
	mustJoin(t, a, member("m0"))
	cfg = testConfig(a.GossipAddr())
	cfg.Tune = silentTune
	b := newMembership(t, cfg)
	mustJoin(t, b, member("m1"))
	waitView(t, mustWatch(t, a), "m0 and m1 on m0", hasIDs("m0", "m1"))

	ports := holdPorts(t, 2)
	var seeds []string
	for _, p := range ports {
		p.release()
		seeds = append(seeds, silentAddr(t, p.port))
	}
	seeds = append(seeds, a.GossipAddr())
	cfg = testConfig(seeds...)
	cfg.Tune = silentTune
	c := newMembership(t, cfg)
	start := time.Now()
	mustJoin(t, c, member("m2"))
	if took := time.Since(start); took > viewBound {
		t.Errorf("Join through two silent seeds and one that answers took %v, want at most %v", took, viewBound)
	}
	if v := latest(t, mustWatch(t, c)); !hasIDs("m0", "m1", "m2")(v) {
		t.Errorf("view after Join = %s, want m0, m1 and m2", describe(v))
	}
}

// TestRollingReplacement replaces each of three members in turn, as a rolling deploy does: a
// new member joins, then an old one leaves and its address goes silent. Every member has the
// addresses of all six as seeds, as a headless Kubernetes Service that publishes not-ready
// addresses lists them. Each new member must see every member that the others see within
// viewBound of the start of its Join.
func TestRollingReplacement(t *testing.T) {
	const n = 3
	ports := holdPorts(t, 2*n)
	addrs := make([]string, 2*n)
	for i, p := range ports {
		addrs[i] = net.JoinHostPort("127.0.0.1", strconv.Itoa(p.port))
	}
	config := func(i int) gossip.Config {
		cfg := testConfig(addrs...)
		cfg.BindAddr = addrs[i]
		cfg.Tune = silentTune
		return cfg
	}
	ids := func(i int) string {
		if i < n {
			return "old" + strconv.Itoa(i)
		}
		return "new" + strconv.Itoa(i-n)
	}

	// The old members form the cluster.
	members := make([]*gossip.Membership, 2*n)
	for i := range n {
		ports[i].release()
		members[i] = newMembership(t, config(i))
		mustJoin(t, members[i], member(ids(i)))
	}
	alive := []string{ids(0), ids(1), ids(2)}
	waitView(t, mustWatch(t, members[0]), "the old members", hasIDs(alive...))

	for i := range n {
		// A new member joins.
		j := n + i
		ports[j].release()
		members[j] = newMembership(t, config(j))
		w := mustWatch(t, members[j])
		latest(t, w) // the Version-1 view
		alive = append(alive, ids(j))
		slices.Sort(alive)
		want := slices.Clone(alive)
		start := time.Now()
		mustJoin(t, members[j], member(ids(j)))
		v := waitView(t, w, "every member on "+ids(j), hasIDs(want...))
		if took := time.Since(start); took > viewBound {
			t.Errorf("%s saw %s after %v, want at most %v", ids(j), describe(v), took, viewBound)
		}

		// An old member leaves, and its address goes silent.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := members[i].Leave(ctx); err != nil {
			t.Fatalf("Leave(%s) = %v", ids(i), err)
		}
		cancel()
		silentAddr(t, ports[i].port)
		alive = slices.DeleteFunc(alive, func(id string) bool { return id == ids(i) })
		waitView(t, mustWatch(t, members[j]), ids(i)+" gone on "+ids(j), hasIDs(alive...))
	}
}

// TestJoinThroughHostName checks that Join resolves a host name among Seeds, with and without a
// node name before it, and joins through the member at one of its addresses.
func TestJoinThroughHostName(t *testing.T) {
	a := newMembership(t, testConfig())
	mustJoin(t, a, member("m0"))
	_, port, err := net.SplitHostPort(a.GossipAddr())
	if err != nil {
		t.Fatal(err)
	}
	for i, seed := range []string{net.JoinHostPort("localhost", port), "m0/" + net.JoinHostPort("localhost", port)} {
		id := "m" + strconv.Itoa(i+1)
		b := newMembership(t, testConfig(seed))
		mustJoin(t, b, member(id))
		if v := latest(t, mustWatch(t, b)); !slices.Contains(viewIDs(v), "m0") {
			t.Errorf("view after Join through %q = %s, want m0 in it", seed, describe(v))
		}
	}
}
