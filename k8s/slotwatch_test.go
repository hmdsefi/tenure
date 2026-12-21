// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package k8s

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// slotRec is a tenure.Store and tenure.SlotStore over an Adapter that records when its
// ClaimSlot and ReleaseSlot calls start and end, and what they return.
type slotRec struct {
	*Adapter

	mu     sync.Mutex
	claims []slotCall
	freed  []slotCall
}

// slotCall is one recorded ClaimSlot or ReleaseSlot call.
type slotCall struct {
	start, end time.Time
	slot       int
	err        error
}

func (r *slotRec) ClaimSlot(ctx context.Context, holder string) (int, error) {
	start := time.Now()
	slot, err := r.Adapter.ClaimSlot(ctx, holder)
	r.mu.Lock()
	r.claims = append(r.claims, slotCall{start: start, end: time.Now(), slot: slot, err: err})
	r.mu.Unlock()
	return slot, err
}

func (r *slotRec) ReleaseSlot(ctx context.Context, holder string, slot int) error {
	start := time.Now()
	err := r.Adapter.ReleaseSlot(ctx, holder, slot)
	r.mu.Lock()
	r.freed = append(r.freed, slotCall{start: start, end: time.Now(), slot: slot, err: err})
	r.mu.Unlock()
	return err
}

// calls returns the recorded claims and releases.
func (r *slotRec) calls() (claims, freed []slotCall) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]slotCall(nil), r.claims...), append([]slotCall(nil), r.freed...)
}

// pollingSlots is a slotRec whose store is no tenure.SlotWatcher: it hides WatchSlots and every
// other method of the Adapter but those of tenure.Store and tenure.SlotStore.
type pollingSlots struct{ r *slotRec }

func (p pollingSlots) KeepAlive(ctx context.Context, h string, t core.Timing) error {
	return p.r.KeepAlive(ctx, h, t)
}

func (p pollingSlots) Acquire(ctx context.Context, h, space string, shard int) (core.Term, error) {
	return p.r.Acquire(ctx, h, space, shard)
}

func (p pollingSlots) Release(ctx context.Context, h, space string, shard int, term core.Term) error {
	return p.r.Release(ctx, h, space, shard, term)
}

func (p pollingSlots) Confirm(ctx context.Context, h, space string, shard int, term core.Term) (tenure.Holding, error) {
	return p.r.Confirm(ctx, h, space, shard, term)
}

func (p pollingSlots) CloseSession(ctx context.Context, h string) error {
	return p.r.CloseSession(ctx, h)
}

func (p pollingSlots) Holdings(ctx context.Context, space string) ([]tenure.Holding, error) {
	return p.r.Holdings(ctx, space)
}

func (p pollingSlots) ClaimSlot(ctx context.Context, h string) (int, error) {
	return p.r.ClaimSlot(ctx, h)
}

func (p pollingSlots) ReleaseSlot(ctx context.Context, h string, slot int) error {
	return p.r.ReleaseSlot(ctx, h, slot)
}

func (p pollingSlots) Slots(ctx context.Context) (int, []string, error) { return p.r.Slots(ctx) }

func (p pollingSlots) SetSlots(ctx context.Context, count int) error { return p.r.SetSlots(ctx, count) }

// TestSlotHandoverOnRelease runs three nodes on Adapters of one group with two slots: n1 holds
// slot 0, n2 slot 1, and n3 waits as a standby that claims every RetryPeriod. Right after one
// of n3's claims fails, n1 drains and releases slot 0. Over the Adapter, a tenure.SlotWatcher, n3
// claims slot 0 and n2 routes slot 0's shards to n3 within a fifth of RetryPeriod of the release,
// long before n3's next claim on the cadence. Over the same Adapter without WatchSlots, n3 claims
// only at its next tick, at least RetryPeriod after the failed claim.
func TestSlotHandoverOnRelease(t *testing.T) {
	for _, watch := range []bool{true, false} {
		name := "watch"
		if !watch {
			name = "poll"
		}
		t.Run(name, func(t *testing.T) {
			client := newFake()
			run := func(ctx context.Context, _ *tenure.Shard) error { <-ctx.Done(); return nil }
			recs := map[string]*slotRec{}
			nodes := map[string]*tenure.Node{}
			startNode := func(id string) {
				t.Helper()
				a := fakeAdapter(t, client)
				r := &slotRec{Adapter: a}
				var st tenure.Store = r
				if !watch {
					st = pollingSlots{r}
				}
				n, err := tenure.Start(t.Context(), tenure.Config{
					Self:       tenure.Member{ID: id, Addr: id + ":80"},
					Membership: a,
					Store:      st,
					Timing:     T,
					Slots:      2,
					Spaces:     []tenure.Space{{Name: "orders", Shards: 8, Run: run}},
				})
				if err != nil {
					t.Fatalf("Start(%s) = %v", id, err)
				}
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					if err := n.Close(ctx); err != nil {
						t.Errorf("%s.Close() = %v", id, err)
					}
				})
				recs[id], nodes[id] = r, n
			}
			runHandover(t, startNode, func(id string) []slotCall { c, _ := recs[id].calls(); return c },
				func(id string) []slotCall { _, f := recs[id].calls(); return f }, nodes, watch, T.RetryPeriod)
		})
	}
}

// runHandover runs the handover of TestSlotHandoverOnRelease: startNode starts a node, claims and
// freed return its recorded ClaimSlot and ReleaseSlot calls, nodes holds the started nodes by ID,
// watch says whether the store is a tenure.SlotWatcher, and retry is RetryPeriod.
func runHandover(t *testing.T, startNode func(id string), claims, freed func(id string) []slotCall,
	nodes map[string]*tenure.Node, watch bool, retry time.Duration,
) {
	t.Helper()
	// key returns a key of orders that n routes to the holder of slot.
	key := func(n *tenure.Node, slot int) (string, bool) {
		for i := range 10000 {
			k := "k" + strconv.Itoa(i)
			m, err := n.Route("orders", k)
			if err == nil && m.Slot == slot {
				return k, true
			}
		}
		return "", false
	}
	const wait = 10 * time.Second
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(wait)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("%s: not within %v", what, wait)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
	held := func(id string, slot int) func() bool {
		return func() bool {
			for _, c := range claims(id) {
				if c.err == nil && c.slot == slot {
					return true
				}
			}
			return false
		}
	}
	startNode("n1")
	waitFor("n1 claims slot 0", held("n1", 0))
	startNode("n2")
	waitFor("n2 claims slot 1", held("n2", 1))
	var k0 string
	waitFor("n2 routes slot 0", func() bool {
		var ok bool
		k0, ok = key(nodes["n2"], 0)
		return ok
	})
	startNode("n3")
	// Wait for a claim of n3 that fails, and drain n1 right after it: n3's next claim on the
	// cadence is RetryPeriod after it.
	failed := func() (time.Time, bool) {
		cs := claims("n3")
		if len(cs) < 2 || !errors.Is(cs[len(cs)-1].err, tenure.ErrNoSlot) {
			return time.Time{}, false
		}
		return cs[len(cs)-1].start, true
	}
	waitFor("n3 claims twice into a full group", func() bool { _, ok := failed(); return ok })
	n := len(claims("n3"))
	waitFor("n3's next claim", func() bool { return len(claims("n3")) > n })
	last, ok := failed()
	if !ok {
		t.Fatalf("n3's claims = %+v, want them to fail while the group is full", claims("n3"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := nodes["n1"].Drain(ctx); err != nil {
		t.Fatalf("n1.Drain() = %v", err)
	}
	fs := freed("n1")
	if len(fs) == 0 || fs[0].slot != 0 || fs[0].err != nil {
		t.Fatalf("n1's ReleaseSlot calls = %+v, want slot 0", fs)
	}
	released := fs[0].end
	if released.Sub(last) > retry/2 {
		t.Skipf("n1 released slot 0 %v after n3's failed claim, too late to tell a tick from the release", released.Sub(last))
	}
	waitFor("n2 routes slot 0's shards to n3", func() bool {
		m, err := nodes["n2"].Route("orders", k0)
		return err == nil && m.ID == "n3"
	})
	routed := time.Now()
	var claimed time.Time
	for _, c := range claims("n3") {
		if c.err == nil && c.slot == 0 {
			claimed = c.start
			break
		}
	}
	t.Logf("released %v after n3's failed claim; n3 claimed %v and n2 routed %v after the release",
		released.Sub(last), claimed.Sub(released), routed.Sub(released))
	if watch {
		if d := claimed.Sub(released); d > retry/5 {
			t.Errorf("n3 claimed slot 0 %v after n1 released it, want within %v", d, retry/5)
		}
		if d := routed.Sub(released); d > retry/5 {
			t.Errorf("n2 routed slot 0's shards to n3 %v after n1 released slot 0, want within %v", d, retry/5)
		}
		return
	}
	if d := claimed.Sub(last); d < retry-retry/10 {
		t.Errorf("without WatchSlots n3 claimed slot 0 %v after its failed claim, want its next tick, RetryPeriod later", d)
	}
}
