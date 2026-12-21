// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package tenure_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/memstore"
)

// slotWatchingStore is a recStore that is also a tenure.SlotWatcher whose WatchSlots forwards
// to the memstore, unrecorded.
type slotWatchingStore struct{ *recStore }

var _ tenure.SlotWatcher = (*slotWatchingStore)(nil)

func (s *slotWatchingStore) WatchSlots(ctx context.Context) (<-chan struct{}, error) {
	return s.ms.WatchSlots(ctx)
}

// TestSlotHandoverOnRelease runs n1 on slot 0 and n2 on slot 1 of two, and n3 as a standby,
// on one memstore, and drains n1 at T0+3.1s, between the claims of n3 (every RetryPeriod from
// T0+0.7s) and the slot reads of n2 (every RetryPeriod from T0+0.5s). Over a store that is a
// tenure.SlotWatcher, n3 claims slot 0 at T0+3.1s, the instant n1 releases it, and n2 routes
// slot 0's shards to n3 at that instant too. Over the same store without WatchSlots, n3 claims
// at its next tick, T0+4.7s, and n2 routes to n3 only after its read at T0+6.5s.
func TestSlotHandoverOnRelease(t *testing.T) {
	tests := []struct {
		name    string
		watch   bool
		claimAt time.Duration // when n3's claim of slot 0 starts, from T0
		routeAt time.Duration // when n2 first routes slot 0's shards to n3, from T0
	}{
		{"watch", true, 3100 * time.Millisecond, 3100 * time.Millisecond},
		{"poll", false, 4700 * time.Millisecond, 6500 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				check := baseline(t)
				ms := memstore.New(nil)
				g := newGroup(t)
				t0 := time.Now()
				startAt := func(id string, at time.Duration) (*tenure.Node, *recStore, *runLog) {
					t.Helper()
					sleepUntil(t0.Add(at))
					fs := newRecStore(ms)
					var st tenure.Store = fs
					if tt.watch {
						st = &slotWatchingStore{fs}
					}
					runs := &runLog{}
					cfg := nodeConfig(id, g.Absent(id), st, orders(runs.Run))
					cfg.Slots = 2
					n := start(t, context.Background(), cfg)
					synctest.Wait()
					return n, fs, runs
				}
				n1, _, _ := startAt("n1", 0)
				n2, _, _ := startAt("n2", 500*time.Millisecond)
				n3, fs3, runs3 := startAt("n3", 700*time.Millisecond)
				for _, s := range shardsOf(2, 0) {
					wantSlotRoute(t, n2, s, "n1", 0)
				}

				sleepUntil(t0.Add(3100 * time.Millisecond))
				if err := n1.Drain(context.Background()); err != nil {
					t.Fatalf("n1.Drain() = %v, want nil", err)
				}
				if d := time.Since(t0); d != 3100*time.Millisecond {
					t.Fatalf("n1.Drain returned at T0+%v, want T0+3.1s", d)
				}

				// Step through time until n2 routes slot 0's shards to n3.
				routeAt := time.Duration(-1)
				for time.Since(t0) < 10*time.Second {
					synctest.Wait()
					m, err := n2.Route("orders", keyOf(shardsOf(2, 0)[0]))
					if err == nil && m.ID == "n3" {
						routeAt = time.Since(t0)
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				if routeAt != tt.routeAt {
					t.Errorf("n2 routes slot 0's shards to n3 from T0+%v, want T0+%v", routeAt, tt.routeAt)
				}
				var claimAt time.Duration = -1
				for _, c := range fs3.Calls("ClaimSlot") {
					if c.Err == nil && resultAt[int](c.Result, 0) == 0 {
						claimAt = c.Start.Sub(t0)
						break
					}
				}
				if claimAt != tt.claimAt {
					t.Errorf("n3 claims slot 0 at T0+%v, want T0+%v (calls %v)", claimAt, tt.claimAt, fs3.Calls("ClaimSlot"))
				}
				// The claim the release brings forward takes the place of the next one on the
				// cadence: n3 claims at T0+0.7s and T0+2.7s into a full group, which writes
				// nothing, and then once for slot 0. Without the watch, n3's slot read at T0+4.7s
				// may show slot 0 freed before the answer to the claim on the cadence at that
				// instant is stepped: a second claim may follow at once, which returns the slot n3
				// holds and, by the SlotStore contract, writes nothing.
				var got []time.Duration
				for i, c := range fs3.Calls("ClaimSlot") {
					at := c.Start.Sub(t0)
					if i >= 3 && at == tt.claimAt && c.Err == nil && resultAt[int](c.Result, 0) == 0 {
						continue
					}
					got = append(got, at)
				}
				if want := []time.Duration{700 * time.Millisecond, 2700 * time.Millisecond, tt.claimAt}; !slices.Equal(got, want) {
					t.Errorf("n3's ClaimSlot calls at %v, want %v and repeats of the last", got, want)
				}
				sleepUntil(t0.Add(10 * time.Second))
				synctest.Wait()
				for _, s := range shardsOf(2, 0) {
					wantSlotRoute(t, n2, s, "n3", 0)
					wantSlotRoute(t, n3, s, "n3", 0)
				}
				if got, want := running(runs3), shardsOf(2, 0); !slices.Equal(got, want) {
					t.Errorf("n3 runs %v, want slot-0's %v", got, want)
				}
				closeNode(t, n1)
				closeNode(t, n2)
				closeNode(t, n3)
				check()
			})
		})
	}
}

// flakySlotWatcher is a slotWatchingStore whose first WatchSlots fails and whose second returns
// a channel that closes at once; later calls forward to the memstore.
type flakySlotWatcher struct {
	*recStore

	mu    sync.Mutex
	calls []time.Time
}

var errWatchSlots = errors.New("watch slots failed")

func (s *flakySlotWatcher) WatchSlots(ctx context.Context) (<-chan struct{}, error) {
	s.mu.Lock()
	s.calls = append(s.calls, time.Now())
	n := len(s.calls)
	s.mu.Unlock()
	switch n {
	case 1:
		return nil, errWatchSlots
	case 2:
		ch := make(chan struct{})
		close(ch)
		return ch, nil
	}
	return s.ms.WatchSlots(ctx)
}

// calledAt returns when each WatchSlots call came.
func (s *flakySlotWatcher) calledAt() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

// TestSlotWatchRestarts checks the slot watch after a failure (RUN-215): a failed WatchSlots and
// a channel that closes are each reported as store.failed with Reason "WatchSlots", and
// WatchSlots is called again RetryPeriod later. Each successful call asks for a slot read at
// once, and so does each value of its channel: once the third call has opened the watch, a slot
// released by another client reaches the node's view at once.
func TestSlotWatchRestarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		check := baseline(t)
		ms := memstore.New(nil)
		g := newGroup(t)
		fs := newRecStore(ms)
		st := &flakySlotWatcher{recStore: fs}
		var mu sync.Mutex
		var failed []tenure.Event
		cfg := nodeConfig("n1", g.Absent("n1"), st, orders((&runLog{}).Run))
		cfg.Slots = 2
		cfg.OnEvent = func(e tenure.Event) {
			if e.Kind == tenure.EventStoreFailed {
				mu.Lock()
				failed = append(failed, e)
				mu.Unlock()
			}
		}
		t0 := time.Now()
		n := start(t, context.Background(), cfg)
		sleepUntil(t0.Add(5 * time.Second))
		synctest.Wait()

		var at []time.Duration
		for _, c := range st.calledAt() {
			at = append(at, c.Sub(t0))
		}
		if want := []time.Duration{0, 2 * time.Second, 4 * time.Second}; !slices.Equal(at, want) {
			t.Errorf("WatchSlots calls at %v, want %v", at, want)
		}
		mu.Lock()
		got := slices.Clone(failed)
		mu.Unlock()
		if len(got) != 2 || got[0].Reason != "WatchSlots" || !errors.Is(got[0].Err, errWatchSlots) ||
			got[1].Reason != "WatchSlots" || got[1].Err == nil || got[1].Err.Error() != "tenure: slot watch ended" {
			t.Errorf("store.failed events = %+v, want WatchSlots with %q, then with %q", got, errWatchSlots,
				"tenure: slot watch ended")
		}
		// A read at T0+4s, when the third call opened the watch.
		reads := 0
		for _, c := range fs.Calls("Slots") {
			if c.Start.Sub(t0) == 4*time.Second {
				reads++
			}
		}
		if reads == 0 {
			t.Errorf("Slots calls %v, want one at T0+4s", fs.Calls("Slots"))
		}

		// Another client claims slot 1 at T0+5s: n1's view shows it at once.
		other := "n9/000102030405060708090a0b0c0d0e0f"
		if err := ms.KeepAlive(context.Background(), other, core.DefaultTiming); err != nil {
			t.Fatalf("KeepAlive(%s) = %v, want nil", other, err)
		}
		if s, err := ms.ClaimSlot(context.Background(), other); err != nil || s != 1 {
			t.Fatalf("ClaimSlot(%s) = %d, %v, want 1, nil", other, s, err)
		}
		synctest.Wait()
		if v := published(t, n); v.SlotHolders[1] != other {
			t.Errorf("n1's view at T0+%v has SlotHolders %q, want slot 1 held by %s", time.Since(t0), v.SlotHolders, other)
		}
		closeNode(t, n)
		check()
	})
}
