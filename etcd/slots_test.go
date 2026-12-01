// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
)

// claim calls ClaimSlot and fails the test unless it returns want.
func claim(t testing.TB, s *Store, holder string, want int) {
	t.Helper()
	if got, err := s.ClaimSlot(t.Context(), holder); err != nil || got != want {
		t.Fatalf("ClaimSlot(%q) = %d, %v, want %d, nil", holder, got, err, want)
	}
}

// wantNoSlot checks that ClaimSlot of holder returns -1 and the error want, which matches
// tenure.ErrNoSlot.
func wantNoSlot(t testing.TB, s *Store, holder, want string) {
	t.Helper()
	got, err := s.ClaimSlot(t.Context(), holder)
	if got != -1 || errText(err) != want || !errors.Is(err, tenure.ErrNoSlot) {
		t.Fatalf("ClaimSlot(%q) = %d, %s, want -1, %s matching tenure.ErrNoSlot", holder, got, errText(err), want)
	}
}

// setSlots calls SetSlots and fails the test unless it returns nil.
func setSlots(t testing.TB, s *Store, count int) {
	t.Helper()
	if err := s.SetSlots(t.Context(), count); err != nil {
		t.Fatalf("SetSlots(%d) = %v, want nil", count, err)
	}
}

// wantSlots fails the test unless Slots returns count and holders.
func wantSlots(t testing.TB, s *Store, count int, holders ...string) {
	t.Helper()
	gotCount, got, err := s.Slots(t.Context())
	if err != nil || gotCount != count || !slices.Equal(got, holders) {
		t.Fatalf("Slots() = %d, %q, %v, want %d, %q, nil", gotCount, got, err, count, holders)
	}
}

// wantSlotKey fails the test unless slot n's key names holder on lease; holder "" means absent.
func (e *testEtcd) wantSlotKey(t testing.TB, step string, n int, holder string, lease clientv3.LeaseID) {
	t.Helper()
	kv := e.get(t, slotKey(e.prefix, n))
	got, l := "", clientv3.NoLease
	if kv != nil {
		got, l = string(kv.Value), clientv3.LeaseID(kv.Lease)
	}
	if got != holder || l != lease {
		t.Errorf("%s: slot key %d = %q on lease %016x, want %q on %016x", step, n, got, int64(l), holder, int64(lease))
	}
}

// TestATETC12CloseSession checks ETC-140 with slots: closing a session revokes its lease, which
// removes its session, holder and slot keys, and clears both of its records, keeping both term
// keys with their terms; another holder's record and slot stay; the shard and the slot are free
// at once; and the closed holder can claim nothing. The acceptance test's steps were written from
// the issue's text: the original text is unavailable.
func TestATETC12CloseSession(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	lease, leaseB := e.sessionLease(t, "a/1"), e.sessionLease(t, "b/1")
	setSlots(t, s, 3)
	t0 := acquire(t, s, "a/1", "x", 0)
	t1 := acquire(t, s, "a/1", "y", 1)
	tb := acquire(t, s, "b/1", "x", 2)
	claim(t, s, "a/1", 0)
	claim(t, s, "b/1", 1)
	e.wantSlotKey(t, "claimed", 0, "a/1", lease)
	r0, r1, rb := e.holding(t, "x", 0), e.holding(t, "y", 1), e.holding(t, "x", 2)

	rec.reset()
	if err := s.CloseSession(ctx, "a/1"); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "close", rec, "KV.Get", "Lease.Revoke", "KV.Get", "KV.Txn")
	e.wantGone(t, "a/1", lease)
	e.wantKeys(t, "close", "x", 0, "", clientv3.NoLease, clearedValue(t0))
	e.wantKeys(t, "close", "y", 1, "", clientv3.NoLease, clearedValue(t1))
	e.wantSlotKey(t, "close", 0, "", clientv3.NoLease)
	for _, r := range []struct {
		before tenure.Holding
		space  string
		shard  int
	}{{r0, "x", 0}, {r1, "y", 1}} {
		got := e.holding(t, r.space, r.shard)
		if got.Holder != "" || got.Term != r.before.Term || got.Version <= r.before.Version {
			t.Errorf("record %s/%d after the close %+v, want no holder at term %d, version above %d", r.space, r.shard, got, r.before.Term, r.before.Version)
		}
	}
	if got := e.holding(t, "x", 2); got != rb {
		t.Errorf("b/1's record after the close %+v, want %+v", got, rb)
	}
	e.wantKeys(t, "b/1's record", "x", 2, rv(tb, "b/1"), leaseB, rv(tb, "b/1"))
	e.wantSlotKey(t, "b/1's slot", 1, "b/1", leaseB)
	wantSlots(t, s, 3, "", "b/1", "")

	// Free at once for others; the closed holder can claim nothing.
	keepAlive(t, s, "c/1", T)
	if got := acquire(t, s, "c/1", "x", 0); got <= t0 {
		t.Errorf("term after the close %d, want above %d", got, t0)
	}
	claim(t, s, "c/1", 0)
	rec.reset()
	got, err := s.ClaimSlot(ctx, "a/1")
	if got != -1 {
		t.Errorf("ClaimSlot(a/1) after the close = %d, want -1", got)
	}
	wantLost(t, "ClaimSlot(a/1) after the close", err, `etcd: session "a/1" ended: tenure: session lost`)
	wantRequests(t, "ClaimSlot(a/1) after the close", rec)
}

// TestATETC13Slots checks ETC-300 and ETC-310: SetSlots puts the count with no lease; Slots reads
// the count and the slot keys in one transaction, returns 0, nil, nil with no count or a count
// of 0, lists the holder of each slot below the count and ignores slot keys at or above it and
// keys outside the layout; a malformed value fails; and the slot methods check their arguments
// with no request, returning slot -1. The acceptance test's steps were written from the issue's
// text: the original text is unavailable.
func TestATETC13Slots(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)

	wantSlots(t, s, 0)
	wantRequests(t, "Slots with no count", rec, "KV.Txn")
	rec.reset()
	setSlots(t, s, 3)
	wantRequests(t, "SetSlots", rec, "KV.Put")
	if kv := e.get(t, slotsKey(e.prefix)); kv == nil || string(kv.Value) != "3" || kv.Lease != 0 {
		t.Fatalf("P/slots = %v, want 3 with no lease", kv)
	}
	wantSlots(t, s, 3, "", "", "")

	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	claim(t, s, "a/1", 0)
	claim(t, s, "b/1", 1)
	e.put(t, slotKey(e.prefix, 5), "z/1")
	e.put(t, slotPrefix(e.prefix)+"junk", "zzz")
	e.put(t, slotPrefix(e.prefix)+"07", "zzz")
	rec.reset()
	wantSlots(t, s, 3, "a/1", "b/1", "")
	wantRequests(t, "Slots", rec, "KV.Txn")
	setSlots(t, s, 6)
	wantSlots(t, s, 6, "a/1", "b/1", "", "", "", "z/1")
	setSlots(t, s, 1)
	wantSlots(t, s, 1, "a/1")
	setSlots(t, s, 0)
	wantSlots(t, s, 0)
	setSlots(t, s, maxSlots)
	if n, holders, err := s.Slots(ctx); err != nil || n != maxSlots || len(holders) != maxSlots || holders[5] != "z/1" {
		t.Errorf("Slots() with %d slots = %d, %d holders, %v", maxSlots, n, len(holders), err)
	}

	// Malformed values fail.
	e.put(t, slotsKey(e.prefix), "x")
	_, _, err := s.Slots(ctx)
	wantErr(t, "malformed count", err, fmt.Sprintf(`etcd: key %s: invalid value "x"`, slotsKey(e.prefix)))
	got, err := s.ClaimSlot(ctx, "a/1")
	if got != -1 {
		t.Errorf("ClaimSlot with a malformed count = %d, want -1", got)
	}
	wantErr(t, "ClaimSlot with a malformed count", err, fmt.Sprintf(`etcd: key %s: invalid value "x"`, slotsKey(e.prefix)))
	e.put(t, slotsKey(e.prefix), "10001")
	_, _, err = s.Slots(ctx)
	wantErr(t, "count above the limit", err, fmt.Sprintf(`etcd: key %s: invalid value "10001"`, slotsKey(e.prefix)))
	setSlots(t, s, 2)
	e.put(t, slotKey(e.prefix, 1), "/1")
	_, _, err = s.Slots(ctx)
	wantErr(t, "malformed holder", err, fmt.Sprintf(`etcd: key %s: invalid value "/1"`, slotKey(e.prefix, 1)))

	// Arguments: no request, slot -1.
	off := &recorder{}
	o := NewStore(offlineClient(off), "/g")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	claimErr := func(slot int, err error) error {
		if slot != -1 {
			t.Errorf("ClaimSlot returned slot %d with %v, want -1", slot, err)
		}
		return err
	}
	slotsErr := func(n int, holders []string, err error) error {
		if n != 0 || holders != nil {
			t.Errorf("Slots returned %d, %q with %v, want 0, nil", n, holders, err)
		}
		return err
	}
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"SetSlots canceled", o.SetSlots(canceled, -1), "context canceled"},
		{"SetSlots config", NewStore(nil, "/g").SetSlots(ctx, -1), "etcd: nil client"},
		{"SetSlots negative", o.SetSlots(ctx, -1), "etcd: SetSlots: invalid slot count -1: is negative"},
		{"SetSlots above", o.SetSlots(ctx, 10001), "etcd: SetSlots: invalid slot count 10001: is above 10000"},
		{"ClaimSlot canceled", claimErr(o.ClaimSlot(canceled, "")), "context canceled"},
		{"ClaimSlot config", claimErr(NewStore(offlineClient(off), "").ClaimSlot(ctx, "")), `etcd: invalid prefix "": is empty`},
		{"ClaimSlot holder", claimErr(o.ClaimSlot(ctx, "")), `etcd: ClaimSlot: invalid holder "": is empty`},
		{"ClaimSlot member", claimErr(o.ClaimSlot(ctx, "/1")), `etcd: ClaimSlot: invalid holder "/1": member ID "" is empty`},
		{"ReleaseSlot canceled", o.ReleaseSlot(canceled, "", -1), "context canceled"},
		{"ReleaseSlot holder", o.ReleaseSlot(ctx, "", -1), `etcd: ReleaseSlot: invalid holder "": is empty`},
		{"ReleaseSlot negative", o.ReleaseSlot(ctx, "m/1", -1), "etcd: ReleaseSlot: invalid slot -1: is negative"},
		{"ReleaseSlot above", o.ReleaseSlot(ctx, "m/1", 10000), "etcd: ReleaseSlot: invalid slot 10000: is above 9999"},
		{"Slots canceled", slotsErr(o.Slots(canceled)), "context canceled"},
		{"Slots config", slotsErr(NewStore(offlineClient(off), "/g/").Slots(ctx)), `etcd: invalid prefix "/g/": ends with "/"`},
	}
	for _, tt := range tests {
		if got := errText(tt.err); got != tt.want {
			t.Errorf("%s = %s, want %s", tt.name, got, tt.want)
		}
	}
	if n := off.count(); n != 0 {
		t.Errorf("%d requests sent, want 0: %q", n, off.names())
	}
}

// TestATETC14ClaimSlot checks ETC-320: ClaimSlot claims the lowest free slot with the holder's
// session lease, returns the holder's own slot with one read, refuses a holder whose only slot
// is at or above the count and a full table with slot -1 and tenure.ErrNoSlot, needs a live
// session, waits for a slot key whose lease has under a second left, and claims with a
// transaction that fails when the count or a slot key changed: injected slot-key writes make it
// give up after 10 transactions, and of three concurrent claims on two slots two get distinct
// slots and one tenure.ErrNoSlot, in each of 20 rounds. The acceptance test's steps were written
// from the issue's text: the original text is unavailable.
func TestATETC14ClaimSlot(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	for _, h := range []string{"a/1", "b/1", "c/1", "d/1"} {
		keepAlive(t, s, h, T)
	}
	leaseA := e.sessionLease(t, "a/1")

	// No count: no slot.
	wantNoSlot(t, s, "a/1", "etcd: no free slot among 0: tenure: no free slot")
	setSlots(t, s, 2)
	rec.reset()
	claim(t, s, "a/1", 0)
	wantRequests(t, "claim", rec, "KV.Txn", "KV.Txn")
	e.wantSlotKey(t, "claim", 0, "a/1", leaseA)
	rec.reset()
	claim(t, s, "a/1", 0)
	wantRequests(t, "own slot", rec, "KV.Txn")
	claim(t, s, "b/1", 1)

	// Full: every lease lives, so ClaimSlot asks about each once and refuses.
	rec.reset()
	wantNoSlot(t, s, "c/1", "etcd: no free slot among 2: tenure: no free slot")
	wantRequests(t, "full", rec, "KV.Txn", "Lease.TimeToLive", "Lease.TimeToLive")

	// The lowest free slot, also below higher held ones.
	release := func(holder string, slot int) {
		t.Helper()
		if err := s.ReleaseSlot(ctx, holder, slot); err != nil {
			t.Fatalf("ReleaseSlot(%q, %d) = %v", holder, slot, err)
		}
	}
	setSlots(t, s, 4)
	claim(t, s, "c/1", 2)
	release("a/1", 0)
	claim(t, s, "d/1", 0)
	wantSlots(t, s, 4, "d/1", "b/1", "c/1", "")

	// Retired: a holder whose only slot is at or above the count.
	setSlots(t, s, 2)
	wantNoSlot(t, s, "c/1", `etcd: "c/1" holds slot 2, at or above the count 2: tenure: no free slot`)
	release("d/1", 0)
	wantNoSlot(t, s, "c/1", `etcd: "c/1" holds slot 2, at or above the count 2: tenure: no free slot`)
	claim(t, s, "a/1", 0)

	// A lost session: -1 and tenure.ErrSessionLost.
	got, err := s.ClaimSlot(ctx, "n/1")
	if got != -1 {
		t.Errorf("ClaimSlot(n/1) = %d, want -1", got)
	}
	wantLost(t, "ClaimSlot(n/1)", err, `etcd: session "n/1" lost: no session key: tenure: session lost`)

	// The count changes between the read and the commit: the claim reads again and refuses.
	release("b/1", 1)
	once := sync.Once{}
	rec.onRequest(func(r request) {
		if r.name == "KV.Txn" && len(r.then) > 0 && r.then[0].IsPut() {
			once.Do(func() { e.put(t, slotsKey(e.prefix), "1") })
		}
	})
	rec.reset()
	wantNoSlot(t, s, "d/1", "etcd: no free slot among 1: tenure: no free slot")
	rec.onRequest(nil)
	if names := rec.names(); len(names) < 3 || names[0] != "KV.Txn" || names[1] != "KV.Txn" || names[2] != "KV.Txn" {
		t.Errorf("claim across a count change: requests %q, want a read, a failed commit, a read, ...", names)
	}
	e.wantSlotKey(t, "claim across a count change", 1, "", clientv3.NoLease)

	// Conflicts: a slot-key write before each commit; 10 transactions, then an error.
	setSlots(t, s, 2)
	injected := e.injectBeforeCommit(t, rec, slotKey(e.prefix, 9), "z/1")
	rec.reset()
	got, err = s.ClaimSlot(ctx, "d/1")
	rec.onRequest(nil)
	if got != -1 {
		t.Errorf("ClaimSlot with conflicts = %d, want -1", got)
	}
	wantErr(t, "conflicts", err, "etcd: ClaimSlot: 10 conflicting transactions")
	if n := rec.count(); n != 20 {
		t.Errorf("conflicts: %d requests, want 20: %q", n, rec.names())
	}
	if n := injected(); n != 10 {
		t.Errorf("conflicts: %d slot-key writes injected, want 10", n)
	}
	e.wantSlotKey(t, "conflicts", 1, "", clientv3.NoLease)
	claim(t, s, "d/1", 1)

	// A slot key whose lease has under a second left: ClaimSlot waits for it to go.
	short, err := e.raw.Grant(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	release("d/1", 1)
	e.put(t, slotKey(e.prefix, 1), "z/2", clientv3.WithLease(short.ID))
	for {
		if ttl, _ := e.ttl(t, short.ID); ttl <= 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	keepAlive(t, s, "b/1", T)
	start := time.Now()
	claim(t, s, "b/1", 1)
	if d := time.Since(start); d > expiryWait {
		t.Errorf("the waiting claim took %v, want at most %v", d, expiryWait)
	}

	// Races: three holders on two Stores claim two slots, 20 rounds.
	p := newEtcd(t)
	c1, _ := p.client(t)
	c2, _ := p.client(t)
	s1, s2 := NewStore(c1, p.prefix), NewStore(c2, p.prefix)
	holders := []string{"r1/1", "r2/1", "r3/1"}
	stores := []*Store{s1, s2, s1}
	for i, h := range holders {
		keepAlive(t, stores[i], h, T)
	}
	setSlots(t, s1, 2)
	for round := range 20 {
		var wg sync.WaitGroup
		slots := make([]int, len(holders))
		errs := make([]error, len(holders))
		begin := make(chan struct{})
		for i, h := range holders {
			wg.Go(func() {
				<-begin
				slots[i], errs[i] = stores[i].ClaimSlot(ctx, h)
			})
		}
		close(begin)
		wg.Wait()
		var won []int
		refused := 0
		for i := range holders {
			switch {
			case errs[i] == nil:
				won = append(won, slots[i])
			case errors.Is(errs[i], tenure.ErrNoSlot) && slots[i] == -1:
				refused++
			default:
				t.Fatalf("round %d: ClaimSlot(%s) = %d, %v", round, holders[i], slots[i], errs[i])
			}
		}
		slices.Sort(won)
		if !slices.Equal(won, []int{0, 1}) || refused != 1 {
			t.Fatalf("round %d: slots %v and %d refusals, want [0 1] and 1", round, won, refused)
		}
		for i, h := range holders {
			if errs[i] == nil {
				if err := stores[i].ReleaseSlot(ctx, h, slots[i]); err != nil {
					t.Fatal(err)
				}
			}
		}
		if round%4 == 3 {
			for i, h := range holders {
				keepAlive(t, stores[i], h, T)
			}
		}
	}
}

// TestATETC15ReleaseSlot checks ETC-330: ReleaseSlot deletes a slot key that names the holder,
// with one transaction, freeing the slot at once; it leaves another holder's slot key, also one
// of another incarnation of the member, and a free slot as they are and returns nil, without
// looking at sessions. The acceptance test's steps were written from the issue's text: the
// original text is unavailable.
func TestATETC15ReleaseSlot(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	leaseA := e.sessionLease(t, "a/1")
	setSlots(t, s, 3)
	claim(t, s, "a/1", 0)
	before := e.get(t, slotKey(e.prefix, 0))

	rec.reset()
	for _, r := range []struct {
		holder string
		slot   int
	}{{"b/1", 0}, {"a/2", 0}, {"a", 0}, {"a/1", 1}, {"a/1", 2}, {"a/1", 9999}} {
		if err := s.ReleaseSlot(ctx, r.holder, r.slot); err != nil {
			t.Errorf("ReleaseSlot(%q, %d) = %v, want nil", r.holder, r.slot, err)
		}
	}
	wantRequests(t, "no match", rec, "KV.Txn", "KV.Txn", "KV.Txn", "KV.Txn", "KV.Txn", "KV.Txn")
	if kv := e.get(t, slotKey(e.prefix, 0)); kv == nil || kv.ModRevision != before.ModRevision {
		t.Errorf("slot key 0 after non-matching releases = %v, want it unchanged", kv)
	}
	for _, n := range []int{1, 2, 9999} {
		e.wantSlotKey(t, "free slot", n, "", clientv3.NoLease)
	}
	e.wantSlotKey(t, "no match", 0, "a/1", leaseA)

	rec.reset()
	if err := s.ReleaseSlot(ctx, "a/1", 0); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "match", rec, "KV.Txn")
	e.wantSlotKey(t, "match", 0, "", clientv3.NoLease)
	wantSlots(t, s, 3, "", "", "")
	claim(t, s, "b/1", 0)

	// ReleaseSlot does not look at sessions: b/1, replaced by b/2 in another Store, releases
	// a slot key that names it.
	co, _ := e.client(t)
	keepAlive(t, NewStore(co, e.prefix), "b/2", T)
	e.put(t, slotKey(e.prefix, 2), "b/1")
	rec.reset()
	if err := s.ReleaseSlot(ctx, "b/1", 2); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "release by an ended holder", rec, "KV.Txn")
	e.wantSlotKey(t, "release by an ended holder", 2, "", clientv3.NoLease)
	if err := s.ReleaseSlot(ctx, "b/1", 2); err != nil {
		t.Errorf("a second ReleaseSlot = %v, want nil", err)
	}
}

// TestATETC22NewIncarnation checks ETC-110 with records and slots: a new incarnation's session
// revokes the old one's lease, which removes the old one's session, holder and slot keys while
// its term key stays naming it; another holder then takes its shard and its slot at once; the
// old incarnation is lost, then ended with no request, and the new one works. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATETC22NewIncarnation(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	c, rec := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, s, "b/1", T)
	old := e.sessionLease(t, "a/1")
	setSlots(t, s, 1)
	t1 := acquire(t, s, "a/1", "x", 0)
	claim(t, s, "a/1", 0)
	wantHeld(t, s, "b/1", 0, "a/1", T.RetryPeriod)
	wantNoSlot(t, s, "b/1", "etcd: no free slot among 1: tenure: no free slot")
	before := e.holding(t, "x", 0)

	co, _ := e.client(t)
	o := NewStore(co, e.prefix)
	keepAlive(t, o, "a/2", T)
	e.wantGone(t, "a/1", old)
	e.wantKeys(t, "a/2 opened", "x", 0, "", clientv3.NoLease, rv(t1, "a/1"))
	e.wantSlotKey(t, "a/2 opened", 0, "", clientv3.NoLease)
	if got := e.holding(t, "x", 0); got != before {
		t.Errorf("record after a/2 opened %+v, want %+v", got, before)
	}

	// Another holder takes both at once.
	rec.reset()
	if t2 := acquire(t, s, "b/1", "x", 0); t2 <= t1 {
		t.Errorf("term after the takeover %d, want above %d", t2, t1)
	}
	claim(t, s, "b/1", 0)
	wantRequests(t, "takeover", rec, "KV.Txn", "KV.Txn", "KV.Txn", "KV.Txn")

	// The old incarnation is lost, then ended with no request.
	rec.reset()
	_, err := s.Acquire(ctx, "a/1", "y", 0)
	wantLost(t, "Acquire(a/1)", err, fmt.Sprintf(`etcd: session "a/1" lost: lease %016x not found: tenure: session lost`, int64(old)))
	wantRequests(t, "Acquire(a/1)", rec, "KV.Txn")
	rec.reset()
	slot, err := s.ClaimSlot(ctx, "a/1")
	if slot != -1 {
		t.Errorf("ClaimSlot(a/1) = %d, want -1", slot)
	}
	wantLost(t, "ClaimSlot(a/1)", err, `etcd: session "a/1" ended: tenure: session lost`)
	wantLost(t, "KeepAlive(a/1)", s.KeepAlive(ctx, "a/1", T), `etcd: session "a/1" ended: tenure: session lost`)
	wantRequests(t, "a/1 ended", rec)

	// A Store that knew a/1 only by adoption finds its lease gone at ClaimSlot.
	ca, _ := e.client(t)
	adopter := NewStore(ca, e.prefix)
	keepAlive(t, o, "c/1", T)
	leaseC := e.sessionLease(t, "c/1")
	acquire(t, adopter, "c/1", "z", 0)
	keepAlive(t, o, "c/2", T)
	slot, err = adopter.ClaimSlot(ctx, "c/1")
	if slot != -1 {
		t.Errorf("ClaimSlot(c/1) = %d, want -1", slot)
	}
	wantLost(t, "ClaimSlot(c/1) after c/2 opened", err, fmt.Sprintf(`etcd: session "c/1" lost: lease %016x not found: tenure: session lost`, int64(leaseC)))

	// The new incarnation works.
	wantHeld(t, o, "a/2", 0, "b/1", T.RetryPeriod)
	setSlots(t, o, 2)
	claim(t, o, "a/2", 1)
}
