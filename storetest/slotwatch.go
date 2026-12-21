// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package storetest

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/hmdsefi/tenure"
)

// The SlotWatch cases check tenure.SlotWatcher: after each slot write committed after WatchSlots
// returns, through either client, the channel sends a value after which Slots through Store shows
// the write, and the channel closes once its context ends. A store may send more values than
// writes and may let one value stand for several writes, so each check takes values until Slots
// shows the write, waiting at most watchWait of real time in all. Each channel is opened through
// Store.

// slotWatchClaim: a ClaimSlot that takes a slot, through either client, sends a value after which
// Slots shows the new holder; so does one that takes the slot of a holder whose session ended.
func slotWatchClaim(e *env) {
	h1, h2, h3 := holder(1, 1), holder(2, 1), holder(3, 1)
	e.setSlots(2)
	e.open(h1)
	e.open(h2)
	e.slots(h1, "", "")
	w := e.slotWatch(e.ctx)

	e.claim(h1, 0)
	w.shows(2, h1, "")
	e.slots(h2, h1, "")
	e.claim(h2, 1)
	w.shows(2, h1, h2)

	e.open(h3)
	e.closeSession(h2)
	w.shows(2, h1, "")
	e.claim(h3, 1)
	w.shows(2, h1, h3)
}

// slotWatchRelease: a ReleaseSlot that clears a slot record, through either client, sends a value
// after which Slots shows the slot vacant.
func slotWatchRelease(e *env) {
	h1, h2 := holder(1, 1), holder(2, 1)
	e.setSlots(2)
	e.open(h1)
	e.open(h2)
	e.claim(h1, 0)
	e.slots(h2, h1, "")
	e.claim(h2, 1)
	e.slots(h1, h1, h2)
	w := e.slotWatch(e.ctx)

	e.releaseSlot(h2, 1)
	w.shows(2, h1, "")
	e.releaseSlot(h1, 0)
	w.shows(2, "", "")
}

// slotWatchCloseSession: a CloseSession that clears the holder's slot record sends a value after
// which Slots shows the slot vacant.
func slotWatchCloseSession(e *env) {
	h1, h2 := holder(1, 1), holder(2, 1)
	e.setSlots(2)
	e.open(h1)
	e.open(h2)
	e.claim(h1, 0)
	e.slots(h2, h1, "")
	e.claim(h2, 1)
	e.slots(h1, h1, h2)
	w := e.slotWatch(e.ctx)

	e.closeSession(h1)
	w.shows(2, "", h2)
}

// slotWatchCount: a SetSlots that changes the count sends a value after which Slots shows the new
// count.
func slotWatchCount(e *env) {
	h1 := holder(1, 1)
	e.setSlots(1)
	e.open(h1)
	e.claim(h1, 0)
	e.slots(h1, h1)
	w := e.slotWatch(e.ctx)

	e.setSlots(3)
	w.shows(3, h1, "", "")
	e.setSlots(2)
	w.shows(2, h1, "")
}

// slotWatchCancel: a channel closes once its context ends, and a channel opened afterwards still
// receives.
func slotWatchCancel(e *env) {
	h1 := holder(1, 1)
	e.setSlots(1)
	e.open(h1)
	ctx, cancel := context.WithCancel(e.ctx)
	w := e.slotWatch(ctx)
	cancel()
	w.closed()

	w2 := e.slotWatch(e.ctx)
	e.claim(h1, 0)
	w2.shows(1, h1)
}

// slotWatchCanceled: WatchSlots with a context already canceled or past its deadline returns the
// context's error itself, and a channel opened afterwards receives.
func slotWatchCanceled(e *env) {
	h1 := holder(1, 1)
	e.setSlots(1)
	e.open(h1)
	sw, _ := e.f.Store.(tenure.SlotWatcher)

	canceled, cancel := context.WithCancel(e.ctx)
	cancel()
	if _, err := sw.WatchSlots(canceled); err != canceled.Err() {
		e.t.Fatalf("WatchSlots(a canceled context) = %s, want %s", errText(err), errText(canceled.Err()))
	}
	expired, cancel := context.WithDeadline(e.ctx, time.Unix(0, 0))
	defer cancel()
	if _, err := sw.WatchSlots(expired); err != expired.Err() {
		e.t.Fatalf("WatchSlots(a context past its deadline) = %s, want %s", errText(err),
			errText(expired.Err()))
	}

	w := e.slotWatch(e.ctx)
	e.claim(h1, 0)
	w.shows(1, h1)
}

// slotWatchStores reports whether the store, and the peer when there is one, implement
// tenure.SlotStore and tenure.SlotWatcher.
func slotWatchStores(store, peer tenure.Store) bool {
	_, ok := store.(tenure.SlotWatcher)
	_, slots := store.(tenure.SlotStore)
	ok = ok && slots
	if peer != nil {
		_, peerOK := peer.(tenure.SlotWatcher)
		_, peerSlots := peer.(tenure.SlotStore)
		ok = ok && peerOK && peerSlots
	}
	return ok
}

// slotWatch is one WatchSlots channel a case reads.
type slotWatch struct {
	e  *env
	ch <-chan struct{}
}

// slotWatch opens a slot watch through Store with ctx and checks that WatchSlots returns a
// channel and nil. Call it only when the case needs needSlotWatch.
func (e *env) slotWatch(ctx context.Context) *slotWatch {
	e.t.Helper()
	sw, _ := e.f.Store.(tenure.SlotWatcher)
	ch, err := sw.WatchSlots(ctx)
	if err != nil || ch == nil {
		got := "a channel"
		if ch == nil {
			got = "nil"
		}
		e.t.Fatalf("WatchSlots() = %s, %s, want a channel, nil", got, errText(err))
	}
	return &slotWatch{e: e, ch: ch}
}

// shows checks that the channel sends values until, after one of them, Slots through Store
// returns count and holders, within watchWait. In virtual time it calls Advance(0) before each
// receive.
func (w *slotWatch) shows(count int, holders ...string) {
	w.e.t.Helper()
	ss, _ := w.e.f.Store.(tenure.SlotStore)
	want := fmt.Sprintf("a value after which Slots() = %d, %q, nil", count, holders)
	timer := time.NewTimer(watchWait)
	defer timer.Stop()
	last := "nothing"
	for {
		if w.e.f.Advance != nil {
			w.e.f.Advance(0)
		}
		select {
		case _, ok := <-w.ch:
			if !ok {
				w.e.t.Fatalf("WatchSlots() = a closed channel, want a channel that sends %s", want)
			}
		case <-timer.C:
			w.e.t.Fatalf("WatchSlots() = a channel after whose values Slots() = %s for %v, want a channel that sends %s",
				last, watchWait, want)
		}
		n, got, err := ss.Slots(w.e.ctx)
		if err == nil && n == count && slices.Equal(got, holders) {
			return
		}
		last = fmt.Sprintf("%d, %q, %s", n, got, errText(err))
	}
}

// closed checks that the channel is closed within watchWait, taking any values it still sends
// first.
func (w *slotWatch) closed() {
	w.e.t.Helper()
	if w.e.f.Advance != nil {
		w.e.f.Advance(0)
	}
	timer := time.NewTimer(watchWait)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-w.ch:
			if !ok {
				return
			}
		case <-timer.C:
			w.e.t.Fatalf("WatchSlots() = a channel still open %v after its context ended, want a closed channel",
				watchWait)
		}
	}
}
