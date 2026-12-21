// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package k8s

import (
	"context"
	"sync"

	coordinationv1 "k8s.io/api/coordination/v1"

	"github.com/hmdsefi/tenure"
)

// Slot watches.
//
// A WatchSlots channel holds the informer (cache.go) while it is open, and belongs to that run of
// it. The informer's event handler signals the run's channels after the cache has observed the
// event, so a Slots call made after a value is received reads a cache at least that new. It
// signals every event of the slots Lease and of a slot Lease, and every event of a member Lease
// that changes its UID or holder or deletes it, since those decide whether a slot's holder is
// live. A renewal of a member Lease signals nothing, nor does the passing of time alone. A list
// of the Leases by the informer, which may stand for changes it did not deliver one by one,
// signals at its end, and so does the watch error handler. A channel buffers one value and
// never blocks the informer: a value already waiting stands for the later events.

var _ tenure.SlotWatcher = (*Adapter)(nil)

// slotWatches are the WatchSlots channels of one run of the informer. The zero value is ready to
// use.
type slotWatches struct {
	mu  sync.Mutex
	set map[chan struct{}]struct{}
}

// add registers a new channel.
func (s *slotWatches) add() chan struct{} {
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.set == nil {
		s.set = map[chan struct{}]struct{}{}
	}
	s.set[ch] = struct{}{}
	return ch
}

// remove closes ch unless it is closed already.
func (s *slotWatches) remove(ch chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.set[ch]; ok {
		delete(s.set, ch)
		close(ch)
	}
}

// signal sends a value to every channel that holds none.
func (s *slotWatches) signal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch := range s.set {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// WatchSlots returns a channel with room for one value that receives a value after every change
// of the group's slot count or slot records that this Adapter's watch of the Leases delivers
// after WatchSlots returns: a claim, a ReleaseSlot, a SetSlots and a CloseSession that clears a
// slot, through this Adapter or any other. It also receives a value when the watch delivers a
// member Lease that changes its UID or holder, or its deletion, and after the watch lists the
// Leases again. A value that waits in the channel stands for the later changes. A Slots call made
// after a value is received shows the change. A holder that only the passing of time turns gone
// sends nothing. The channel is closed once ctx is done. WatchSlots keeps the Adapter's watch of
// the Leases running while the channel is open; it sends no request of its own.
func (a *Adapter) WatchSlots(ctx context.Context) (<-chan struct{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.err != nil {
		return nil, a.err
	}
	c, err := a.holdCache(ctx)
	if err != nil {
		return nil, err
	}
	ch := c.slots.add()
	a.runs.Go(func() {
		<-ctx.Done()
		c.slots.remove(ch)
		a.releaseCache(c)
	})
	return ch, nil
}

// slotEvent signals the WatchSlots channels of run c for an event of a Lease that the informer
// delivered: l is the Lease after the event, old the Lease before it, nil for a creation, and
// deleted reports a deletion.
func (a *Adapter) slotEvent(c *leaseCache, old, l *coordinationv1.Lease, deleted bool) {
	if l == nil {
		return
	}
	kind, ok := leaseKind(a.group, l.Name)
	switch {
	case !ok:
		return
	case kind == kindSlots, kind == kindSlot:
	case kind == kindMember:
		if !deleted && old != nil && old.UID == l.UID && holderOf(old) == holderOf(l) {
			return
		}
	default:
		return
	}
	c.slots.signal()
}

// leaseKind returns the kind of the Lease name of group, as parseName does, and whether name is a
// name of the group's Leases.
func leaseKind(group, name string) (string, bool) {
	kind, _, _, _, ok := parseName(group, name) //nolint:dogsled // only the kind is needed
	return kind, ok
}
