// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"fmt"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
)

// Slot watches.
//
// The count key P/slots and every slot key P/slot/<n> share the prefix P/slot, so one etcd watch
// of that prefix sees every slot write: a claim's put, a ReleaseSlot's deletion, a SetSlots, and
// the deletion of a holder's slot keys when its lease expires or is revoked. WatchSlots reads the
// prefix with a count-only read for the revision R and watches it from R + 1, as WatchHolders
// does. Each watch response with events sends one value, unless the channel holds one already.
// The channel is closed, and the watch canceled, when ctx ends, when a watch response reports an
// error, a cancellation or a compaction, and when the watch channel closes, as the watch may then
// have missed a write.

var _ tenure.SlotWatcher = (*Store)(nil)

// WatchSlots returns a channel with room for one value that receives a value after every write
// to the slot count or a slot key of the Store's group committed after WatchSlots returns: a
// claim, a ReleaseSlot, a SetSlots, and the removal of a holder's slots when its session's lease
// expires or is revoked, as CloseSession and a new incarnation do. A value that waits in the
// channel stands for the later writes too. The channel is closed when the etcd watch reports an
// error, a cancellation or a compaction or ends, and once ctx is done.
//
// WatchSlots reads the group's slot keys once, counting them only, for the revision to start
// from, and then keeps one etcd watch of them, which requires the cluster to have a leader, while
// the channel is open.
func (s *Store) WatchSlots(ctx context.Context) (<-chan struct{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.err != nil {
		return nil, s.err
	}
	prefix := slotWatchPrefix(s.prefix)
	read, err := s.kv().Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		return nil, fmt.Errorf("etcd: WatchSlots: %w", err)
	}
	wctx, cancel := context.WithCancel(ctx)
	wch := s.watcher().Watch(clientv3.WithRequireLeader(wctx), prefix,
		clientv3.WithPrefix(), clientv3.WithRev(read.Header.Revision+1))
	ch := make(chan struct{}, 1)
	go sendSlotWrites(wctx, cancel, wch, ch)
	return ch, nil
}

// sendSlotWrites sends a value to ch for each response of the watch wch that has events, until
// the watch ends, reports an error, a cancellation or a compaction, or ctx ends; then it cancels
// the watch and closes ch.
func sendSlotWrites(ctx context.Context, cancel context.CancelFunc, wch clientv3.WatchChan, ch chan<- struct{}) {
	defer close(ch)
	defer cancel()
	for {
		select {
		case <-ctx.Done():
			return
		case resp, ok := <-wch:
			if !ok || resp.Canceled || resp.CompactRevision != 0 || resp.Err() != nil {
				return
			}
			if len(resp.Events) == 0 {
				continue
			}
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
}
