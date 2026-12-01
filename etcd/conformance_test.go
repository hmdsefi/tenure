// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/storetest"
)

// storeSlack is the storetest fixture's Slack (ETC-800).
const storeSlack = 750 * time.Millisecond

// storeFixture returns ETC-800's storetest fixture for one case: a fresh prefix, a Store on one
// recorded client and a Peer on a second, timing T, a Slack of 750 ms and DeleteRecord deleting
// both keys of the record in one transaction through the raw client; Advance and SetWall are
// nil, as etcd's clock is real.
func storeFixture(t *testing.T) storetest.Fixture {
	e := newEtcd(t)
	c1, _ := e.client(t)
	c2, _ := e.client(t)
	return storetest.Fixture{
		Store:  NewStore(c1, e.prefix),
		Peer:   func() tenure.Store { return NewStore(c2, e.prefix) },
		Timing: T,
		Slack:  storeSlack,
		DeleteRecord: func(space string, shard int) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := e.raw.Txn(ctx).Then(
				clientv3.OpDelete(holderKey(e.prefix, space, shard)),
				clientv3.OpDelete(termKey(e.prefix, space, shard)),
			).Commit(); err != nil {
				t.Errorf("delete record %s/%d: %v", space, shard, err)
			}
		},
	}
}

// TestATETC21StoreConformance runs the storetest conformance suite against Stores on a real etcd
// server (ETC-800), the Store implementing tenure.SlotStore and tenure.Watcher. Only the cases
// that need Advance or SetWall skip, as etcd's clock cannot be moved. The acceptance test's
// steps were written from the issue's text: the original text is unavailable.
func TestATETC21StoreConformance(t *testing.T) {
	etcdEndpoints(t)
	storetest.Run(t, storeFixture)
}
