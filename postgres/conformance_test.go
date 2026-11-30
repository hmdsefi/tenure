// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/storetest"
)

// storeFixture returns PGS-800's storetest fixture for one case: a fresh schema, a Store of a
// new group on one recorded *sql.DB and a Peer on a second, timing T, a Slack of 250 ms and
// DeleteRecord through the raw *sql.DB; Advance and SetWall are nil, as the database's clock is
// real. Every recorder the fixture makes is passed to onRecorder, when it is set.
func storeFixture(t *testing.T, onRecorder func(*recorder)) storetest.Fixture {
	d := newDB(t)
	g := group()
	newStore := func() tenure.Store {
		s, rec := d.store(t, g)
		if onRecorder != nil {
			onRecorder(rec)
		}
		return s
	}
	return storetest.Fixture{
		Store:  newStore(),
		Peer:   newStore,
		Timing: T,
		Slack:  250 * time.Millisecond,
		DeleteRecord: func(space string, shard int) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := d.raw.ExecContext(ctx, "DELETE FROM tenure_shards WHERE grp = $1 AND space = $2 AND shard = $3", g, space, shard); err != nil {
				t.Errorf("delete record %s/%d: %v", space, shard, err)
			}
		},
	}
}

// TestATPGS25StoreConformance runs the storetest conformance suite against Stores on real
// PostgreSQL (PGS-800). Only the cases that need Advance, SetWall or tenure.Watcher skip: a
// database's clock cannot be moved, and the Store does not implement tenure.Watcher. The
// acceptance test's steps were written from the issue's text: the original text is unavailable.
func TestATPGS25StoreConformance(t *testing.T) {
	postgresURL(t)
	if _, ok := any(NewStore(nil, "g")).(tenure.Watcher); ok {
		t.Fatal("Store implements tenure.Watcher")
	}
	storetest.Run(t, func(t *testing.T) storetest.Fixture { return storeFixture(t, nil) })
}
