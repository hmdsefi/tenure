// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

// The test harness (ETC-800).
//
// The Store and the Members send every request through the KV, Lease and Watcher fields of
// their client, read at call time, so a test sees each request by replacing those fields with
// recording wrappers:
//
//	rec := &recorder{}
//	wrap(c, rec)        // replaces c.KV, c.Lease and c.Watcher with wrappers recording into rec
//	offlineClient(rec)  // a client with no connection whose fields are such wrappers
//
// Each wrapper records a request before it sends it: its name (a method of KV, Lease or Watcher,
// such as "KV.Txn" or "Lease.KeepAliveOnce"; a transaction is recorded at Commit), its key or
// lease, and a transaction's comparisons and operations:
//
//	rec.requests()  the recorded requests, in the order they started
//	rec.names()     their names
//	rec.count()     how many there are

import (
	"context"
	"sync"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// request is one request a wrapped client sent, as its wrapper saw it before sending it.
type request struct {
	// name is the method, "KV.Get", "Lease.Grant", "Watcher.Watch" and so on.
	name string
	// key is the key of a KV request other than Txn, or of a watch; "" otherwise.
	key string
	// lease is the lease of a Lease request that names one; 0 otherwise.
	lease clientv3.LeaseID
	// cmps, then and els are a transaction's comparisons and operations.
	cmps      []clientv3.Cmp
	then, els []clientv3.Op
}

// recorder records the requests of the wrappers of one or more clients.
type recorder struct {
	mu   sync.Mutex
	reqs []request
}

// record records r.
func (r *recorder) record(req request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reqs = append(r.reqs, req)
}

// requests returns the recorded requests, in the order they started.
func (r *recorder) requests() []request {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]request(nil), r.reqs...)
}

// names returns the names of the recorded requests, in the order they started.
func (r *recorder) names() []string {
	var names []string
	for _, req := range r.requests() {
		names = append(names, req.name)
	}
	return names
}

// count returns how many requests were recorded.
func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.reqs)
}

// wrap replaces the KV, Lease and Watcher fields of c with wrappers of them that record into
// rec, and returns c.
func wrap(c *clientv3.Client, rec *recorder) *clientv3.Client {
	c.KV = &recKV{KV: c.KV, rec: rec}
	c.Lease = &recLease{Lease: c.Lease, rec: rec}
	c.Watcher = &recWatcher{Watcher: c.Watcher, rec: rec}
	return c
}

// offlineClient returns a client with no connection whose KV, Lease and Watcher fields are
// wrappers recording into rec around nothing: a request is recorded and then panics.
func offlineClient(rec *recorder) *clientv3.Client {
	return wrap(&clientv3.Client{}, rec)
}

// recKV records the requests of a KV.
type recKV struct {
	clientv3.KV
	rec *recorder
}

func (k *recKV) Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	k.rec.record(request{name: "KV.Put", key: key})
	return k.KV.Put(ctx, key, val, opts...)
}

func (k *recKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	k.rec.record(request{name: "KV.Get", key: key})
	return k.KV.Get(ctx, key, opts...)
}

func (k *recKV) Delete(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.DeleteResponse, error) {
	k.rec.record(request{name: "KV.Delete", key: key})
	return k.KV.Delete(ctx, key, opts...)
}

func (k *recKV) Compact(ctx context.Context, rev int64, opts ...clientv3.CompactOption) (*clientv3.CompactResponse, error) {
	k.rec.record(request{name: "KV.Compact"})
	return k.KV.Compact(ctx, rev, opts...)
}

func (k *recKV) Do(ctx context.Context, op clientv3.Op) (clientv3.OpResponse, error) {
	k.rec.record(request{name: "KV.Do", key: string(op.KeyBytes())})
	return k.KV.Do(ctx, op)
}

// Txn returns a transaction that records itself when it commits. It sends nothing: the inner
// KV's transaction is made at Commit.
func (k *recKV) Txn(ctx context.Context) clientv3.Txn {
	return &recTxn{ctx: ctx, kv: k}
}

// recTxn records a transaction at Commit, then commits it through the inner KV.
type recTxn struct {
	ctx       context.Context
	kv        *recKV
	cmps      []clientv3.Cmp
	then, els []clientv3.Op
}

func (t *recTxn) If(cs ...clientv3.Cmp) clientv3.Txn {
	t.cmps = append(t.cmps, cs...)
	return t
}

func (t *recTxn) Then(ops ...clientv3.Op) clientv3.Txn {
	t.then = append(t.then, ops...)
	return t
}

func (t *recTxn) Else(ops ...clientv3.Op) clientv3.Txn {
	t.els = append(t.els, ops...)
	return t
}

func (t *recTxn) Commit() (*clientv3.TxnResponse, error) {
	t.kv.rec.record(request{name: "KV.Txn", cmps: t.cmps, then: t.then, els: t.els})
	return t.kv.KV.Txn(t.ctx).If(t.cmps...).Then(t.then...).Else(t.els...).Commit()
}

// recLease records the requests of a Lease.
type recLease struct {
	clientv3.Lease
	rec *recorder
}

func (l *recLease) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	l.rec.record(request{name: "Lease.Grant"})
	return l.Lease.Grant(ctx, ttl)
}

func (l *recLease) Revoke(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	l.rec.record(request{name: "Lease.Revoke", lease: id})
	return l.Lease.Revoke(ctx, id)
}

func (l *recLease) TimeToLive(ctx context.Context, id clientv3.LeaseID, opts ...clientv3.LeaseOption) (*clientv3.LeaseTimeToLiveResponse, error) {
	l.rec.record(request{name: "Lease.TimeToLive", lease: id})
	return l.Lease.TimeToLive(ctx, id, opts...)
}

func (l *recLease) Leases(ctx context.Context) (*clientv3.LeaseLeasesResponse, error) {
	l.rec.record(request{name: "Lease.Leases"})
	return l.Lease.Leases(ctx)
}

func (l *recLease) KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	l.rec.record(request{name: "Lease.KeepAlive", lease: id})
	return l.Lease.KeepAlive(ctx, id)
}

func (l *recLease) KeepAliveOnce(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseKeepAliveResponse, error) {
	l.rec.record(request{name: "Lease.KeepAliveOnce", lease: id})
	return l.Lease.KeepAliveOnce(ctx, id)
}

// recWatcher records the requests of a Watcher.
type recWatcher struct {
	clientv3.Watcher
	rec *recorder
}

func (w *recWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	w.rec.record(request{name: "Watcher.Watch", key: key})
	return w.Watcher.Watch(ctx, key, opts...)
}

func (w *recWatcher) RequestProgress(ctx context.Context) error {
	w.rec.record(request{name: "Watcher.RequestProgress"})
	return w.Watcher.RequestProgress(ctx)
}
