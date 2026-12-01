// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// sameMember reports whether a and b are equal, comparing times with Equal.
func sameMember(a, b core.Member) bool {
	return a.ID == b.ID && a.Addr == b.Addr && maps.Equal(a.Meta, b.Meta) && (a.Meta == nil) == (b.Meta == nil) &&
		a.Draining == b.Draining && a.Slot == b.Slot && a.JoinAt.Equal(b.JoinAt) && a.LeaveAt.Equal(b.LeaveAt)
}

// TestMemberRecordEncoding checks the member record against the Kubernetes adapter's vectors
// (AT-K8S-04), and its decoding (ETC-500).
func TestMemberRecordEncoding(t *testing.T) {
	noon := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	plus2 := time.FixedZone("UTC+2", 2*60*60)
	vectors := []struct {
		name    string
		member  core.Member
		json    string
		decoded core.Member
	}{
		{
			name:    "minimal",
			member:  core.Member{ID: "pod-0", Slot: 3},
			json:    `{"v":1,"id":"pod-0"}`,
			decoded: core.Member{ID: "pod-0", Slot: -1},
		},
		{
			name:    "empty meta",
			member:  core.Member{ID: "pod-0", Meta: map[string]string{}, Slot: -1},
			json:    `{"v":1,"id":"pod-0"}`,
			decoded: core.Member{ID: "pod-0", Slot: -1},
		},
		{
			name: "every field",
			member: core.Member{
				ID: "web-7d9f-xk2p", Addr: "10.0.0.7:8080", Meta: map[string]string{"zone": "a", "app": "x<y>&"},
				Draining: true, Slot: 2, JoinAt: noon, LeaveAt: noon.Add(time.Hour + 500*time.Millisecond),
			},
			json: `{"v":1,"id":"web-7d9f-xk2p","addr":"10.0.0.7:8080","meta":{"app":"x<y>&","zone":"a"},` +
				`"draining":true,"joinAt":"2026-11-02T12:00:00Z","leaveAt":"2026-11-02T13:00:00.5Z"}`,
			decoded: core.Member{
				ID: "web-7d9f-xk2p", Addr: "10.0.0.7:8080", Meta: map[string]string{"zone": "a", "app": "x<y>&"},
				Draining: true, Slot: -1, JoinAt: noon, LeaveAt: noon.Add(time.Hour + 500*time.Millisecond),
			},
		},
		{
			name:    "leaveAt only, in another zone, with nanoseconds",
			member:  core.Member{ID: "pod-0", LeaveAt: noon.Add(time.Nanosecond).In(plus2)},
			json:    `{"v":1,"id":"pod-0","leaveAt":"2026-11-02T12:00:00.000000001Z"}`,
			decoded: core.Member{ID: "pod-0", Slot: -1, LeaveAt: noon.Add(time.Nanosecond)},
		},
		{
			name:    "joinAt in local time",
			member:  core.Member{ID: "a.b", JoinAt: time.Unix(noon.Unix(), 0)},
			json:    `{"v":1,"id":"a.b","joinAt":"2026-11-02T12:00:00Z"}`,
			decoded: core.Member{ID: "a.b", Slot: -1, JoinAt: noon},
		},
		{
			name:    "reserved meta key",
			member:  core.Member{ID: "pod-0", Meta: map[string]string{"tenure.spaces": "orders:16"}},
			json:    `{"v":1,"id":"pod-0","meta":{"tenure.spaces":"orders:16"}}`,
			decoded: core.Member{ID: "pod-0", Slot: -1, Meta: map[string]string{"tenure.spaces": "orders:16"}},
		},
	}
	for _, v := range vectors {
		t.Run(v.name, func(t *testing.T) {
			got := encodeMember(v.member)
			if got != v.json {
				t.Errorf("encodeMember =\n  %s\nwant\n  %s", got, v.json)
			}
			m, err := decodeMember(v.member.ID, got)
			if err != nil {
				t.Fatalf("decodeMember: %v", err)
			}
			if !sameMember(m, v.decoded) {
				t.Errorf("decodeMember = %+v, want %+v", m, v.decoded)
			}
			for _, tm := range []time.Time{m.JoinAt, m.LeaveAt} {
				if !tm.IsZero() && tm.Location() != time.UTC {
					t.Errorf("decoded time %v is not in UTC", tm)
				}
			}
		})
	}

	t.Run("unknown fields and slot ignored", func(t *testing.T) {
		m, err := decodeMember("pod-0", `{"v":1,"id":"pod-0","slot":4,"weight":3,"loads":{"markets":{"n":8}},"addr":"a:1"}`)
		if err != nil {
			t.Fatal(err)
		}
		if want := (core.Member{ID: "pod-0", Addr: "a:1", Slot: -1}); !sameMember(m, want) {
			t.Errorf("decodeMember = %+v, want %+v", m, want)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct{ json, want string }{
			{`{"v":2,"id":"pod-0"}`, "etcd: member record: version 2, want 1"},
			{`{"id":"pod-0"}`, "etcd: member record: version 0, want 1"},
			{`{"v":1,"id":"pod-1"}`, `etcd: member record: id "pod-1", want "pod-0"`},
			{`{"v":1}`, `etcd: member record: id "", want "pod-0"`},
			{`{"v":1,"id":"pod-0","joinAt":"yesterday"}`, `etcd: member record: joinAt "yesterday" is not an RFC 3339 time`},
			{`{"v":1,"id":"pod-0","leaveAt":"2026-11-02"}`, `etcd: member record: leaveAt "2026-11-02" is not an RFC 3339 time`},
		} {
			if _, err := decodeMember("pod-0", tc.json); err == nil || err.Error() != tc.want {
				t.Errorf("decodeMember(%s) = %v, want %s", tc.json, err, tc.want)
			}
		}
		for _, s := range []string{"", "not json", `{"v":1,"id":"pod-0"`, `[1]`, `{"v":"1","id":"pod-0"}`, `{"v":1,"id":"pod-0","meta":{"a":1}}`} {
			_, err := decodeMember("pod-0", s)
			var syntax *json.SyntaxError
			var typ *json.UnmarshalTypeError
			isJSON := errors.As(err, &syntax) || errors.As(err, &typ)
			if err == nil || !strings.HasPrefix(err.Error(), "etcd: member record: ") || !isJSON {
				t.Errorf("decodeMember(%q) = %v, want a JSON error", s, err)
			}
		}
	})
}

// members returns a Members of the test's prefix with timing T and then opts, on a new recorded
// client, and its recorder. It leaves when the test ends.
func (e *testEtcd) members(t *testing.T, opts ...Option) (*Members, *recorder) {
	t.Helper()
	c, rec := e.client(t)
	m := NewMembers(c, e.prefix, append([]Option{WithTiming(T)}, opts...)...)
	if m.err != nil {
		t.Fatalf("NewMembers: %v", m.err)
	}
	t.Cleanup(func() { leaveAtEnd(t, m) })
	return m, rec
}

// join calls Join with member id at address id:7000, and fails the test on an error.
func join(t *testing.T, m *Members, id string) core.Member {
	t.Helper()
	self := core.Member{ID: id, Addr: id + ":7000", Meta: map[string]string{"zone": "z"}, Slot: -1}
	if err := m.Join(t.Context(), self); err != nil {
		t.Fatalf("Join(%s) = %v", id, err)
	}
	return self
}

// memberLease returns the lease of m's member key.
func memberLease(m *Members) clientv3.LeaseID {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.leaseID
}

// ids returns the IDs of the members of v.
func ids(v core.View) []string {
	var out []string
	for _, m := range v.Members {
		out = append(out, m.ID)
	}
	return out
}

// waitView receives views from ch until one satisfies ok, failing the test after within.
func waitView(t *testing.T, ch <-chan core.View, within time.Duration, what string, ok func(core.View) bool) core.View {
	t.Helper()
	timer := time.NewTimer(within)
	defer timer.Stop()
	var last core.View
	for {
		select {
		case v, open := <-ch:
			if !open {
				t.Fatalf("channel closed before a view with %s; last %v", what, ids(last))
			}
			last = v
			if ok(v) {
				return v
			}
		case <-timer.C:
			t.Fatalf("no view with %s within %v; last %d: %v", what, within, last.Version, ids(last))
		}
	}
}

// waitWatches waits up to 1 s for rec to have recorded n watches, which goroutines of a Members
// start after the call that starts them returns.
func waitWatches(t *testing.T, rec *recorder, n int) {
	t.Helper()
	count := func() int {
		c := 0
		for _, name := range rec.names() {
			if name == "Watcher.Watch" {
				c++
			}
		}
		return c
	}
	for deadline := time.Now().Add(time.Second); count() < n; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d watches after 1 s, want %d: %q", count(), n, rec.names())
		}
	}
}

// noView fails the test if ch receives a view within d.
func noView(t *testing.T, ch <-chan core.View, d time.Duration, what string) {
	t.Helper()
	select {
	case v, open := <-ch:
		t.Fatalf("%s: view %d %v (open %v), want none", what, v.Version, ids(v), open)
	case <-time.After(d):
	}
}

// TestATETC02KeyLayout checks ETC-020 on a server: a holder with a session, a shard and a slot,
// and a member that joined, make exactly six keys under the prefix: the session key, the holder
// key and the slot key on the session's lease, the term key and the count with no lease, and the
// member key with its record on a lease of its own, granted for LeaseDuration. The acceptance
// test's steps were written from the issue's text: the original text is unavailable.
func TestATETC02KeyLayout(t *testing.T) {
	e := newEtcd(t)
	c, _ := e.client(t)
	s := NewStore(c, e.prefix)
	keepAlive(t, s, "a/1", T)
	term := acquire(t, s, "a/1", "x", 0)
	setSlots(t, s, 1)
	claim(t, s, "a/1", 0)
	m, _ := e.members(t)
	self := join(t, m, "a")
	session := e.sessionLease(t, "a/1")
	member := memberLease(m)
	if member == clientv3.NoLease || member == session {
		t.Fatalf("member lease %016x, session lease %016x: want a lease of the member's own", int64(member), int64(session))
	}
	if _, granted := e.ttl(t, member); granted != 3 {
		t.Errorf("member lease granted for %d s, want 3", granted)
	}

	type kv struct {
		value string
		lease clientv3.LeaseID
	}
	want := map[string]kv{
		sessionKey(e.prefix, "a/1"):  {sessionValue, session},
		holderKey(e.prefix, "x", 0):  {rv(term, "a/1"), session},
		termKey(e.prefix, "x", 0):    {rv(term, "a/1"), clientv3.NoLease},
		slotsKey(e.prefix):           {"1", clientv3.NoLease},
		slotKey(e.prefix, 0):         {"a/1", session},
		memberKey(e.prefix, self.ID): {encodeMember(self), member},
	}
	resp, err := e.raw.Get(t.Context(), e.prefix+"/", clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]kv{}
	for _, x := range resp.Kvs {
		got[string(x.Key)] = kv{string(x.Value), clientv3.LeaseID(x.Lease)}
	}
	if !maps.Equal(got, want) {
		t.Errorf("keys under %s/:\n%v\nwant\n%v", e.prefix, got, want)
	}
}

// TestATETC18Views checks ETC-520 on a server: a Members that never joins sees the members that
// joined, in its first view and within 1 s, with one snapshot transaction and two watches;
// members are sorted by ID in byte order; each has the lowest slot below the count that one of
// its incarnations holds, and the view carries the slot count and holders; renewals and values
// left out of the views make no new view, and each value left out is logged at Warn once per
// key and mod revision; and the channel keeps the newest view. The acceptance test's steps were
// written from the issue's text: the original text is unavailable.
func TestATETC18Views(t *testing.T) {
	e := newEtcd(t)
	a, _ := e.members(t)
	b, _ := e.members(t)
	join(t, a, "ä")
	join(t, b, "B")

	logs := &logRecorder{}
	watcher, rec := e.members(t, WithLogger(slog.New(logs)))
	rec.reset()
	start := time.Now()
	ch, err := watcher.Watch(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	v := waitView(t, ch, time.Second, "both members", func(v core.View) bool { return len(v.Members) == 2 })
	if time.Since(start) > time.Second {
		t.Fatalf("both members seen after %v, want within 1s", time.Since(start))
	}
	if got := ids(v); !slices.Equal(got, []string{"B", "ä"}) || v.Version != 1 || v.Slots != 0 || v.SlotHolders != nil {
		t.Fatalf("first view %d: %v, %d slots %q; want version 1, [B ä] in byte order, no slots", v.Version, got, v.Slots, v.SlotHolders)
	}
	if !sameMember(v.Members[0], core.Member{ID: "B", Addr: "B:7000", Meta: map[string]string{"zone": "z"}, Slot: -1}) {
		t.Fatalf("member B = %+v", v.Members[0])
	}
	waitWatches(t, rec, 2)
	wantRequests(t, "Watch", rec, "KV.Txn", "Watcher.Watch", "Watcher.Watch")
	if reqs := rec.requests(); len(reqs) == 3 {
		if r := reqs[0]; len(r.cmps) != 0 || len(r.then) != 3 || !r.then[0].IsGet() || string(r.then[0].KeyBytes()) != memberPrefix(e.prefix) ||
			string(r.then[1].KeyBytes()) != slotsKey(e.prefix) || string(r.then[2].KeyBytes()) != slotPrefix(e.prefix) {
			t.Errorf("snapshot transaction %+v, want reads of P/member/, P/slots and P/slot/", r)
		}
		if keys := []string{reqs[1].key, reqs[2].key}; !slices.Equal(keys, []string{memberPrefix(e.prefix), e.prefix + "/slot"}) {
			t.Errorf("watches of %q, want P/member/ and P/slot", keys)
		}
	}

	// A third member whose ID sorts between them in byte order, and slots held by sessions of B
	// and of "a", one of which has ended.
	c, _ := e.members(t)
	join(t, c, "a")
	sc, _ := e.client(t)
	s := NewStore(sc, e.prefix)
	keepAlive(t, s, "B/1", T)
	keepAlive(t, s, "a/1", T)
	keepAlive(t, NewStore(sc, e.prefix), "a/2-not-a-member", T) // ends a/1
	setSlots(t, s, 3)
	claim(t, NewStore(sc, e.prefix), "a/2-not-a-member", 0)
	claim(t, s, "B/1", 1)
	v = waitView(t, ch, 3*time.Second, "B with slot 1, a with slot 0", func(v core.View) bool {
		return slices.Equal(ids(v), []string{"B", "a", "ä"}) && v.Slots == 3 && v.Members[0].Slot == 1 && v.Members[1].Slot == 0
	})
	if !slices.Equal(v.SlotHolders, []string{"a/2-not-a-member", "B/1", ""}) || v.Members[2].Slot != -1 {
		t.Fatalf("view %d: slot holders %q, ä's slot %d; want [a/2-not-a-member B/1 \"\"], -1", v.Version, v.SlotHolders, v.Members[2].Slot)
	}

	// Renewals, and values left out of the views, make no new view; each value left out is
	// logged once per key and mod revision.
	bad := map[string]string{
		memberKey(e.prefix, "j"): "not json",
		memberKey(e.prefix, "k"): `{"v":1,"id":"other"}`,
		e.prefix + "/member/x/y": encodeMember(core.Member{ID: "x"}),
		slotKey(e.prefix, 2):     "",
	}
	for k, val := range bad {
		e.put(t, k, val)
	}
	for range 3 {
		time.Sleep(T.RetryPeriod)
		keepAlive(t, s, "B/1", T)
	}
	noView(t, ch, 0, "after renewals and values left out")
	e.put(t, memberKey(e.prefix, "j"), "still not json")
	time.Sleep(T.RetryPeriod)
	noView(t, ch, 0, "after a value left out changed")
	want := []string{
		fmt.Sprintf(`etcd: the views leave out an invalid member record %s: etcd: member record: invalid character 'o' in literal null (expecting 'u')`, memberKey(e.prefix, "j")),
		fmt.Sprintf(`etcd: the views leave out an invalid member record %s: etcd: member record: invalid character 's' looking for beginning of value`, memberKey(e.prefix, "j")),
		fmt.Sprintf(`etcd: the views leave out an invalid member record %s: etcd: member record: id "other", want "k"`, memberKey(e.prefix, "k")),
		fmt.Sprintf(`etcd: the views leave out a key outside the key layout %s/member/x/y`, e.prefix),
		fmt.Sprintf(`etcd: the views leave out a malformed slot key %s: etcd: key %s: invalid value ""`, slotKey(e.prefix, 2), slotKey(e.prefix, 2)),
	}
	got := logs.warnings()
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("warnings\n%q\nwant\n%q", got, want)
	}

	// Two quick changes: the channel holds only the newest.
	if err := c.SetDraining(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if err := a.Leave(t.Context()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	select {
	case v3 := <-ch:
		if !slices.Equal(ids(v3), []string{"B", "a"}) || !v3.Members[1].Draining || v3.Version <= v.Version {
			t.Fatalf("view %d: %v, want the newest view [B a] with a draining", v3.Version, ids(v3))
		}
	default:
		t.Fatal("no view after two changes")
	}
}

// keepAlives makes rec's later keep-alives pass on their responses and send the time each one
// arrives on the returned channel, dropping times that the channel has no room for.
func keepAlives(rec *recorder) <-chan time.Time {
	renewed := make(chan time.Time, 1)
	rec.keepAliveWith(func(inner clientv3.Lease, ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
		in, err := inner.KeepAlive(ctx, id)
		if err != nil {
			return nil, err
		}
		out := make(chan *clientv3.LeaseKeepAliveResponse, 16)
		go func() {
			defer close(out)
			for resp := range in {
				select {
				case renewed <- time.Now():
				default:
				}
				select {
				case out <- resp:
				case <-ctx.Done():
				}
			}
		}()
		return out, nil
	})
	return renewed
}

// stopAtEnd stops m's goroutines when the test ends, without a request: for a Members whose
// client is closed, which Leave cannot revoke.
func stopAtEnd(t *testing.T, m *Members) {
	t.Cleanup(func() {
		m.mu.Lock()
		for _, r := range []*run{m.keeper, m.loop} {
			if r != nil {
				r.cancel()
			}
		}
		m.keeper, m.loop = nil, nil
		m.mu.Unlock()
		m.wg.Wait()
	})
}

// TestATETC19Rejoin checks ETC-510 on a server: the client's keep-alive stream renews a member's
// lease; when the lease is revoked, or the member key deleted, behind the Members' back, the key
// is back, with its record on a new lease, within 1.5 s; while putting the key fails, the Members
// logs each failure at Warn and tries again every RetryPeriod until it succeeds; and once the
// client closes, right after a renewal at t0, the member leaves the views of another Members
// within [t0 + 2 s, t0 + 5 s]. The acceptance test's steps were written from the issue's text:
// the original text is unavailable.
func TestATETC19Rejoin(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	logs := &logRecorder{}
	c, rec := e.client(t)
	renewed := keepAlives(rec)
	a := NewMembers(c, e.prefix, WithTiming(T), WithLogger(slog.New(logs)))
	stopAtEnd(t, a)
	self := join(t, a, "a")
	key := memberKey(e.prefix, "a")

	// back waits for the member key to come back on a lease other than old, and returns it.
	back := func(step string, old clientv3.LeaseID) clientv3.LeaseID {
		t.Helper()
		start := time.Now()
		for {
			if kv := e.get(t, key); kv != nil && clientv3.LeaseID(kv.Lease) != old {
				if string(kv.Value) != encodeMember(self) || clientv3.LeaseID(kv.Lease) != memberLease(a) {
					t.Fatalf("%s: member key %q on lease %016x, want %q on %016x", step, kv.Value, kv.Lease, encodeMember(self), int64(memberLease(a)))
				}
				if _, granted := e.ttl(t, clientv3.LeaseID(kv.Lease)); granted != 3 {
					t.Errorf("%s: new lease granted for %d s, want 3", step, granted)
				}
				return clientv3.LeaseID(kv.Lease)
			}
			if time.Since(start) > 1500*time.Millisecond {
				t.Fatalf("%s: the member key is not back on a new lease after 1.5 s", step)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// The keep-alive stream renews the lease: after more than LeaseDuration, the key is there on
	// the same lease.
	first := memberLease(a)
	time.Sleep(T.LeaseDuration + 500*time.Millisecond)
	if kv := e.get(t, key); kv == nil || clientv3.LeaseID(kv.Lease) != first {
		t.Fatalf("member key after %v: %v, want it on lease %016x", T.LeaseDuration+500*time.Millisecond, kv, int64(first))
	}

	// A revoked lease is replaced.
	if _, err := e.raw.Revoke(ctx, first); err != nil {
		t.Fatal(err)
	}
	second := back("revoked lease", first)

	// A deleted key is put again.
	if _, err := e.raw.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	third := back("deleted key", second)
	if w := logs.warnings(); len(w) != 0 {
		t.Errorf("warnings %q, want none", w)
	}

	// While putting the key fails, each failure is logged at Warn and the next try follows
	// RetryPeriod later; the first that succeeds puts the key back.
	rec.failWith(func(r request) error {
		if r.name == "Lease.Grant" {
			return errFake
		}
		return nil
	})
	if _, err := e.raw.Revoke(ctx, third); err != nil {
		t.Fatal(err)
	}
	failures := func() int {
		n := 0
		for _, w := range logs.warnings() {
			if w != "etcd: putting the member key again failed: fake" {
				t.Fatalf("warnings %q, want only etcd: putting the member key again failed: fake", logs.warnings())
			}
			n++
		}
		return n
	}
	for deadline := time.Now().Add(1500 * time.Millisecond); failures() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no failure to put the key again logged 1.5 s after the revocation")
		}
	}
	before := failures()
	time.Sleep(3*T.RetryPeriod + T.RetryPeriod/2)
	if n := failures() - before; n < 2 || n > 4 {
		t.Errorf("%d more failures to put the key again in 3.5 RetryPeriods, want 3", n)
	}
	rec.failWith(nil)
	back("puts that failed", third)

	// The client closes right after a renewal; another Members sees the member leave.
	watcher, _ := e.members(t)
	ch, err := watcher.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitView(t, ch, time.Second, "a", func(v core.View) bool { return slices.Equal(ids(v), []string{"a"}) })
	for len(renewed) > 0 {
		<-renewed
	}
	t0 := <-renewed
	_ = c.Close()
	waitView(t, ch, 6*time.Second, "no member", func(v core.View) bool { return len(v.Members) == 0 })
	if gone := time.Since(t0); gone < 2*time.Second || gone > 5*time.Second {
		t.Fatalf("a left the views %v after its last renewal, want 2s to 5s", gone)
	}
}

// TestATETC20DrainingAndLeave checks ETC-530 and ETC-540 on a server: SetDraining before Join
// fails; setting the value Draining has sends no request; a change is one put on the member's
// lease and reaches the views; Leave revokes the lease and reads the group once, delivers the
// view without the member and closes every channel, after which Join, SetDraining and Watch
// return tenure.ErrClosed and Leave returns nil with no request; Leave before Join closes too;
// and a Leave whose revocation fails returns the error and stays joined, its lease renewed. The
// acceptance test's steps were written from the issue's text: the original text is
// unavailable.
func TestATETC20DrainingAndLeave(t *testing.T) {
	e := newEtcd(t)
	ctx := t.Context()
	a, rec := e.members(t)
	b, _ := e.members(t)
	err := a.SetDraining(ctx, true)
	wantErr(t, "SetDraining before Join", err, "etcd: SetDraining: not joined")
	wantRequests(t, "SetDraining before Join", rec)
	self := join(t, a, "a")
	join(t, b, "b")
	wantErr(t, "Join again", a.Join(ctx, self), "etcd: Join: already joined")
	ch, err := a.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitView(t, ch, time.Second, "a and b", func(v core.View) bool { return len(v.Members) == 2 })
	waitWatches(t, rec, 3) // the keeper's watch of the member key and the view loop's two

	rec.reset()
	if err := a.SetDraining(ctx, false); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "SetDraining(false) when not draining", rec)
	lease := memberLease(a)
	if err := a.SetDraining(ctx, true); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "SetDraining(true)", rec, "KV.Put")
	self.Draining = true
	if kv := e.get(t, memberKey(e.prefix, "a")); kv == nil || string(kv.Value) != encodeMember(self) || clientv3.LeaseID(kv.Lease) != lease {
		t.Fatalf("member key after SetDraining(true): %v, want %s on lease %016x", kv, encodeMember(self), int64(lease))
	}
	waitView(t, ch, time.Second, "a draining", func(v core.View) bool { return v.Members[0].Draining })

	other, err := b.Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rec.reset()
	if err := a.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	wantRequests(t, "Leave", rec, "Lease.Revoke", "KV.Txn")
	if kv := e.get(t, memberKey(e.prefix, "a")); kv != nil {
		t.Errorf("member key after Leave: %v, want none", kv)
	}
	if ttl, _ := e.ttl(t, lease); ttl != -1 {
		t.Errorf("member lease after Leave has TTL %d, want it revoked (-1)", ttl)
	}
	last := waitView(t, ch, time.Second, "no a", func(v core.View) bool { return slices.Equal(ids(v), []string{"b"}) })
	if v, open := <-ch; open {
		t.Fatalf("view %d after the last view %d, want a closed channel", v.Version, last.Version)
	}
	waitView(t, other, time.Second, "no a on b", func(v core.View) bool { return slices.Equal(ids(v), []string{"b"}) })
	rec.reset()
	for name, err := range map[string]error{
		"Join":        a.Join(ctx, self),
		"SetDraining": a.SetDraining(ctx, false),
	} {
		if !errors.Is(err, tenure.ErrClosed) {
			t.Errorf("%s after Leave = %v, want tenure.ErrClosed", name, err)
		}
	}
	if _, err := a.Watch(ctx); !errors.Is(err, tenure.ErrClosed) {
		t.Errorf("Watch after Leave = %v, want tenure.ErrClosed", err)
	}
	if err := a.Leave(ctx); err != nil {
		t.Errorf("Leave again = %v, want nil", err)
	}
	wantRequests(t, "after Leave", rec)

	// Leave before Join closes too, with no request.
	c, crec := e.members(t)
	if err := c.Leave(ctx); err != nil {
		t.Fatalf("Leave before Join = %v, want nil", err)
	}
	wantRequests(t, "Leave before Join", crec)
	if err := c.Join(ctx, core.Member{ID: "c", Slot: -1}); !errors.Is(err, tenure.ErrClosed) {
		t.Fatalf("Join after Leave = %v, want tenure.ErrClosed", err)
	}

	// A Leave whose revocation fails returns the error and stays joined.
	d, drec := e.members(t)
	join(t, d, "d")
	dLease := memberLease(d)
	failCtx, cancel := context.WithCancel(ctx)
	drec.onRequest(func(r request) {
		if r.name == "Lease.Revoke" {
			cancel()
		}
	})
	wantErr(t, "Leave with a failing revocation", d.Leave(failCtx), "etcd: Leave: context canceled")
	drec.onRequest(nil)
	time.Sleep(T.LeaseDuration - 500*time.Millisecond)
	if kv := e.get(t, memberKey(e.prefix, "d")); kv == nil || clientv3.LeaseID(kv.Lease) != dLease {
		t.Fatalf("member key after a failed Leave: %v, want it on lease %016x", kv, int64(dLease))
	}
	if ttl, _ := e.ttl(t, dLease); ttl < 1 {
		t.Errorf("member lease %v after a failed Leave has TTL %d, want it renewed (1 or more)", T.LeaseDuration-500*time.Millisecond, ttl)
	}
	if err := d.SetDraining(ctx, true); err != nil {
		t.Errorf("SetDraining after a failed Leave = %v, want nil", err)
	}
}

// TestMembersArguments checks the context, configuration and argument checks of Members, with no
// request.
func TestMembersArguments(t *testing.T) {
	rec := &recorder{}
	c := offlineClient(rec)
	m := NewMembers(c, "/p")
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	watchErr := func(_ <-chan core.View, err error) error { return err }
	long := strings.Repeat("m", 256)
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"Join canceled", m.Join(canceled, core.Member{}), "context canceled"},
		{"Join config", NewMembers(nil, "/p").Join(ctx, core.Member{}), "etcd: nil client"},
		{"Join invalid", m.Join(ctx, core.Member{ID: "a/b"}), `etcd: Join: core: invalid member: ID "a/b" contains '/'`},
		{"Join long", m.Join(ctx, core.Member{ID: long}), `etcd: Join: invalid member ID "` + long + `": is longer than 255 bytes`},
		{"SetDraining canceled", m.SetDraining(canceled, true), "context canceled"},
		{"SetDraining config", NewMembers(c, "").SetDraining(ctx, true), `etcd: invalid prefix "": is empty`},
		{"SetDraining not joined", m.SetDraining(ctx, true), "etcd: SetDraining: not joined"},
		{"Watch canceled", watchErr(m.Watch(canceled)), "context canceled"},
		{"Watch config", watchErr(NewMembers(nil, "/p").Watch(ctx)), "etcd: nil client"},
		{"Leave canceled", m.Leave(canceled), "context canceled"},
		{"Leave config", NewMembers(nil, "/p").Leave(ctx), "etcd: nil client"},
	}
	for _, tt := range tests {
		if got := errText(tt.err); got != tt.want {
			t.Errorf("%s = %s, want %s", tt.name, got, tt.want)
		}
	}
	if !errors.Is(m.Join(ctx, core.Member{ID: "", Slot: -1}), core.ErrInvalidMember) {
		t.Error("Join with an empty ID does not wrap core.ErrInvalidMember")
	}
	if n := rec.count(); n != 0 {
		t.Errorf("%d requests sent, want 0", n)
	}
}
