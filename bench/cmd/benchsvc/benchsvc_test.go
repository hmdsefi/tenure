// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/memstore"
	"github.com/hmdsefi/tenure/static"
)

// A buffer collects the lines of a lineWriter.
type buffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *buffer) lines() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Split(strings.TrimSuffix(b.b.String(), "\n"), "\n")
}

// get returns the answer of h to a GET of path.
func get(h http.Handler, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

// TestBenchsvcHandler runs two nodes on one memstore and a shared static list. Each shard's probe
// answers 200 on its owner and 421 with the owner's address on the other node; the table is
// debughttp's; and the event lines hold debughttp's event objects (AT-BEN-08).
func TestBenchsvcHandler(t *testing.T) {
	const shards = 8
	members, err := static.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	store := memstore.New(nil)
	addrs := []string{"10.0.0.1:8080", "10.0.0.2:8080"}
	nodes := make([]*tenure.Node, 2)
	handlers := make([]http.Handler, 2)
	outs := make([]*buffer, 2)
	for i, id := range []string{"a", "b"} {
		outs[i] = new(buffer)
		cfg := config(tenure.Member{ID: id, Addr: addrs[i]}, members.Share(), store, shards, 0, &lineWriter{w: outs[i]})
		if cfg.Timing != core.DefaultTiming || cfg.Spaces[0].Name != "bench" || cfg.Spaces[0].Fenced {
			t.Fatalf("the node has timing %+v and space %+v", cfg.Timing, cfg.Spaces[0])
		}
		n, err := tenure.Start(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		nodes[i], handlers[i] = n, newHandler(n)
	}
	probe := func(i, shard int) (int, string) {
		r := get(handlers[i], "/probe/"+strconv.Itoa(shard))
		return r.Code, r.Header().Get("Tenure-Route")
	}
	converged := func() bool {
		for shard := range shards {
			c0, r0 := probe(0, shard)
			c1, r1 := probe(1, shard)
			if (c0 != 200 || c1 != 421 || r1 != addrs[0]) && (c1 != 200 || c0 != 421 || r0 != addrs[1]) {
				return false
			}
		}
		return true
	}
	for deadline := time.Now().Add(30 * time.Second); !converged(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the probes do not agree on one owner per shard, with its address from the other node")
		}
	}
	owned := 0
	for shard := range shards {
		if code, route := probe(0, shard); code == 200 {
			owned++
			if route != "" {
				t.Errorf("the owner of shard %d answers with the route %q", shard, route)
			}
		}
	}
	if owned != shards/2 {
		t.Errorf("node a owns %d of %d shards, want half", owned, shards)
	}
	for _, path := range []string{"/probe/8", "/probe/-1", "/probe/x", "/probe/01", "/probe/", "/other"} {
		if r := get(handlers[0], path); r.Code != http.StatusNotFound {
			t.Errorf("GET %s answers %d, want 404", path, r.Code)
		}
	}
	now := time.Now().UnixNano()
	if at, err := strconv.ParseInt(strings.TrimSpace(get(handlers[0], "/clock").Body.String()), 10, 64); err != nil || at < now || at > time.Now().UnixNano() {
		t.Errorf("/clock says %d, %v, at %d", at, err, now)
	}

	var table struct {
		Member struct {
			ID string `json:"id"`
		} `json:"member"`
		Spaces []struct {
			Name string `json:"name"`
			Rows []struct {
				Shard int    `json:"shard"`
				State string `json:"state"`
				Route string `json:"route"`
			} `json:"rows"`
		} `json:"spaces"`
	}
	if err := json.Unmarshal(get(handlers[1], "/debug/tenure/table").Body.Bytes(), &table); err != nil {
		t.Fatal(err)
	}
	if table.Member.ID != "b" || len(table.Spaces) != 1 || table.Spaces[0].Name != "bench" || len(table.Spaces[0].Rows) != shards {
		t.Errorf("the table is %+v", table)
	}

	// After the drain the node keeps answering until it is closed.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for _, n := range nodes {
		if err := n.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if r := get(handlers[0], "/probe/0"); r.Code != http.StatusServiceUnavailable {
		t.Errorf("a closed node answers a probe with %d, want 503", r.Code)
	}
	compareEvents(t, outs[0], handlers[0])
}

// compareEvents checks that every line of out is an event in debughttp's encoding, byte for byte
// after compaction: the node's recent events are all its events here.
func compareEvents(t *testing.T, out *buffer, h http.Handler) {
	t.Helper()
	var served struct {
		Events []json.RawMessage `json:"events"`
	}
	if err := json.Unmarshal(get(h, "/debug/tenure/events").Body.Bytes(), &served); err != nil {
		t.Fatal(err)
	}
	lines := out.lines()
	if len(lines) != len(served.Events) || len(lines) < 10 {
		t.Fatalf("%d event lines and %d events in debughttp", len(lines), len(served.Events))
	}
	for i, l := range lines {
		var want bytes.Buffer
		if err := json.Compact(&want, served.Events[i]); err != nil {
			t.Fatal(err)
		}
		if l != `{"event":`+want.String()+`}` {
			t.Errorf("event line %d is\n%s\ndebughttp has\n%s", i, l, want.String())
		}
	}
}

// TestEventValues checks the encoding of the values the two nodes' events do not have: an error,
// a duration and text with characters that JSON may escape.
func TestEventValues(t *testing.T) {
	out := new(buffer)
	l := newEventLog(&lineWriter{w: out})
	at := time.Date(2026, 12, 1, 10, 0, 0, 123, time.FixedZone("", 3600))
	logger := l.logger().With("member", "a", "holder", "a/1")
	logger.Info("tenure: shard acquire failed", "space", "bench", "shard", 3, "retry_after", 2*time.Second, "error", errors.New("a < b & \"c\""))
	l.onEvent(tenure.Event{Seq: 7, Time: at, Kind: tenure.EventShardAcquireFailed})
	logger.Info("tenure: node draining")
	l.onEvent(tenure.Event{Seq: 8, Time: at, Kind: tenure.EventNodeDraining})
	want := []string{
		`{"event":{"seq":7,"time":"2026-12-01T09:00:00.000000123Z","kind":"shard.acquire_failed","space":"bench","shard":3,"retry_after":"2s","error":"a < b & \"c\""}}`,
		`{"event":{"seq":8,"time":"2026-12-01T09:00:00.000000123Z","kind":"node.draining"}}`,
	}
	if got := out.lines(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("the lines are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestRequestCounts checks that the RoundTripper counts each request by method and resource path,
// failed ones too, and sends it on, and that the counts are written at the start, every period
// and at the end (AT-BEN-08).
func TestRequestCounts(t *testing.T) {
	var sent []string
	failure := errors.New("no server")
	c := newRequestCounts()
	rt := c.wrap(roundTripper(func(r *http.Request) (*http.Response, error) {
		sent = append(sent, r.Method+" "+r.URL.Path)
		return nil, failure
	}))
	out := new(buffer)
	stop := c.report(&lineWriter{w: out}, 20*time.Millisecond)
	const leases = "/apis/coordination.k8s.io/v1/namespaces/ns/leases"
	for _, r := range [][2]string{{"PUT", leases + "/bench-bench-1"}, {"PUT", leases + "/bench-member-a"}, {"GET", leases}, {"GET", "/version"}, {"POST", leases}} {
		req := httptest.NewRequest(r[0], "http://api"+r[1]+"?watch=1", nil)
		resp, err := rt.RoundTrip(req) //nolint:bodyclose // there is no response
		if resp != nil || !errors.Is(err, failure) {
			t.Errorf("the RoundTripper returns %v, %v", resp, err)
		}
	}
	if len(sent) != 5 || sent[0] != "PUT "+leases+"/bench-bench-1" {
		t.Errorf("the next RoundTripper got %q", sent)
	}
	for deadline := time.Now().Add(10 * time.Second); len(out.lines()) < 4; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the counts are not written again")
		}
	}
	stop()
	lines := out.lines()
	if !strings.HasSuffix(lines[0], `"requests":[]}`) {
		t.Errorf("the first line is %s, want no requests", lines[0])
	}
	last := lines[len(lines)-1]
	want := `"requests":[{"method":"GET","path":"` + leases + `","count":1},{"method":"POST","path":"` + leases + `","count":1},` +
		`{"method":"PUT","path":"` + leases + `","count":2},{"method":"GET","path":"/version","count":1}]}`
	if !strings.HasPrefix(last, `{"unix_nano":1`) || !strings.HasSuffix(last, want) {
		t.Errorf("the last line is\n%s\nwant it to end in\n%s", last, want)
	}
	time.Sleep(50 * time.Millisecond)
	if n := len(out.lines()); n != len(lines) {
		t.Error("lines are written after the end")
	}

	// Between two periods, only the line at the end has the latest counts.
	out = new(buffer)
	stop = c.report(&lineWriter{w: out}, time.Hour)
	_, _ = rt.RoundTrip(httptest.NewRequest(http.MethodDelete, "http://api"+leases+"/x", nil)) //nolint:bodyclose // there is no response
	stop()
	if lines := out.lines(); len(lines) != 2 || strings.Contains(lines[0], "DELETE") || !strings.Contains(lines[1], "DELETE") {
		t.Errorf("a report that ends within its first period writes\n%s", strings.Join(lines, "\n"))
	}
}

// TestStartNode checks that a start that fails is tried again until it succeeds, or until the
// process is told to stop.
func TestStartNode(t *testing.T) {
	failure, want := errors.New("no route to host"), new(tenure.Node)
	calls := 0
	got, err := startNode(t.Context(), func() (*tenure.Node, error) {
		if calls++; calls < 3 {
			return nil, failure
		}
		return want, nil
	})
	if got != want || err != nil || calls != 3 {
		t.Errorf("after %d calls startNode returns %p, %v, want the third call's node", calls, got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	if _, err := startNode(ctx, func() (*tenure.Node, error) { cancel(); return nil, failure }); !errors.Is(err, failure) {
		t.Errorf("a process told to stop gets %v, want the error of the start", err)
	}
}

// TestRunNeedsPod checks the error outside a pod.
func TestRunNeedsPod(t *testing.T) {
	for _, key := range []string{"POD_NAME", "POD_IP", "POD_NAMESPACE"} {
		if os.Getenv(key) != "" {
			t.Skipf("%s is set", key)
		}
	}
	if err := run(t.Context(), io.Discard, 64, 0, false); err == nil || err.Error() != "POD_NAME is not set" {
		t.Errorf("run outside a pod returns %v", err)
	}
}
