// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"encoding/csv"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// fakePod starts a server that answers /probe/<shard> with answer and returns it as a pod.
func fakePod(t *testing.T, name string, answer func(shard int) (status int, route string, delay time.Duration)) pod {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		shard, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/probe/"))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		status, route, delay := answer(shard)
		time.Sleep(delay)
		if route != "" {
			w.Header().Set("Tenure-Route", route)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(s.Close)
	return pod{name: name, addr: strings.TrimPrefix(s.URL, "http://")}
}

// TestProber probes two fake pods: shard 0's owner answers after 300 ms, shard 1 is always
// forwarded once, from pod a to pod b, shard 2 has no owner, shard 3's pods send it in a circle
// and shard 4's route leads to an address where nothing listens (AT-BEN-09).
func TestProber(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	nowhere := strings.TrimPrefix(closed.URL, "http://")
	closed.Close()
	var asked atomic.Int64 // requests for shard 3
	var a, b pod
	b = fakePod(t, "b", func(shard int) (int, string, time.Duration) {
		switch shard {
		case 0:
			return 200, "", 300 * time.Millisecond
		case 1:
			return 200, "", 0
		case 3:
			asked.Add(1)
			return 421, a.addr, 0
		case 4:
			return 421, nowhere, 0
		}
		return 421, "", 0
	})
	a = fakePod(t, "a", func(shard int) (int, string, time.Duration) {
		switch shard {
		case 0, 1:
			return 421, b.addr, 0
		case 3:
			asked.Add(1)
			return 421, b.addr, 0
		case 4:
			return 421, nowhere, 0
		}
		return 421, "", 0
	})
	// Probes start at pod a; b is known by its route alone.
	var out strings.Builder
	p := newProber(func() []pod { return []pod{a} }, &out)
	ctx, cancel := context.WithTimeout(t.Context(), 950*time.Millisecond)
	defer cancel()
	before := time.Now().UnixNano()
	if err := p.run(ctx, []int{0, 1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(strings.NewReader(out.String())).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(rows[0], ","); got != "unix_nano,shard,ok,hops,pod" {
		t.Errorf("the header is %s", got)
	}
	want := map[string]string{
		"0": "false,3," + b.addr, // a, b without an answer in time, a or its route again
		"1": "true,2," + b.addr,
		"2": "false,3,a",
		"3": "false,3,a",
		"4": "false,3,a",
	}
	times := make(map[string][]int64)
	for _, r := range rows[1:] {
		at, err := strconv.ParseInt(r[0], 10, 64)
		if err != nil || at < before || at > time.Now().UnixNano() {
			t.Fatalf("a probe at %s, %v", r[0], err)
		}
		times[r[1]] = append(times[r[1]], at)
		got := strings.Join(r[2:], ",")
		if r[1] == "0" { // the third hop starts over at a
			got = strings.Replace(got, ",a", ","+b.addr, 1)
		}
		if got != want[r[1]] {
			t.Errorf("a probe of shard %s: %s, want %s", r[1], got, want[r[1]])
		}
	}
	for shard := range want {
		at := times[shard]
		slices.Sort(at)
		if len(at) < 9 || len(at) > 10 {
			t.Errorf("shard %s was probed %d times in 950 ms, want every 100 ms", shard, len(at))
			continue
		}
		if mean := time.Duration(at[len(at)-1]-at[0]) / time.Duration(len(at)-1); mean < 90*time.Millisecond || mean > 115*time.Millisecond {
			t.Errorf("shard %s was probed every %v", shard, mean)
		}
	}
	if n, probes := int(asked.Load()), len(times["3"]); n != 3*probes {
		t.Errorf("%d probes of a shard sent in a circle asked %d times, want 3 each", probes, n)
	}
}

// TestProbeStart checks that probes start at every pod alike, that a probe goes on at another pod
// when one is gone, and that it fails when there is no pod.
func TestProbeStart(t *testing.T) {
	owner := func(int) (int, string, time.Duration) { return 200, "", 0 }
	a, b := fakePod(t, "a", owner), fakePod(t, "b", owner)
	p := newProber(func() []pod { return []pod{a, b} }, nil)
	first := make(map[string]int)
	for range 400 {
		r := p.probe(1)
		if !r.OK || r.Hops != 1 {
			t.Fatalf("a probe of an owned shard: %+v", r)
		}
		first[r.Pod]++
	}
	if first["a"] < 140 || first["b"] < 140 {
		t.Errorf("400 probes start at %v, want both pods alike", first)
	}

	closed := httptest.NewServer(http.NotFoundHandler())
	gone := pod{name: "gone", addr: strings.TrimPrefix(closed.URL, "http://")}
	closed.Close()
	p = newProber(func() []pod { return []pod{gone, a} }, nil)
	hops := make(map[int]int)
	for range 400 {
		r := p.probe(1)
		if r.OK != (r.Pod == "a") || !r.OK && r.Hops != 3 {
			t.Fatalf("a probe with one pod gone: %+v", r)
		}
		hops[r.Hops]++
	}
	if hops[1] == 0 || hops[2] == 0 || hops[3] == 0 {
		t.Errorf("400 probes with one of two pods gone took %v hops", hops)
	}

	p = newProber(func() []pod { return nil }, nil)
	if r := p.probe(1); r.OK || r.Hops != 0 || r.Pod != "" {
		t.Errorf("a probe without pods: %+v", r)
	}
}

// TestProbeSample checks that up to 64 shards are all probed, and of more a sample of 64 distinct
// ones that never changes, which is written down.
func TestProbeSample(t *testing.T) {
	for _, n := range []int{1, 64} {
		if s := sample(n); len(s) != n || s[0] != 0 || s[n-1] != n-1 || !slices.IsSorted(s) {
			t.Errorf("sample(%d) = %v, want every shard", n, s)
		}
	}
	s := sample(4096)
	if len(s) != 64 || !slices.IsSorted(s) || len(slices.Compact(slices.Clone(s))) != 64 || s[0] < 0 || s[63] > 4095 {
		t.Errorf("sample(4096) = %v, want 64 distinct shards in order", s)
	}
	if s[63]-s[0] < 2048 {
		t.Errorf("sample(4096) = %v, want shards from the whole space", s)
	}
	if !slices.Equal(s, sample(4096)) {
		t.Error("two samples of 4096 shards differ")
	}
	path := filepath.Join(t.TempDir(), "shards.csv")
	if err := writeShards(path, []int{3, 10}); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(path); err != nil || string(b) != "shard\n3\n10\n" { //nolint:gosec // G304: a file this test wrote
		t.Errorf("the sample is written as %q, %v", b, err)
	}
}

// TestReadyPods checks which pods a probe may start at.
func TestReadyPods(t *testing.T) {
	item := func(name, ip string, ready corev1.ConditionStatus, deleted bool) corev1.Pod {
		p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.PodStatus{PodIP: ip, Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}, {Type: corev1.PodReady, Status: ready},
		}}}
		if deleted {
			p.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		}
		return p
	}
	got := readyPods([]corev1.Pod{
		item("a", "10.0.0.1", corev1.ConditionTrue, false), item("starting", "10.0.0.2", corev1.ConditionFalse, false),
		item("leaving", "10.0.0.3", corev1.ConditionTrue, true), item("pending", "", corev1.ConditionTrue, false),
	})
	if len(got) != 1 || got[0] != (pod{"a", "10.0.0.1:8080"}) {
		t.Errorf("the ready pods are %v, want a at 10.0.0.1:8080", got)
	}
}

// TestWaitForFile checks that the wait ends when the file appears and when its context ends.
func TestWaitForFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.json")
	done := make(chan struct{})
	go func() {
		defer close(done)
		waitForFile(t.Context(), path)
	}()
	select {
	case <-done:
		t.Fatal("the wait ended without the file")
	case <-time.After(250 * time.Millisecond):
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the wait goes on though the file exists")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	waitForFile(ctx, path+"x")
}
