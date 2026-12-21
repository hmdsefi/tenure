// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

	"github.com/hmdsefi/tenure/bench/internal/e3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

// A fakeGroup serves the tables of two pods, a and b, with one shard.
type fakeGroup struct {
	// disagree makes the pods disagree on the owner.
	disagree atomic.Bool
	servers  []*httptest.Server
	offset   time.Duration // of the pods' clocks
}

func newFakeGroup(t *testing.T) *fakeGroup {
	t.Helper()
	g := new(fakeGroup)
	for _, name := range []string{"a", "b"} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/clock":
				_, _ = fmt.Fprintln(w, time.Now().Add(g.offset).UnixNano())
			case "/debug/tenure/table":
				state, route := "idle", "a"
				if name == "a" {
					state = "owned"
				} else if g.disagree.Load() {
					route = "b"
				}
				_, _ = fmt.Fprintf(w, `{"member": {"id": %q}, "spaces": [{"name": "bench", "rows": [{"shard": 0, "route": %q, "state": %q, "holder": "a/1", "term": 7}]}]}`, name, route, state)
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(s.Close)
		g.servers = append(g.servers, s)
	}
	return g
}

func (g *fakeGroup) targets() []target {
	out := make([]target, 2)
	for i, s := range g.servers {
		out[i] = target{name: "ab"[i : i+1], node: "n" + strconv.Itoa(i), addr: strings.TrimPrefix(s.URL, "http://")}
	}
	return out
}

// testCollector returns a collector of g with short waits.
func (g *fakeGroup) testCollector(t *testing.T) *collector {
	t.Helper()
	c := newCollector(t.TempDir(), 1)
	if c.poll != 100*time.Millisecond || c.settle <= 11*time.Second || c.fixed != 60*time.Second || c.after != 30*time.Second {
		t.Fatalf("collect polls every %v, waits %v before the change, %v after it and %v after convergence", c.poll, c.settle, c.fixed, c.after)
	}
	c.targets = g.targets
	c.poll, c.settle, c.fixed, c.after, c.patient = 10*time.Millisecond, 50*time.Millisecond, 200*time.Millisecond, 500*time.Millisecond, 10*time.Second
	return c
}

// trigger records the change now, as "collect trigger" does.
func trigger(t *testing.T, out string) {
	t.Helper()
	if err := command(t.Context(), []string{"trigger", "-out", out}, io.Discard); err != nil {
		t.Error(err)
	}
}

// convergence returns how long after trigger the last disagreement of samples ended, as
// benchreport computes it.
func convergence(t *testing.T, samples []e3.Sample, trigger int64) time.Duration {
	t.Helper()
	d := &e3.Data{Run: e3.Run{Shards: 1, Trigger: trigger}, Samples: samples}
	v, err := d.Convergence()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// TestCollectStopsAfterConvergence checks that a run over pods that converge 1.2 s after the
// trigger, long after the change has been carried out, ends the given time after that, with the
// 1.2 s in its tables (AT-BEN-12).
func TestCollectStopsAfterConvergence(t *testing.T) {
	g := newFakeGroup(t)
	c := g.testCollector(t)
	c.settle = 300 * time.Millisecond
	began := time.Now()
	at, end, err := c.run(t.Context(), func(context.Context) error {
		if d := time.Since(began); d < 290*time.Millisecond {
			t.Errorf("the group counts as converged after %v, want it to have agreed for 300 ms", d)
		}
		go func() {
			time.Sleep(100 * time.Millisecond)
			trigger(t, c.out)
			g.disagree.Store(true)
			time.Sleep(1200 * time.Millisecond)
			g.disagree.Store(false)
		}()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	took := convergence(t, c.samples, at)
	if took < 1200*time.Millisecond || took > 1500*time.Millisecond {
		t.Errorf("the tables say that convergence took %v, want 1.2 s", took)
	}
	if rest := time.Duration(end-at) - took; rest < 450*time.Millisecond || rest > 900*time.Millisecond {
		t.Errorf("the run ended %v after convergence, want 500 ms", rest)
	}
	if r := c.samples[0].Pods[0].Rows; len(r) != 1 || r[0] != (e3.Row{State: "owned", Holder: "a/1", Term: 7, Route: "a"}) {
		t.Errorf("the row of pod a is %+v", r)
	}
	if len(c.samples) != 3 || c.polls < 50 {
		t.Errorf("%d tables kept of %d polls, want the first, the disagreement and the agreement", len(c.samples), c.polls)
	}
	if err := c.writeSamples(); err != nil {
		t.Fatal(err)
	}
}

// TestCollectWaitsForChange checks that a run in which nothing disagrees ends the given time
// after the change has been carried out, not after the trigger, and that a group that disagrees
// again keeps the run going.
func TestCollectWaitsForChange(t *testing.T) {
	g := newFakeGroup(t)
	c := g.testCollector(t)
	start := func(context.Context) error { trigger(t, c.out); return nil }
	at, end, err := c.run(t.Context(), start)
	if err != nil {
		t.Fatal(err)
	}
	if d := time.Duration(end - at); d < 690*time.Millisecond || d > 1100*time.Millisecond {
		t.Errorf("a run without a change took %v, want 200 ms and 500 ms more", d)
	}
	if v := convergence(t, c.samples, at); v != 0 {
		t.Errorf("convergence took %v in a group that never disagreed", v)
	}

	c = g.testCollector(t)
	var done atomic.Int64
	c.rolledOut = func(context.Context) (bool, error) {
		if time.Since(time.Unix(0, done.Load())) < 400*time.Millisecond {
			return false, nil
		}
		return true, nil
	}
	start = func(context.Context) error {
		trigger(t, c.out)
		done.Store(time.Now().UnixNano())
		time.AfterFunc(700*time.Millisecond, func() { g.disagree.Store(true) })
		time.AfterFunc(800*time.Millisecond, func() { g.disagree.Store(false) })
		return nil
	}
	if at, end, err = c.run(t.Context(), start); err != nil {
		t.Fatal(err)
	}
	if d := time.Duration(end - at); d < 1290*time.Millisecond || d > 1700*time.Millisecond {
		t.Errorf("a run that disagreed again until 800 ms took %v, want 500 ms more", d)
	}
}

// TestCollectFailures checks the runs that cannot be measured: a change before the group has
// converged, a group that never converges, a change that is never carried out, and errors of
// the workload and the clocks.
func TestCollectFailures(t *testing.T) {
	failure := errors.New("no workload")
	for _, tc := range []struct {
		name  string
		setup func(g *fakeGroup, c *collector)
		want  string
	}{
		{"early trigger", func(g *fakeGroup, c *collector) { g.disagree.Store(true); trigger(t, c.out) }, "the change came before the group had converged"},
		{"never converged", func(g *fakeGroup, _ *collector) { g.disagree.Store(true) }, "the group has not converged within 300ms"},
		{"never carried out", func(_ *fakeGroup, c *collector) {
			c.rolledOut = func(context.Context) (bool, error) { return false, nil }
		}, "the change has not been carried out within 300ms"},
		{"disagreement for good", func(g *fakeGroup, c *collector) {
			c.rolledOut = func(context.Context) (bool, error) { g.disagree.Store(true); return true, nil }
		}, "the group has not converged within 300ms of the change"},
		{"never changed", func(_ *fakeGroup, c *collector) {
			c.changed = func(int64) int64 { return 0 }
		}, "the change was not made within 300ms of the trigger"},
		{"workload error", func(_ *fakeGroup, c *collector) {
			c.rolledOut = func(context.Context) (bool, error) { return false, failure }
		}, "no workload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newFakeGroup(t)
			c := g.testCollector(t)
			c.patient, c.after = 300*time.Millisecond, 100*time.Millisecond
			tc.setup(g, c)
			_, _, err := c.run(t.Context(), func(context.Context) error { trigger(t, c.out); return nil })
			if err == nil || err.Error() != tc.want {
				t.Errorf("run returns %v, want %s", err, tc.want)
			}
		})
	}
	g := newFakeGroup(t)
	c := g.testCollector(t)
	if _, _, err := c.run(t.Context(), func(context.Context) error { return failure }); !errors.Is(err, failure) {
		t.Errorf("run returns %v, want the error of converged", err)
	}
}

// TestCollectStartsAtChange checks that a run begins when the change is seen and not at the trigger
// that announces it.
func TestCollectStartsAtChange(t *testing.T) {
	g := newFakeGroup(t)
	c := g.testCollector(t)
	var announced, seen atomic.Int64
	c.changed = func(since int64) int64 {
		announced.Store(since)
		return seen.Load()
	}
	at, end, err := c.run(t.Context(), func(context.Context) error {
		trigger(t, c.out)
		time.AfterFunc(300*time.Millisecond, func() { seen.Store(time.Now().UnixNano()) })
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if at != seen.Load() || time.Duration(at-announced.Load()) < 290*time.Millisecond {
		t.Errorf("the run begins at %d, the trigger was at %d and the change at %d", at, announced.Load(), seen.Load())
	}
	if d := time.Duration(end - at); d < 690*time.Millisecond {
		t.Errorf("the run took %v from the change, want at least 700 ms", d)
	}

	c = g.testCollector(t)
	c.least = 1500 * time.Millisecond
	if at, end, err = c.run(t.Context(), func(context.Context) error { trigger(t, c.out); return nil }); err != nil {
		t.Fatal(err)
	}
	if d := time.Duration(end - at); d < c.least || d > c.least+300*time.Millisecond {
		t.Errorf("a run of at least 1.5 s took %v", d)
	}
}

// TestWatchGeneration checks that a change of a workload is seen when its generation grows, and
// not when only its status does.
func TestWatchGeneration(t *testing.T) {
	for _, kind := range []string{"deployment", "statefulset"} {
		d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "ns", Generation: 4}}
		s := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "x", Namespace: "ns", Generation: 4}}
		client := fake.NewClientset(d, s)
		update := func(generation int64, replicas int32) {
			t.Helper()
			d, s := d.DeepCopy(), s.DeepCopy()
			d.Generation, d.Status.Replicas = generation, replicas
			s.Generation, s.Status.Replicas = generation, replicas
			var err error
			if kind == "deployment" {
				_, err = client.AppsV1().Deployments("ns").Update(t.Context(), d, metav1.UpdateOptions{})
			} else {
				_, err = client.AppsV1().StatefulSets("ns").Update(t.Context(), s, metav1.UpdateOptions{})
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		changed, err := watchGeneration(t.Context(), client, "ns", kind+"/x", 4)
		if err != nil {
			t.Fatal(err)
		}
		update(4, 9)
		time.Sleep(50 * time.Millisecond)
		if at := changed(0); at != 0 {
			t.Errorf("%s: a change of the status counts as one of the workload", kind)
		}
		before := time.Now().UnixNano()
		update(5, 9)
		for deadline := time.Now().Add(10 * time.Second); changed(0) == 0; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: a new generation is not seen", kind)
			}
		}
		if at := changed(0); at < before || at > time.Now().UnixNano() {
			t.Errorf("%s: the change was seen at %d", kind, at)
		}
		first := changed(0)
		update(6, 9)
		time.Sleep(20 * time.Millisecond)
		if changed(0) != first {
			t.Errorf("%s: a second change moves the time of the first", kind)
		}
	}
}

// TestLeavingPodAnswers checks that a pod that is being deleted and hangs holds a poll up for no
// longer than the poll interval, while another pod gets more time to answer.
func TestLeavingPodAnswers(t *testing.T) {
	g := newFakeGroup(t)
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(150 * time.Millisecond)
		_, _ = io.WriteString(w, `{"spaces": [{"rows": [{"shard": 0, "route": "a", "state": "idle"}]}]}`)
	}))
	t.Cleanup(slow.Close)
	c := g.testCollector(t)
	c.poll = 50 * time.Millisecond
	for _, leaving := range []bool{true, false} {
		c.targets = func() []target {
			return append(g.targets(), target{name: "c", addr: strings.TrimPrefix(slow.URL, "http://"), leaving: leaving})
		}
		start := time.Now()
		agreed := c.sample(t.Context())
		took := time.Since(start)
		rows := c.samples[len(c.samples)-1].Pods[2].Rows
		if !agreed || (rows == nil) != leaving || (took < 140*time.Millisecond) != leaving {
			t.Errorf("with a slow pod, leaving %v: converged %v after %v, with its rows %v", leaving, agreed, took, rows)
		}
	}
}

// TestClocks checks the offset measured for clocks 5 s ahead, once per node.
func TestClocks(t *testing.T) {
	g := newFakeGroup(t)
	g.offset = 5 * time.Second
	c := g.testCollector(t)
	targets := g.targets()
	c.targets = func() []target {
		return append(slices.Clone(targets), target{name: "c", node: "n1", addr: targets[1].addr}, target{name: "new", node: "n9"}, target{name: "old", node: "n8", addr: "127.0.0.1:1", leaving: true})
	}
	clocks, err := c.clocks(t.Context(), "start")
	if err != nil {
		t.Fatal(err)
	}
	if len(clocks) != 2 || clocks[0].Node != "n0" || clocks[1].Node != "n1" {
		t.Fatalf("the clocks are %+v, want one for n0 and one for n1", clocks)
	}
	for _, x := range clocks {
		if off := time.Duration(x.Offset) - 5*time.Second; x.When != "start" || x.RTT <= 0 || off.Abs() > time.Duration(x.RTT) {
			t.Errorf("a clock 5 s ahead is measured as %+v", x)
		}
	}
	c.targets = func() []target { return nil }
	if _, err := c.clocks(t.Context(), "end"); err == nil {
		t.Error("no pod gives no error")
	}
}

// TestPodGroup checks the pods' record through a StatefulSet's replacement of a pod: each pod by
// its UID, when it was seen and deleted, and when its output can be read.
func TestPodGroup(t *testing.T) {
	var started []string
	g := newPodGroup(func(p *corev1.Pod) { started = append(started, string(p.UID)) })
	p := func(uid, ip string, running, leaving bool) *corev1.Pod {
		x := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "benchsvc-0", UID: types.UID(uid)}, Spec: corev1.PodSpec{NodeName: "n1"}, Status: corev1.PodStatus{PodIP: ip}}
		if running {
			x.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
		}
		if leaving {
			x.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		}
		return x
	}
	at := func(s int64) time.Time { return time.Unix(s, 0) }
	g.update(p("1", "", false, false), at(1))
	if got := g.targets(); len(got) != 1 || got[0].addr != "" || len(started) != 0 {
		t.Errorf("a pod without an address: targets %+v, started %v", got, started)
	}
	g.update(p("1", "10.0.0.1", true, false), at(2))
	g.update(p("1", "10.0.0.1", true, false), at(3))
	g.update(p("1", "10.0.0.1", true, true), at(4))
	if got := g.targets(); len(got) != 1 || got[0] != (target{"benchsvc-0", "n1", "10.0.0.1:8080", true}) {
		t.Errorf("a pod being deleted: targets %+v", got)
	}
	g.update(p("1", "10.0.0.1", true, true), at(5))
	g.remove("1", at(5))
	g.remove("1", at(6))
	g.update(p("2", "10.0.0.2", true, false), at(7))
	if got := g.targets(); len(got) != 1 || got[0].addr != "10.0.0.2:8080" || got[0].leaving {
		t.Errorf("after the replacement: targets %+v", got)
	}
	if !slices.Equal(started, []string{"1", "2"}) {
		t.Errorf("the output of %v was followed, want each pod once", started)
	}
	for since, want := range map[int64]int64{1: 4, 4: 4, 5: 5, 6: 0} {
		if got := g.deletedSince(at(since).UnixNano()); got != 0 && got != at(want).UnixNano() || got == 0 && want != 0 {
			t.Errorf("a pod was seen being deleted since %d s at %d, want %d s", since, got, want)
		}
	}
	if name := g.restarted(); name != "" {
		t.Errorf("the container of %s counts as restarted", name)
	}
	again := p("2", "10.0.0.2", true, false)
	again.Status.ContainerStatuses[0].RestartCount = 1
	g.update(again, at(8))
	if name := g.restarted(); name != "benchsvc-0" {
		t.Errorf("a restarted container is reported as of %q", name)
	}
	want := []e3.Pod{
		{Name: "benchsvc-0", UID: "1", Node: "n1", Seen: at(1).UnixNano(), Leaving: at(4).UnixNano(), Deleted: at(5).UnixNano()},
		{Name: "benchsvc-0", UID: "2", Node: "n1", Seen: at(7).UnixNano()},
	}
	if got := g.seen(); !slices.Equal(got, want) {
		t.Errorf("the pods seen are %+v, want %+v", got, want)
	}
}

// TestPodLogs checks that the lines benchsvc writes become the files benchreport reads.
func TestPodLogs(t *testing.T) {
	dir := t.TempDir()
	l, err := newPodLogs(dir)
	if err != nil {
		t.Fatal(err)
	}
	text := `{"unix_nano":100,"requests":[]}
{"event":{"seq":1,"time":"2026-12-01T10:00:00.5Z","kind":"shard.acquired","space":"bench","shard":3,"term":9}}
a message on standard error
{"unix_nano":200,"requests":[{"method":"GET","path":"/a","count":2},{"method":"PUT","path":"/a","count":5}]}
`
	if err := l.read("p", strings.NewReader(text)); err != nil {
		t.Fatal(err)
	}
	if err := l.read("p", strings.NewReader(`{"unix_nano":200,"requests":[{"method":"GET","path":"/a,b","count":2}]}`)); err == nil {
		t.Error("a path with a comma is written")
	}
	if err := l.close(); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(dir, "writes.csv")); err != nil || string(b) != "unix_nano,pod,method,path,count\n100,p,GET,/,0\n200,p,GET,/a,2\n200,p,PUT,/a,5\n" { //nolint:gosec // G304: a file this test wrote
		t.Errorf("writes.csv is\n%s, %v", b, err)
	}

	// The rest of a run, so that package e3 reads it all back.
	run := e3.Run{Shards: 1, Trigger: 1, End: 2, ProbeInterval: 1, PollInterval: 1, RetryPeriod: 1}
	b, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}
	if err := mark(dir, markDone, string(b)); err != nil {
		t.Fatal(err)
	}
	c := newCollector(dir, 1)
	c.samples = []e3.Sample{{UnixNano: 5, Pods: []e3.PodTable{{Pod: "p", Rows: []e3.Row{{State: "owned", Holder: "p/1", Term: 9, Route: "p"}}}}}}
	if err := c.writeSamples(); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"probes.csv.gz": "", "apiserver.csv": e3.APIServerHeader + "\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e3.Read(dir); err == nil || !strings.Contains(err.Error(), "probes.csv.gz") {
		t.Fatalf("a run with empty probes reads as %v", err)
	}
	gzipTo(t, filepath.Join(dir, "probes.csv.gz"), e3.ProbeHeader+"\n1,0,true,1,p\n")
	d, err := e3.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := (e3.Event{Pod: "p", Time: time.Date(2026, 12, 1, 10, 0, 0, 5e8, time.UTC), Kind: "shard.acquired", Shard: 3, Term: 9}); len(d.Events) != 1 || d.Events[0] != want {
		t.Errorf("the events read back are %+v, want %+v", d.Events, want)
	}
	if len(d.Samples) != 1 || !e3.Converged(d.Samples[0].Pods, 1) {
		t.Errorf("the tables read back are %+v", d.Samples)
	}
}

// gzipTo writes text to path, compressed.
func gzipTo(t *testing.T, path, text string) {
	t.Helper()
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	if _, err := z.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestComplete checks when a rollout counts as complete.
func TestComplete(t *testing.T) {
	done := rolloutStatus{generation: 4, observed: 4, wanted: 3, replicas: 3, updated: 3, ready: 3, available: 3}
	if !done.complete(3) {
		t.Error("a complete rollout does not count")
	}
	for name, change := range map[string]func(s *rolloutStatus){
		"the change is not made yet": func(s *rolloutStatus) { s.generation, s.observed = 3, 3 },
		"not observed":               func(s *rolloutStatus) { s.observed = 3 },
		"an old pod left":            func(s *rolloutStatus) { s.replicas = 4 },
		"a pod not updated":          func(s *rolloutStatus) { s.updated = 2 },
		"a pod not ready":            func(s *rolloutStatus) { s.ready = 2 },
		"a pod not available":        func(s *rolloutStatus) { s.available = 2 },
	} {
		s := done
		change(&s)
		if s.complete(3) {
			t.Errorf("%s, and the rollout counts as complete", name)
		}
	}
}

// TestStatus checks the status read from both kinds of workload.
func TestStatus(t *testing.T) {
	three := int32(3)
	client := fake.NewClientset(
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "d", Namespace: "ns", Generation: 4}, Spec: appsv1.DeploymentSpec{Replicas: &three},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 5, Replicas: 6, UpdatedReplicas: 7, ReadyReplicas: 8, AvailableReplicas: 9},
		},
		&appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns", Generation: 4},
			Status:     appsv1.StatefulSetStatus{ObservedGeneration: 5, Replicas: 6, UpdatedReplicas: 7, ReadyReplicas: 8, AvailableReplicas: 9},
		})
	want := rolloutStatus{generation: 4, observed: 5, wanted: 3, replicas: 6, updated: 7, ready: 8, available: 9}
	if got, err := status(t.Context(), client, "ns", "deployment/d"); err != nil || got != want {
		t.Errorf("the Deployment's status is %+v, %v, want %+v", got, err, want)
	}
	want.wanted = 1 // the default
	if got, err := status(t.Context(), client, "ns", "statefulset/s"); err != nil || got != want {
		t.Errorf("the StatefulSet's status is %+v, %v, want %+v", got, err, want)
	}
	for _, w := range []string{"deployment/x", "job/d", "d"} {
		if _, err := status(t.Context(), client, "ns", w); err == nil {
			t.Errorf("the status of %s has no error", w)
		}
	}
}

// TestCommands checks the subcommands run.sh uses.
func TestCommands(t *testing.T) {
	dir := t.TempDir()
	do := func(args ...string) (string, error) {
		var b bytes.Buffer
		err := command(t.Context(), args, &b)
		return b.String(), err
	}
	before := time.Now().UnixNano()
	for _, sub := range []string{"now", "trigger"} {
		out, err := do(sub, "-out", dir)
		at, perr := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
		if err != nil || perr != nil || at < before || at > time.Now().UnixNano() {
			t.Errorf("collect %s prints %q, %v", sub, out, err)
		}
		if got, ok, err := readTrigger(dir); sub == "trigger" && (err != nil || !ok || got != at) || sub == "now" && ok {
			t.Errorf("after collect %s the trigger is %d, %v, %v", sub, got, ok, err)
		}
	}
	if _, err := do("wait", "-out", dir, "-timeout", "50ms", "converged"); err == nil || err.Error() != "converged not reached within 50ms" {
		t.Errorf("a wait for a mark that does not come returns %v", err)
	}
	for word, file := range map[string]string{"converged": "converged", "ended": "ended", "done": "run.json"} {
		if err := mark(dir, file, file); err != nil {
			t.Fatal(err)
		}
		if _, err := do("wait", "-out", dir, "-timeout", "50ms", word); err != nil {
			t.Errorf("a wait for %s returns %v", word, err)
		}
	}
	if _, err := do("fetch", "-out", dir); err == nil {
		t.Error("fetch without the files returns no error")
	}
	names := []string{"run.json", "probes.csv.gz", "shards.csv", "events.jsonl.gz", "writes.csv", "tables.jsonl.gz"}
	for _, n := range names {
		if err := mark(dir, n, "content of "+n); err != nil {
			t.Fatal(err)
		}
	}
	out, err := do("fetch", "-out", dir)
	if err != nil {
		t.Fatal(err)
	}
	r := tar.NewReader(strings.NewReader(out))
	for _, n := range names {
		h, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		if b, err := io.ReadAll(r); err != nil || h.Name != n || string(b) != "content of "+n {
			t.Errorf("the archive has %s with %q, %v, want %s", h.Name, b, err, n)
		}
	}
	for _, args := range [][]string{nil, {"other"}, {"wait", "x"}, {"run", "-experiment", "x"}} {
		if _, err := do(args...); err == nil {
			t.Errorf("collect %q returns no error", args)
		}
	}
}
