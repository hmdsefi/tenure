// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

// countPeriod is how long to follow the pods' output after the end of a run: a little longer
// than the period in which they write their request counts, so that each pod has a count after it.
const countPeriod = 11 * time.Second

// observe observes one run and writes its files to out.
func observe(ctx context.Context, r e3.Run, workload, out string) error {
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		return errors.New("POD_NAMESPACE is not set")
	}
	rc, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	rc.QPS, rc.Burst = 100, 200 // rolledOut reads the workload at every poll
	client, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	logs, err := newPodLogs(out)
	if err != nil {
		return err
	}
	followCtx, stopFollowing := context.WithCancel(ctx)
	defer stopFollowing()
	g := newPodGroup(func(p *corev1.Pod) {
		logs.follow(followCtx, client, namespace, p.Name, "", p.UID)
	})
	if err := g.watch(followCtx, client, namespace, "app=benchsvc"); err != nil {
		return err
	}

	c := newCollector(out, r.Shards)
	c.targets = g.targets
	r.Trigger, r.End, err = c.run(ctx, func(ctx context.Context) error {
		if r.Clocks, err = c.clocks(ctx, "start"); err != nil {
			return err
		}
		if workload != "" {
			if err := c.expectRollout(followCtx, client, namespace, workload); err != nil {
				return err
			}
		} else if r.Experiment != e3.Steady {
			c.changed = g.deletedSince
		}
		return mark(out, markConverged, "")
	})
	if err != nil {
		return err
	}
	if pod := g.restarted(); pod != "" {
		return fmt.Errorf("the container of pod %s restarted, and the output before that is lost", pod)
	}
	if err := mark(out, markEnded, ""); err != nil {
		return err
	}
	clocks, err := c.clocks(ctx, "end")
	if err != nil {
		return err
	}
	r.Clocks = append(r.Clocks, clocks...)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(countPeriod):
	}
	stopFollowing()
	if err := errors.Join(logs.close(), c.writeSamples()); err != nil {
		return err
	}
	r.Polls = c.polls
	r.Pods = g.seen()
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return mark(out, markDone, string(b)+"\n")
}

// expectRollout makes the collector take the next change of workload as the change of the run, and
// its rollout as carrying it out. The workload is followed until ctx ends.
func (c *collector) expectRollout(ctx context.Context, client kubernetes.Interface, namespace, workload string) error {
	before, err := status(ctx, client, namespace, workload)
	if err != nil {
		return err
	}
	if c.changed, err = watchGeneration(ctx, client, namespace, workload, before.generation); err != nil {
		return err
	}
	c.rolledOut = func(ctx context.Context) (bool, error) {
		s, err := status(ctx, client, namespace, workload)
		return err == nil && s.complete(before.generation), err
	}
	return nil
}

// watchGeneration follows workload until ctx ends. The function it returns returns when a
// generation after before was first seen, and 0 while there is none.
func watchGeneration(ctx context.Context, client kubernetes.Interface, namespace, workload string, before int64) (func(int64) int64, error) {
	kind, name, _ := strings.Cut(workload, "/")
	factory := informers.NewSharedInformerFactoryWithOptions(client, 0, informers.WithNamespace(namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.FieldSelector = "metadata.name=" + name }))
	informer := factory.Apps().V1().Deployments().Informer()
	if kind == "statefulset" {
		informer = factory.Apps().V1().StatefulSets().Informer()
	}
	var seen atomic.Int64
	update := func(obj any) {
		if o, ok := obj.(metav1.Object); ok && o.GetGeneration() > before {
			seen.CompareAndSwap(0, time.Now().UnixNano())
		}
	}
	reg, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{AddFunc: update, UpdateFunc: func(_, obj any) { update(obj) }})
	if err != nil {
		return nil, err
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), reg.HasSynced) {
		return nil, fmt.Errorf("%s could not be listed", workload)
	}
	return func(int64) int64 { return seen.Load() }, nil
}

// A podGroup follows the pods of one service in a namespace.
type podGroup struct {
	started func(p *corev1.Pod) // called once per pod, when its container has started

	mu   sync.Mutex
	pods []*groupPod // in the order they appeared
}

type groupPod struct {
	e3.Pod
	addr     string
	started  bool
	restarts int32
}

func newPodGroup(started func(p *corev1.Pod)) *podGroup { return &podGroup{started: started} }

// watch follows the pods that selector selects until ctx ends. The pods there are when it starts are known when it
// returns.
func (g *podGroup) watch(ctx context.Context, client kubernetes.Interface, namespace, selector string) error {
	factory := informers.NewSharedInformerFactoryWithOptions(client, 0, informers.WithNamespace(namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.LabelSelector = selector }))
	informer := factory.Core().V1().Pods().Informer()
	update := func(obj any) {
		if p, ok := obj.(*corev1.Pod); ok {
			g.update(p, time.Now())
		}
	}
	reg, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    update,
		UpdateFunc: func(_, obj any) { update(obj) },
		DeleteFunc: func(obj any) {
			if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = d.Obj
			}
			if p, ok := obj.(*corev1.Pod); ok {
				g.remove(p.UID, time.Now())
			}
		},
	})
	if err != nil {
		return err
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), reg.HasSynced) {
		return errors.New("the pods could not be listed")
	}
	return nil
}

// update takes in a new state of a pod.
func (g *podGroup) update(p *corev1.Pod, now time.Time) {
	running := slices.ContainsFunc(p.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool {
		return s.State.Running != nil || s.State.Terminated != nil
	})
	g.mu.Lock()
	i := slices.IndexFunc(g.pods, func(x *groupPod) bool { return x.UID == string(p.UID) })
	if i < 0 {
		i = len(g.pods)
		g.pods = append(g.pods, &groupPod{Pod: e3.Pod{Name: p.Name, UID: string(p.UID), Seen: now.UnixNano()}})
	}
	x := g.pods[i]
	x.Node = p.Spec.NodeName
	if p.DeletionTimestamp != nil && x.Leaving == 0 {
		x.Leaving = now.UnixNano()
	}
	if p.Status.PodIP != "" {
		x.addr = p.Status.PodIP + ":8080"
	}
	for _, c := range p.Status.ContainerStatuses {
		x.restarts = max(x.restarts, c.RestartCount)
	}
	start := running && !x.started
	x.started = x.started || running
	g.mu.Unlock()
	if start {
		g.started(p)
	}
}

// remove notes that a pod is gone.
func (g *podGroup) remove(uid types.UID, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, x := range g.pods {
		if x.UID == string(uid) && x.Deleted == 0 {
			x.Deleted = now.UnixNano()
		}
	}
}

// deletedSince returns when a pod was first seen being deleted or gone, at or after since, or 0.
func (g *podGroup) deletedSince(since int64) int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	var first int64
	for _, x := range g.pods {
		for _, at := range []int64{x.Leaving, x.Deleted} {
			if at >= since && (first == 0 || at < first) {
				first = at
			}
		}
	}
	return first
}

// restarted returns the name of a pod whose container has restarted, or "".
func (g *podGroup) restarted() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, x := range g.pods {
		if x.restarts > 0 {
			return x.Name
		}
	}
	return ""
}

// targets returns the pods that exist.
func (g *podGroup) targets() []target {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []target
	for _, x := range g.pods {
		if x.Deleted == 0 {
			out = append(out, target{name: x.Name, node: x.Node, addr: x.addr, leaving: x.Leaving != 0})
		}
	}
	return out
}

// seen returns all the pods there were.
func (g *podGroup) seen() []e3.Pod {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]e3.Pod, len(g.pods))
	for i, x := range g.pods {
		out[i] = x.Pod
	}
	return out
}

// A follower reads the output of pods and hands each line to take.
type follower struct {
	take func(pod string, line []byte) error

	followers sync.WaitGroup
	mu        sync.Mutex // held while take runs
	err       error
}

// podLogs turns the output of benchsvc pods into EventsFile and WritesFile.
type podLogs struct {
	follower

	files  []io.Closer // in the order to close them
	events *bufio.Writer
	writes *bufio.Writer
}

func newPodLogs(out string) (*podLogs, error) {
	ef, err := os.Create(filepath.Join(out, e3.EventsFile)) //nolint:gosec // G304: the directory the user names
	if err != nil {
		return nil, err
	}
	wf, err := os.Create(filepath.Join(out, e3.WritesFile)) //nolint:gosec // G304: the directory the user names
	if err != nil {
		return nil, errors.Join(err, ef.Close())
	}
	z := gzip.NewWriter(ef)
	l := &podLogs{files: []io.Closer{z, ef, wf}, events: bufio.NewWriter(z), writes: bufio.NewWriter(wf)}
	l.take = l.line
	_, err = fmt.Fprintln(l.writes, e3.WriteHeader)
	return l, err
}

// follow reads the output of a pod's container, "" for a pod with one, from its start until the
// container ends or ctx does.
func (l *follower) follow(ctx context.Context, client kubernetes.Interface, namespace, pod, container string, uid types.UID) {
	l.followers.Go(func() {
		for {
			r, err := client.CoreV1().Pods(namespace).GetLogs(pod, &corev1.PodLogOptions{Container: container, Follow: true}).Stream(ctx)
			if err == nil {
				err = l.read(pod, r)
				_ = r.Close()
				if err == nil || ctx.Err() != nil {
					return
				}
				// Reading it again from the start would repeat lines.
				l.fail(fmt.Errorf("output of pod %s (%s): %w", pod, uid, err))
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond): // the container may not have started yet
			}
		}
	})
}

func (l *follower) fail(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.err = errors.Join(l.err, err)
}

// read takes in the lines of one pod's output.
func (l *follower) read(pod string, r io.Reader) error {
	s := bufio.NewScanner(r)
	s.Buffer(nil, 16<<20)
	for s.Scan() {
		l.mu.Lock()
		err := l.take(pod, s.Bytes())
		l.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return s.Err()
}

// line takes in one line. What is not one of benchsvc's JSON lines, such as a message on
// standard error, goes to this command's standard error.
func (l *podLogs) line(pod string, b []byte) error {
	var v struct {
		Event    json.RawMessage `json:"event"`
		UnixNano int64           `json:"unix_nano"`
		Requests []struct {
			Method string `json:"method"`
			Path   string `json:"path"`
			Count  int64  `json:"count"`
		} `json:"requests"`
	}
	err := json.Unmarshal(b, &v)
	switch {
	case err == nil && v.Event != nil:
		_, err = fmt.Fprintf(l.events, "{\"pod\":%q,\"event\":%s}\n", pod, v.Event)
	case err == nil && v.UnixNano != 0:
		if len(v.Requests) == 0 { // the count at the start: the pod has sent nothing yet
			_, err = fmt.Fprintf(l.writes, "%d,%s,GET,/,0\n", v.UnixNano, pod)
		}
		for _, q := range v.Requests {
			if strings.ContainsAny(q.Path, ",\"\n") {
				return fmt.Errorf("a request path that does not fit CSV: %q", q.Path)
			}
			_, e := fmt.Fprintf(l.writes, "%d,%s,%s,%s,%d\n", v.UnixNano, pod, q.Method, q.Path, q.Count)
			err = errors.Join(err, e)
		}
	default:
		_, err = fmt.Fprintf(os.Stderr, "%s: %s\n", pod, b)
	}
	return err
}

// close waits for the followers, whose context must have ended, and closes the files.
func (l *podLogs) close() error {
	l.followers.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	errs := []error{l.err, l.events.Flush(), l.writes.Flush()}
	for _, f := range l.files {
		errs = append(errs, f.Close())
	}
	return errors.Join(errs...)
}

// A rolloutStatus is the part of a workload's status that says whether a change is complete.
type rolloutStatus struct {
	generation, observed                        int64
	wanted, replicas, updated, ready, available int32
}

// complete returns whether a change made after generation before has been carried out: the
// controller has seen it, and all pods are updated and ready with none left over.
func (s rolloutStatus) complete(before int64) bool {
	return s.generation > before && s.observed >= s.generation &&
		s.replicas == s.wanted && s.updated == s.wanted && s.ready == s.wanted && s.available == s.wanted
}

// status reads the status of workload, deployment/<name> or statefulset/<name>.
func status(ctx context.Context, client kubernetes.Interface, namespace, workload string) (rolloutStatus, error) {
	kind, name, _ := strings.Cut(workload, "/")
	wanted := func(n *int32) int32 {
		if n == nil {
			return 1
		}
		return *n
	}
	switch kind {
	case "deployment":
		d, err := client.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return rolloutStatus{}, err
		}
		return rolloutStatus{
			generation: d.Generation, observed: d.Status.ObservedGeneration, wanted: wanted(d.Spec.Replicas),
			replicas: d.Status.Replicas, updated: d.Status.UpdatedReplicas, ready: d.Status.ReadyReplicas, available: d.Status.AvailableReplicas,
		}, nil
	case "statefulset":
		d, err := client.AppsV1().StatefulSets(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return rolloutStatus{}, err
		}
		return rolloutStatus{
			generation: d.Generation, observed: d.Status.ObservedGeneration, wanted: wanted(d.Spec.Replicas),
			replicas: d.Status.Replicas, updated: d.Status.UpdatedReplicas, ready: d.Status.ReadyReplicas, available: d.Status.AvailableReplicas,
		}, nil
	}
	return rolloutStatus{}, fmt.Errorf("workload %q: want deployment/<name> or statefulset/<name>", workload)
}
