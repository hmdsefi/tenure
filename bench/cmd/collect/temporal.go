// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
	"github.com/hmdsefi/tenure/bench/internal/e4"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	// historySelector selects the pods of Temporal's history service, and historyWorkload is
	// their Deployment.
	historySelector = "app=temporal-history"
	historyWorkload = "deployment/temporal-history"
	// loadSelector selects the pod of the load generator, and loadContainer is its container.
	loadSelector  = "app=load"
	loadContainer = "scenario"
	// clockSelector selects the pods that serve their node's clock.
	clockSelector = "app=clock"

	// temporalPatience is how long a Temporal cluster may take to start, to carry a change out or
	// to settle, and temporalAfter how long a run goes on once it has.
	temporalPatience = 10 * time.Minute
	temporalAfter    = time.Minute
)

// observeTemporal observes one run of environment E4 and writes its files to out, as observe does
// for E3.
func observeTemporal(ctx context.Context, r e4.Run, out string) error {
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		return errors.New("POD_NAMESPACE is not set")
	}
	rc, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	rc.QPS, rc.Burst = 100, 200
	client, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	lines, err := newTemporalLines(out, r.HistoryShards)
	if err != nil {
		return err
	}
	followCtx, stopFollowing := context.WithCancel(ctx)
	defer stopFollowing()
	starts, err := newStarts(out)
	if err != nil {
		return err
	}
	hosts := newPodGroup(func(p *corev1.Pod) { lines.follow(followCtx, client, namespace, p.Name, "", p.UID) })
	if err := hosts.watch(followCtx, client, namespace, historySelector); err != nil {
		return err
	}
	load := newPodGroup(func(p *corev1.Pod) { starts.follow(followCtx, client, namespace, p.Name, loadContainer, p.UID) })
	if err := load.watch(followCtx, client, namespace, loadSelector); err != nil {
		return err
	}
	clocks := newPodGroup(func(*corev1.Pod) {})
	if err := clocks.watch(followCtx, client, namespace, clockSelector); err != nil {
		return err
	}

	c := newCollector(out, 0)
	c.patient, c.after, c.least = temporalPatience, temporalAfter, time.Duration(r.Before)
	c.clockTargets = clocks.targets
	c.agreed = func(context.Context) bool { return lines.settled(hosts.seen(), time.Now().UnixNano()) }
	r.Trigger, r.End, err = c.run(ctx, func(ctx context.Context) error {
		if r.Clocks, err = c.clocks(ctx, "start"); err != nil {
			return err
		}
		if r.Experiment == e4.Crash { // a killed pod is replaced without a change of the workload
			c.changed = hosts.deletedSince
		} else if err := c.expectRollout(followCtx, client, namespace, historyWorkload); err != nil {
			return err
		}
		return mark(out, markConverged, "")
	})
	if err != nil {
		return err
	}
	for _, g := range []*podGroup{hosts, load} {
		if pod := g.restarted(); pod != "" {
			return fmt.Errorf("a container of pod %s restarted, and its output before that is lost", pod)
		}
	}
	if err := mark(out, markEnded, ""); err != nil {
		return err
	}
	after, err := c.clocks(ctx, "end")
	if err != nil {
		return err
	}
	r.Clocks = append(r.Clocks, after...)
	stopFollowing()
	if err := errors.Join(lines.close(), starts.close()); err != nil {
		return err
	}
	r.Pods = hosts.seen()
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return mark(out, markDone, string(b)+"\n")
}

// temporalLines keeps the instrumentation lines of the history hosts in TemporalFile and follows
// what they say about the shards and the rings.
type temporalLines struct {
	follower

	shards int
	owner  map[int]string          // shard → the pod that took it last, unless it gave it up
	rings  map[string]e4.RingEvent // pod → its last ring of the history service

	files []io.Closer // in the order to close them
	w     *bufio.Writer
}

func newTemporalLines(out string, shards int) (*temporalLines, error) {
	f, err := os.Create(filepath.Join(out, e4.TemporalFile)) //nolint:gosec // G304: the directory the user names
	if err != nil {
		return nil, err
	}
	z := gzip.NewWriter(f)
	l := &temporalLines{
		shards: shards, owner: make(map[int]string), rings: make(map[string]e4.RingEvent),
		files: []io.Closer{z, f}, w: bufio.NewWriter(z),
	}
	l.take = l.line
	return l, nil
}

// line takes in one line of a pod's output. Lines that are not the instrumentation's go to this
// command's standard error.
func (l *temporalLines) line(pod string, b []byte) error {
	if !bytes.Contains(b, []byte(`"tenure_bench"`)) {
		_, err := fmt.Fprintf(os.Stderr, "%s: %s\n", pod, b)
		return err
	}
	e, err := e4.ParseLine(pod, b)
	if err != nil {
		return err
	}
	switch e := e.(type) {
	case e4.ShardEvent:
		if e.Acquired {
			l.owner[e.Shard] = pod
		} else if l.owner[e.Shard] == pod {
			delete(l.owner, e.Shard)
		}
	case e4.RingEvent:
		if e.Service == e4.HistoryService {
			l.rings[pod] = e
		}
	}
	_, err = fmt.Fprintf(l.w, "{\"pod\":%q,\"line\":%s}\n", pod, b)
	return err
}

// settled reports whether, at t, the history hosts among pods agree on the ring and every shard
// has an owner that still exists.
func (l *temporalLines) settled(pods []e3.Pod, t int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return false
	}
	exists := make(map[string]bool)
	for _, p := range pods {
		exists[p.Name] = p.Deleted == 0
	}
	owned := 0
	for _, pod := range l.owner {
		if exists[pod] {
			owned++
		}
	}
	return owned == l.shards && e4.RingsAgree(pods, l.rings, t)
}

// close waits for the followers, whose context must have ended, and closes the file.
func (l *temporalLines) close() error {
	l.followers.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	errs := []error{l.err, l.w.Flush()}
	for _, f := range l.files {
		errs = append(errs, f.Close())
	}
	return errors.Join(errs...)
}

// starts turns the debug output of the load generator into StartsFile.
type starts struct {
	follower

	files []io.Closer // in the order to close them
	w     *bufio.Writer
}

func newStarts(out string) (*starts, error) {
	f, err := os.Create(filepath.Join(out, e4.StartsFile)) //nolint:gosec // G304: the directory the user names
	if err != nil {
		return nil, err
	}
	z := gzip.NewWriter(f)
	l := &starts{files: []io.Closer{z, f}, w: bufio.NewWriter(z)}
	l.take = l.line
	_, err = fmt.Fprintln(l.w, e4.StartHeader)
	return l, err
}

// omesTime is the format of the time in Omes's log.
const omesTime = "2006-01-02T15:04:05.000Z0700"

// line takes in one line of Omes's log in JSON. The line it writes at the debug level when it sets
// out to start the workflow of an iteration gives a start; of the rest, what is not debug output
// goes to this command's standard error.
func (l *starts) line(pod string, b []byte) error {
	var v struct {
		Level     string `json:"L"`
		Time      string `json:"T"`
		Message   string `json:"M"`
		Iteration *int64 `json:"iteration"`
	}
	if err := json.Unmarshal(b, &v); err != nil || v.Level != "DEBUG" {
		_, err := fmt.Fprintf(os.Stderr, "%s: %s\n", pod, b)
		return err
	}
	if v.Iteration == nil || !strings.HasPrefix(v.Message, "Executing kitchen sink workflow") {
		return nil
	}
	at, err := time.Parse(omesTime, v.Time)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(l.w, "%d,%d\n", *v.Iteration, at.UnixNano())
	return err
}

// close waits for the followers, whose context must have ended, and closes the file.
func (l *starts) close() error {
	l.followers.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	errs := []error{l.err, l.w.Flush()}
	for _, f := range l.files {
		errs = append(errs, f.Close())
	}
	return errors.Join(errs...)
}

// loadPeriod is the time between two samples of the load generator's counts.
const loadPeriod = time.Second

// sampleLoad reads the result file that Omes rewrites while it runs, every loadPeriod until ctx
// ends, and appends its counts to LoadFile in out.
func sampleLoad(ctx context.Context, result, out string, period time.Duration) error {
	f, err := os.Create(filepath.Join(out, e4.LoadFile)) //nolint:gosec // G304: the directory the user names
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := fmt.Fprintln(f, e4.LoadHeader); err != nil {
		return err
	}
	t := time.NewTicker(period)
	defer t.Stop()
	for {
		n, ok, err := readResult(result)
		if err != nil {
			return err
		}
		if ok {
			if _, err := fmt.Fprintf(f, "%d,%d,%d,%d\n", time.Now().UnixNano(), n.Started, n.Succeeded, n.Failed); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return f.Close()
		case <-t.C:
		}
	}
}

// readResult reads Omes's result file. It returns false while there is none, or only a part of
// one.
func readResult(path string) (e4.LoadCount, bool, error) {
	b, err := os.ReadFile(path) //nolint:gosec // G304: the file the user names
	if errors.Is(err, os.ErrNotExist) {
		return e4.LoadCount{}, false, nil
	}
	if err != nil {
		return e4.LoadCount{}, false, err
	}
	var r struct {
		Iterations *struct {
			Started   int64 `json:"started"`
			Succeeded int64 `json:"succeeded"`
			Failed    int64 `json:"failed"`
		} `json:"iterations"`
	}
	if json.Unmarshal(b, &r) != nil || r.Iterations == nil {
		return e4.LoadCount{}, false, nil
	}
	return e4.LoadCount{Started: r.Iterations.Started, Succeeded: r.Iterations.Succeeded, Failed: r.Iterations.Failed}, true, nil
}
