// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
)

// pollInterval is the time between two polls of the pods' tables.
const pollInterval = 100 * time.Millisecond

// settleTime is how long a group must have converged before the change: longer than the period in
// which the pods write their request counts, so that each pod has a count after the writes of
// its start and before the change.
const settleTime = countPeriod + time.Second

// answerTime is how long a pod may take to answer a poll. A pod that is being deleted may be gone
// already, and its address answers nothing at all: it gets no longer than the poll interval, so
// that it does not hold up the polls.
const answerTime = 500 * time.Millisecond

// A target is a benchsvc pod to poll.
type target struct {
	name, node, addr string
	leaving          bool // being deleted
}

// A collector polls the tables of a group and decides when its run has ended.
type collector struct {
	out    string
	shards int
	// targets returns the pods of the group, also those without an address yet.
	targets func() []target
	// changed returns when the change was seen, at or after a time, and 0 while it has not been;
	// nil means that nothing changes and the run begins at the trigger.
	changed func(since int64) int64
	// clockTargets returns the pods through which the nodes' clocks are measured: those of targets
	// unless it is set.
	clockTargets func() []target
	// agreed returns whether the group agrees on its members and what they own; it is sample
	// unless it is set.
	agreed func(ctx context.Context) bool
	// rolledOut returns whether the change has been carried out; nil means it has been after
	// fixed.
	rolledOut func(ctx context.Context) (bool, error)

	poll    time.Duration // between two polls
	settle  time.Duration // how long the group must have converged before the trigger
	fixed   time.Duration // how long to wait without rolledOut
	after   time.Duration // how long to go on once converged after the change
	least   time.Duration // how long to go on after the change at least
	patient time.Duration // how long the group may take to converge

	client *http.Client

	samples []e3.Sample // each differs from the one before
	polls   int
}

func newCollector(out string, shards int) *collector {
	c := &collector{
		out: out, shards: shards,
		poll: pollInterval, settle: settleTime, fixed: 60 * time.Second, after: 30 * time.Second, patient: 5 * time.Minute,
		client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 2}, Timeout: answerTime},
	}
	c.agreed = c.sample
	return c
}

// run polls until the run has ended and returns the times of its beginning and of its end. It calls
// converged once the group has converged for the first time, before it waits for the trigger.
func (c *collector) run(ctx context.Context, converged func(ctx context.Context) error) (trigger, end int64, err error) {
	var since time.Time   // when the group converged, zero while it has not
	var pending time.Time // when the trigger was seen, while the change has not been
	start := time.Now()
	announced, done := false, false
	ticks := time.NewTicker(c.poll)
	defer ticks.Stop()
	for ; ; <-ticks.C {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		agreed := c.agreed(ctx)
		now := time.Now()
		switch {
		case !agreed:
			since = time.Time{}
		case since.IsZero():
			since = now
		}
		if trigger == 0 {
			if !announced && agreed && now.Sub(since) >= c.settle {
				if err := converged(ctx); err != nil {
					return 0, 0, err
				}
				announced = true
			}
			if !announced && now.Sub(start) > c.patient {
				return 0, 0, fmt.Errorf("the group has not converged within %v", c.patient)
			}
			at, ok, err := readTrigger(c.out)
			if err != nil {
				return 0, 0, err
			}
			if !ok {
				continue
			}
			if !announced {
				return 0, 0, errors.New("the change came before the group had converged")
			}
			if c.changed != nil {
				if at = c.changed(at); at == 0 {
					if pending.IsZero() {
						pending = now
					}
					if now.Sub(pending) > c.patient {
						return 0, 0, fmt.Errorf("the change was not made within %v of the trigger", c.patient)
					}
					continue
				}
			}
			trigger, start = at, now
		}
		if !done {
			if done, err = c.carriedOut(ctx, time.Duration(now.UnixNano()-trigger)); err != nil {
				return 0, 0, err
			}
			if !done {
				if now.Sub(start) > c.patient {
					return 0, 0, fmt.Errorf("the change has not been carried out within %v", c.patient)
				}
				continue
			}
			// The end counts from here: the group may have converged long before, as in a
			// group in which nothing happens.
			start = now
			if agreed {
				since = now
			}
		}
		if agreed && now.Sub(since) >= c.after && now.UnixNano()-trigger >= int64(c.least) {
			return trigger, now.UnixNano(), nil
		}
		if now.Sub(start) > c.patient+c.after+c.least {
			return 0, 0, fmt.Errorf("the group has not converged within %v of the change", c.patient)
		}
	}
}

// carriedOut returns whether the change has been carried out, elapsed after the trigger.
func (c *collector) carriedOut(ctx context.Context, elapsed time.Duration) (bool, error) {
	if c.rolledOut == nil {
		return elapsed >= c.fixed, nil
	}
	return c.rolledOut(ctx)
}

// sample reads the tables of all pods once, keeps them if they differ from the last ones kept,
// and returns whether the group has converged.
func (c *collector) sample(ctx context.Context) bool {
	targets := c.targets()
	slices.SortFunc(targets, func(a, b target) int { return strings.Compare(a.name+" "+a.addr, b.name+" "+b.addr) })
	pods := make([]e3.PodTable, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		pods[i] = e3.PodTable{Pod: t.name, Leaving: t.leaving}
		if t.addr != "" {
			wg.Go(func() {
				limit := answerTime
				if t.leaving {
					limit = c.poll
				}
				ctx, cancel := context.WithTimeout(ctx, limit)
				defer cancel()
				pods[i].Rows = c.table(ctx, t.addr)
			})
		}
	}
	wg.Wait()
	c.polls++
	if n := len(c.samples); n == 0 || !slices.EqualFunc(c.samples[n-1].Pods, pods, equalTables) {
		c.samples = append(c.samples, e3.Sample{UnixNano: time.Now().UnixNano(), Pods: pods})
	}
	return e3.Converged(pods, c.shards)
}

func equalTables(a, b e3.PodTable) bool {
	return a.Pod == b.Pod && a.Leaving == b.Leaving && slices.Equal(a.Rows, b.Rows)
}

// table reads the ownership table of the pod at addr, or returns nil when it does not answer.
func (c *collector) table(ctx context.Context, addr string) []e3.Row {
	var t struct {
		Spaces []struct {
			Rows []struct {
				State  string `json:"state"`
				Holder string `json:"holder"`
				Term   uint64 `json:"term"`
				Route  string `json:"route"`
			} `json:"rows"`
		} `json:"spaces"`
	}
	b, err := c.get(ctx, addr, "/debug/tenure/table")
	if err != nil || json.Unmarshal(b, &t) != nil || len(t.Spaces) != 1 {
		return nil
	}
	rows := make([]e3.Row, len(t.Spaces[0].Rows))
	for i, r := range t.Spaces[0].Rows {
		rows[i] = e3.Row{State: r.State, Holder: r.Holder, Term: r.Term, Route: r.Route}
	}
	return rows
}

func (c *collector) get(ctx context.Context, addr, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s%s: %s", addr, path, resp.Status)
	}
	return io.ReadAll(resp.Body)
}

// clockRequests is the number of requests from which a node's clock offset is taken.
const clockRequests = 20

// clocks measures the offset of the clock of each node that has a pod of the group.
func (c *collector) clocks(ctx context.Context, when string) ([]e3.Clock, error) {
	var out []e3.Clock
	targets := c.targets
	if c.clockTargets != nil {
		targets = c.clockTargets
	}
	for _, t := range targets() {
		if t.leaving || t.addr == "" || slices.ContainsFunc(out, func(x e3.Clock) bool { return x.Node == t.node }) {
			continue
		}
		best := e3.Clock{Node: t.node, When: when}
		for range clockRequests {
			sent := time.Now()
			b, err := c.get(ctx, t.addr, "/clock")
			rtt := time.Since(sent)
			if err != nil {
				return nil, err
			}
			at, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("%s/clock: %w", t.addr, err)
			}
			if best.RTT == 0 || rtt < time.Duration(best.RTT) {
				best.RTT = e3.Duration(rtt)
				best.Offset = e3.Duration(at - sent.UnixNano() - int64(rtt/2))
			}
		}
		out = append(out, best)
	}
	if len(out) == 0 {
		return nil, errors.New("no pod to measure a clock through")
	}
	return out, nil
}

// writeSamples writes the tables kept to TablesFile.
func (c *collector) writeSamples() error {
	f, err := os.Create(filepath.Join(c.out, e3.TablesFile)) //nolint:gosec // G703: the directory the user names
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	z := gzip.NewWriter(f)
	enc := json.NewEncoder(z)
	for _, s := range c.samples {
		if err := enc.Encode(s); err != nil {
			return err
		}
	}
	return errors.Join(z.Close(), f.Close())
}
