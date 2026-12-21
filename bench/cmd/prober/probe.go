// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
)

const (
	// probeInterval is the time between two probes of one shard.
	probeInterval = 100 * time.Millisecond
	// hopTimeout bounds one request of a probe, and maxHops the number of them.
	hopTimeout = 200 * time.Millisecond
	maxHops    = 3
	// maxProbed is the largest number of shards probed.
	maxProbed = 64
)

// sample returns the shards to probe of a space with the given number of shards, in order: all of
// them, or a random sample of maxProbed that is the same on every run.
func sample(shards int) []int {
	if shards > maxProbed {
		rng := rand.New(rand.NewPCG(0x7465_6e75, 0x7072_6f62)) //nolint:gosec // G404: a fixed sequence on purpose
		s := rng.Perm(shards)[:maxProbed]
		slices.Sort(s)
		return s
	}
	all := make([]int, shards)
	for i := range all {
		all[i] = i
	}
	return all
}

// A prober probes shards and writes a line per probe.
type prober struct {
	pods   func() []pod // the pods a probe may start at
	client *http.Client
	out    io.Writer
}

func newProber(pods func() []pod, out io.Writer) *prober {
	return &prober{
		pods: pods,
		out:  out,
		client: &http.Client{
			Transport: &http.Transport{MaxIdleConnsPerHost: maxProbed, IdleConnTimeout: 10 * time.Second},
			Timeout:   hopTimeout,
		},
	}
}

// run probes each of shards every probeInterval until ctx ends, and returns once the probes under
// way have ended. The shards' probes are spread evenly over the interval. Probes start on
// schedule whether or not earlier ones have ended, so a slow answer never hides a failed probe.
func (p *prober) run(ctx context.Context, shards []int) error {
	lines := make(chan e3.Probe, 1024)
	written := make(chan error, 1)
	go func() {
		_, err := fmt.Fprintln(p.out, e3.ProbeHeader)
		for l := range lines {
			if err == nil {
				_, err = fmt.Fprintf(p.out, "%d,%d,%t,%d,%s\n", l.UnixNano, l.Shard, l.OK, l.Hops, l.Pod)
			}
		}
		written <- err
	}()
	var probes sync.WaitGroup
	start := time.Now()
	for n := 0; ; n++ {
		at := start.Add(time.Duration(n) * probeInterval / time.Duration(len(shards)))
		if wait := time.Until(at); wait > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
		}
		if ctx.Err() != nil {
			break
		}
		shard := shards[n%len(shards)]
		probes.Go(func() { lines <- p.probe(shard) })
	}
	probes.Wait()
	close(lines)
	return <-written
}

// probe asks for the owner of shard once.
func (p *prober) probe(shard int) e3.Probe {
	r := e3.Probe{UnixNano: time.Now().UnixNano(), Shard: shard}
	pods := p.pods()
	route := ""
	for r.Hops < maxHops {
		addr := route
		if addr == "" {
			if len(pods) == 0 {
				return r
			}
			addr = pods[rand.IntN(len(pods))].addr //nolint:gosec // G404: which pod does not matter
		}
		r.Hops++
		r.Pod = addr
		if i := slices.IndexFunc(pods, func(x pod) bool { return x.addr == addr }); i >= 0 {
			r.Pod = pods[i].name
		}
		if route, r.OK = p.ask(addr, shard); r.OK {
			return r
		}
	}
	return r
}

// ask asks the pod at addr once. It returns whether the pod owns the shard, and otherwise the
// address the pod sends the request to, or "".
func (p *prober) ask(addr string, shard int) (route string, ok bool) {
	resp, err := p.client.Get("http://" + addr + "/probe/" + strconv.Itoa(shard)) //nolint:noctx // the client's timeout bounds it
	if err != nil {
		return "", false
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10)) // lets the connection be reused
	switch resp.StatusCode {
	case http.StatusOK:
		return "", true
	case http.StatusMisdirectedRequest:
		return resp.Header.Get("Tenure-Route"), false
	}
	return "", false
}
