// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command prober measures environment E3's availability as a client sees it: it asks the
// benchsvc pods for the owner of every shard every 100 ms and writes down whether one answered.
//
// Each probe starts at a benchsvc pod chosen at random among the ready ones and asks
// /probe/<shard>. Status 200 is the owner's answer. After a 421 it follows Tenure-Route, and after
// any other answer, an error or 200 ms without one it goes on at another random pod, as a client
// behind a load balancer does; a probe that got no 200 after three such hops has failed. With at
// most 64 shards it probes all of them, otherwise a fixed random sample of 64.
//
// It runs in a pod in the namespace of the benchsvc pods, which it finds by the label
// app=benchsvc, and writes two files to the directory -out: probes.csv.gz with a line
// unix_nano,shard,ok,hops,pod per probe, where unix_nano is the start of the probe, hops the number
// of pods asked and pod the one asked last, and shards.csv with the shards it probes. It stops on
// SIGTERM, or once the file -until exists.
package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
)

func main() {
	shards := flag.Int("shards", 64, "number of shards of the space")
	out := flag.String("out", "/out", "directory to write the results to")
	until := flag.String("until", "", "stop once this file exists")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := run(ctx, *shards, *out, *until); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "prober:", err)
		os.Exit(1) //nolint:gocritic // exitAfterDefer: the process ends, and its signal handler with it
	}
}

// run probes until ctx ends or the file until exists.
func run(ctx context.Context, shards int, out, until string) error {
	if shards < 1 {
		return fmt.Errorf("-shards %d: want at least 1", shards)
	}
	probed := sample(shards)
	if err := writeShards(filepath.Join(out, e3.ShardsFile), probed); err != nil {
		return err
	}
	pods, err := watchPods(ctx)
	if err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(out, e3.ProbesFile)) //nolint:gosec // G304: the directory the user names
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if until != "" {
		go func() {
			defer cancel()
			waitForFile(ctx, until)
		}()
	}
	z := gzip.NewWriter(f)
	w := bufio.NewWriter(z)
	err = newProber(pods.ready, w).run(ctx, probed)
	return errors.Join(err, w.Flush(), z.Close(), f.Close())
}

// waitForFile returns once path exists or ctx ends.
func waitForFile(ctx context.Context, path string) {
	for ctx.Err() == nil {
		if _, err := os.Stat(path); err == nil {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func writeShards(path string, shards []int) error {
	text := "shard\n"
	for _, s := range shards {
		text += fmt.Sprintln(s)
	}
	return os.WriteFile(path, []byte(text), 0o644) //nolint:gosec // G306: a file to publish
}
