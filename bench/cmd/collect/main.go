// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command collect observes one run of environment E3 from inside the cluster and writes its raw
// files, in the formats of package bench/internal/e3. bench/e3/run.sh runs it in a pod on
// prober's node and talks to it through kubectl exec, with the other subcommands.
//
//	collect run [flags]     observe a run; see below
//	collect now             print this node's clock in nanoseconds since the Unix epoch
//	collect wait <mark>     wait until the running collect has reached a mark: converged, ended or done
//	collect trigger         say that the change is about to be made, and print the clock
//	collect fetch           write the files of the run to standard output as a tar archive
//	collect clock           serve this node's clock at /clock on port 8080
//
// "collect run" follows the pods labelled app=benchsvc of its namespace: their appearance and
// deletion, their standard output, and their ownership tables, which it reads from every pod every
// 100 ms. Once the group has converged and stayed so for 12 s, which leaves the writes of its
// start behind, it measures the offsets of the
// nodes' clocks and reaches the mark converged. It then waits for the trigger, and after it for
// the change itself: a new generation of -workload, or in a crash the deletion of a pod. The run
// begins when it sees the change, because kubectl may take seconds to make it, or at the trigger
// when nothing changes. From then on it waits for the rollout of -workload to complete or, without
// -workload, for 60 s, then until the group has converged, and then 30 s more. That is the end of
// the run, the mark ended. It follows the pods' output for another period of their request counts,
// measures the clocks again, writes the files, run.json last, reaches the mark done, and stays up
// until it is stopped. A run in which a container restarted fails, because the output of the
// container before is lost.
package main

import (
	"archive/tar"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
	"github.com/hmdsefi/tenure/core"
)

// The marks a run reaches, as files in the output directory. The trigger is one too, with its time
// as its content.
const (
	markConverged = "converged"
	markTrigger   = "trigger"
	markEnded     = "ended"
	markDone      = e3.RunFile
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := command(ctx, os.Args[1:], os.Stdout); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "collect:", err)
		os.Exit(1) //nolint:gocritic // exitAfterDefer: the process ends, and its signal handler with it
	}
}

// command runs the subcommand args names.
func command(ctx context.Context, args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New("want a subcommand: run, now, wait, trigger, fetch or clock")
	}
	flags := flag.NewFlagSet("collect "+args[0], flag.ContinueOnError)
	out := flags.String("out", "/out", "directory of the run's files")
	timeout := flags.Duration("timeout", 10*time.Minute, "wait: how long to wait")
	var r e3.Run
	var workload string
	if args[0] == "run" {
		flags.StringVar(&r.Experiment, "experiment", "", "name of the experiment")
		flags.IntVar(&r.Repetition, "repetition", 1, "number of the repetition")
		flags.IntVar(&r.Shards, "shards", 64, "number of shards of the space")
		flags.IntVar(&r.Slots, "slots", 0, "number of slots")
		flags.IntVar(&r.Replicas, "replicas", 3, "number of replicas before the trigger")
		flags.StringVar(&workload, "workload", "", "deployment/<name> or statefulset/<name> whose rollout to wait for")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	switch args[0] {
	case "run":
		if !slices.Contains(e3.Experiments, r.Experiment) {
			return fmt.Errorf("unknown experiment %q", r.Experiment)
		}
		r.ProbeInterval = e3.Duration(e3.ProbeInterval)
		r.PollInterval = e3.Duration(pollInterval)
		r.RetryPeriod = e3.Duration(core.DefaultTiming.RetryPeriod)
		if err := observe(ctx, r, workload, *out); err != nil {
			return err
		}
		<-ctx.Done() // the container must run for kubectl exec to reach its files
		return nil
	case "now":
		_, err := fmt.Fprintln(stdout, time.Now().UnixNano())
		return err
	case "wait":
		name, ok := map[string]string{"converged": markConverged, "ended": markEnded, "done": markDone}[flags.Arg(0)]
		if !ok {
			return fmt.Errorf("unknown mark %q: want converged, ended or done", flags.Arg(0))
		}
		ctx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		if !waitForFile(ctx, filepath.Join(*out, name)) {
			return fmt.Errorf("%s not reached within %v", flags.Arg(0), *timeout)
		}
		return nil
	case "trigger":
		now := strconv.FormatInt(time.Now().UnixNano(), 10)
		if err := mark(*out, markTrigger, now); err != nil {
			return err
		}
		_, err := fmt.Fprintln(stdout, now)
		return err
	case "fetch":
		return fetch(*out, stdout)
	case "clock":
		return serveClock(ctx)
	}
	return fmt.Errorf("unknown subcommand %q", args[0])
}

// mark writes a file of the output directory at once, so that no reader sees half of it.
func mark(dir, name, text string) error {
	tmp := filepath.Join(dir, "."+name)
	if err := os.WriteFile(tmp, []byte(text), 0o644); err != nil { //nolint:gosec // G306: read by the other container of the pod
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, name)) //nolint:gosec // G703: the directory the user names
}

// waitForFile waits until path exists and returns whether it did before ctx ended.
func waitForFile(ctx context.Context, path string) bool {
	for {
		if _, err := os.Stat(path); err == nil { //nolint:gosec // G703: the directory the user names
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// fetch writes the result files of dir to w as a tar archive.
func fetch(dir string, w io.Writer) error {
	t := tar.NewWriter(w)
	for _, name := range []string{e3.RunFile, e3.ProbesFile, e3.ShardsFile, e3.EventsFile, e3.WritesFile, e3.TablesFile} {
		data, err := os.ReadFile(filepath.Join(dir, name)) //nolint:gosec // G304: the directory the user names
		if err != nil {
			return err
		}
		if err := t.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(data)), ModTime: time.Unix(0, 0)}); err != nil {
			return err
		}
		if _, err := t.Write(data); err != nil {
			return err
		}
	}
	return t.Close()
}

// serveClock serves this node's clock at /clock on port 8080 until ctx ends, as benchsvc does.
func serveClock(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /clock", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, time.Now().UnixNano())
	})
	s := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = s.Close()
	}()
	if err := s.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// readTrigger returns the time of the trigger, and false while there is none.
func readTrigger(dir string) (int64, bool, error) {
	b, err := os.ReadFile(filepath.Join(dir, markTrigger)) //nolint:gosec // G304: the directory the user names
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	at, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return at, err == nil, err
}
