// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command collect observes one run of environment E3 or E4 from inside the cluster and writes its
// raw files, in the formats of packages bench/internal/e3 and e4. bench/e3/run.sh and
// bench/temporal/run.sh run it in a pod and talk to it through kubectl exec, with the other
// subcommands.
//
//	collect run [flags]     observe a run of benchsvc (E3); see below
//	collect temporal [flags]  observe a run of Temporal (E4); see below
//	collect now             print this node's clock in nanoseconds since the Unix epoch
//	collect wait <mark>     wait until the running collect has reached a mark: converged, ended or done
//	collect trigger         say that the change is about to be made, and print the clock
//	collect fetch           write the files of the run to standard output as a tar archive
//	collect load            sample the counts of the load generator of E4 every second
//	collect cat <file>      write one file of the output directory to standard output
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
//
// "collect temporal" does the same for the pods of Temporal's history service, labelled
// app=temporal-history: from the instrumentation lines in their output it follows which host has
// each shard and every host's ring. The service has converged when every shard has a host and all
// hosts have the same ring. After a rolling update or a scale-up it waits for the rollout of the
// Deployment temporal-history, after a crash for 60 s, then until the service has converged, and
// then 60 s more; the run lasts at least as long as the load ran before it, so that the windows
// before and during the change can be compared. It measures the nodes' clocks through the pods
// labelled app=clock, and takes the start of each workflow from the debug output of the load
// generator, the container scenario of the pod labelled app=load.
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
	"github.com/hmdsefi/tenure/bench/internal/e4"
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
		return errors.New("want a subcommand: run, temporal, now, wait, trigger, fetch, load, cat or clock")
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
	var tr e4.Run
	if args[0] == "temporal" {
		flags.StringVar(&tr.Experiment, "experiment", "", "name of the experiment")
		flags.StringVar(&tr.Configuration, "configuration", "", "name of the configuration")
		flags.IntVar(&tr.HistoryShards, "history-shards", 0, "number of history shards")
		flags.IntVar(&tr.HistoryHosts, "history-hosts", 0, "number of history hosts before the trigger")
		flags.IntVar(&tr.Repetition, "repetition", 1, "number of the repetition")
		flags.Float64Var(&tr.Rate, "rate", 0, "workflows the load starts per second")
		flags.TextVar(&tr.Before, "before", e3.Duration(5*time.Minute), "how long the load runs before the trigger")
	}
	result := flags.String("result", "/out/result.json", "load: the result file of the load generator")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	switch args[0] {
	case "temporal":
		if !slices.Contains(e4.Experiments, tr.Experiment) || !slices.Contains(e4.Configurations, tr.Configuration) || tr.HistoryShards < 1 {
			return fmt.Errorf("unknown experiment %q or configuration %q, or no history shards", tr.Experiment, tr.Configuration)
		}
		if err := observeTemporal(ctx, tr, *out); err != nil {
			return err
		}
		<-ctx.Done() // the container must run for kubectl exec to reach its files
		return nil
	case "load":
		return sampleLoad(ctx, *result, *out, loadPeriod)
	case "cat":
		f, err := os.Open(filepath.Join(*out, filepath.Base(flags.Arg(0)))) //nolint:gosec // G703: a file of the directory the user names
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		_, err = io.Copy(stdout, f)
		return err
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

// fetch writes the result files of dir to w as a tar archive: those of E4 when there is one, and
// otherwise those of E3.
func fetch(dir string, w io.Writer) error {
	t := tar.NewWriter(w)
	names := []string{e3.RunFile, e3.ProbesFile, e3.ShardsFile, e3.EventsFile, e3.WritesFile, e3.TablesFile}
	if _, err := os.Stat(filepath.Join(dir, e4.TemporalFile)); err == nil { //nolint:gosec // G703: the directory the user names
		names = []string{e3.RunFile, e4.TemporalFile, e4.StartsFile}
	}
	for _, name := range names {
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
