// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command benchsvc is the service environment E3 measures: one tenure member on the Kubernetes
// adapter, with one space, bench, whose shards do nothing but exist.
//
// It runs in a pod and takes its ID, address and namespace from POD_NAME, POD_IP and
// POD_NAMESPACE. The flag -shards sets the number of shards and -slots the number of slots, 0 to
// place shards on pod names. It serves on port 8080:
//
//   - GET /probe/<shard>: 200 when this member owns the shard, and otherwise 421 with the owner's
//     address in Tenure-Route, when it knows one;
//   - GET /clock: this node's clock in nanoseconds since the Unix epoch, from which cmd/collect
//     measures the offsets of the nodes' clocks;
//   - /debug/tenure/: the ownership table and recent events, from debughttp.
//
// It writes one JSON object per line to standard output: {"event": ...} for each event of the
// node, in debughttp's encoding, and, at the start, every 10 s and at the end, {"unix_nano": ...,
// "requests": [{"method", "path", "count"}, ...]} with the number of requests it has sent to the
// Kubernetes API so far. On SIGTERM it hands its shards over, leaves the group and exits 0. With the
// flag -crash it dies on SIGTERM instead, at once and without a word to anyone, as a killed
// process does: Kubernetes sends SIGTERM first even when a pod is deleted without a grace period,
// and this member needs only milliseconds to hand over.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/debughttp"
	"github.com/hmdsefi/tenure/k8s"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	space = "bench"
	group = "bench"
	port  = "8080"

	// countPeriod is how often the request counts are written.
	countPeriod = 10 * time.Second
	// closeTimeout bounds the handover on SIGTERM; it is shorter than a pod's default grace
	// period of 30 s.
	closeTimeout = 25 * time.Second
	// startPatience is how long to try to start the node, and startRetry the time between two
	// attempts.
	startPatience = time.Minute
	startRetry    = 250 * time.Millisecond
	// crashStatus is the exit status of a process that SIGKILL ended.
	crashStatus = 137
)

func main() {
	shards := flag.Int("shards", 64, "number of shards")
	slots := flag.Int("slots", 0, "number of slots, or 0 to place shards on pod names")
	crash := flag.Bool("crash", false, "die on SIGTERM without handing over")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := run(ctx, os.Stdout, *shards, *slots, *crash); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "benchsvc:", err)
		os.Exit(1) //nolint:gocritic // exitAfterDefer: the process ends, and its signal handler with it
	}
}

// run serves until ctx ends. With crash, the process ends then too.
func run(ctx context.Context, stdout io.Writer, shards, slots int, crash bool) error {
	env := make(map[string]string)
	for _, key := range []string{"POD_NAME", "POD_IP", "POD_NAMESPACE"} {
		if env[key] = os.Getenv(key); env[key] == "" {
			return fmt.Errorf("%s is not set", key)
		}
	}
	out := &lineWriter{w: stdout}
	counts := newRequestCounts()
	rc, err := k8s.RESTConfig(rest.InClusterConfig())
	if err != nil {
		return err
	}
	rc.Wrap(counts.wrap)
	client, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", ":"+port) //nolint:gosec // G102: the pod's other containers and other pods reach it by the pod's IP
	if err != nil {
		return err
	}
	defer func() { _ = listener.Close() }()

	stopCounts := counts.report(out, countPeriod)
	defer stopCounts()
	adapter := k8s.New(client, env["POD_NAMESPACE"], group)
	cfg := config(tenure.Member{ID: env["POD_NAME"], Addr: net.JoinHostPort(env["POD_IP"], port)}, adapter, adapter, shards, slots, out)
	node, err := startNode(ctx, func() (*tenure.Node, error) { return tenure.Start(ctx, cfg) })
	if err != nil {
		return err
	}
	server := &http.Server{Handler: newHandler(node), ReadHeaderTimeout: 10 * time.Second}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err = <-served:
	case <-ctx.Done():
		if crash {
			os.Exit(crashStatus) //nolint:gocritic // exitAfterDefer: a crash cleans nothing up
		}
	}
	// The server answers probes with routes to the new owners while the node hands over.
	closeCtx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	return errors.Join(err, node.Close(closeCtx), server.Close())
}

// startNode calls start until it succeeds, for at most startPatience. On some clusters a new pod
// reaches the API server only after a moment, and a container that exits for that would start
// again with its output cut in two.
func startNode(ctx context.Context, start func() (*tenure.Node, error)) (*tenure.Node, error) {
	deadline := time.Now().Add(startPatience)
	for {
		node, err := start()
		if err == nil || ctx.Err() != nil || time.Now().After(deadline) {
			return node, err
		}
		_, _ = fmt.Fprintln(os.Stderr, "benchsvc: trying again:", err)
		select {
		case <-ctx.Done():
		case <-time.After(startRetry):
		}
	}
}

// config returns the node's configuration: one unfenced space whose shards do nothing until
// they are told to stop, and events written to out.
func config(self tenure.Member, m tenure.Membership, s tenure.Store, shards, slots int, out *lineWriter) tenure.Config {
	events := newEventLog(out)
	return tenure.Config{
		Self:       self,
		Membership: m,
		Store:      s,
		Slots:      slots,
		Timing:     core.DefaultTiming,
		Spaces: []tenure.Space{{
			Name:   space,
			Shards: shards,
			Run: func(ctx context.Context, _ *tenure.Shard) error {
				<-ctx.Done()
				return nil
			},
			ShardOf: shardOf,
		}},
		Logger:  events.logger(),
		OnEvent: events.onEvent,
	}
}

// shardOf maps the key "3" to shard 3, and a key that is no canonical decimal to -1, which is
// outside every space.
func shardOf(key string) int {
	n, err := strconv.Atoi(key)
	if err != nil || strconv.Itoa(n) != key {
		return -1
	}
	return n
}

// newHandler returns the HTTP handler of a node.
func newHandler(n *tenure.Node) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /probe/{shard}", func(w http.ResponseWriter, r *http.Request) {
		_, err := n.Local(space, r.PathValue("shard"))
		var notOwner *tenure.NotOwnerError
		switch {
		case err == nil:
			w.WriteHeader(http.StatusOK)
		case errors.As(err, &notOwner):
			if notOwner.Route.Addr != "" {
				w.Header().Set("Tenure-Route", notOwner.Route.Addr)
			}
			w.WriteHeader(http.StatusMisdirectedRequest)
		case errors.Is(err, tenure.ErrClosed):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		default:
			http.Error(w, err.Error(), http.StatusNotFound)
		}
	})
	mux.HandleFunc("GET /clock", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, time.Now().UnixNano())
	})
	mux.Handle("/debug/tenure/", http.StripPrefix("/debug/tenure", debughttp.Handler(n)))
	return mux
}
