// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
	"github.com/hmdsefi/tenure/bench/internal/e4"
)

func shardLine(shard int, event string) string {
	return fmt.Sprintf(`{"level":"info","msg":"tenure_bench","tenure_bench":"shard","shard":%d,"event":%q,"host":"h","unix_nano":5}`, shard, event)
}

func ringLine(service, sum string) string {
	return fmt.Sprintf(`{"level":"info","msg":"tenure_bench","tenure_bench":"ring","service":%q,"members":2,"checksum":%q,"unix_nano":6}`, service, sum)
}

// TestTemporalLines checks when the history service counts as settled, as its hosts' lines come
// in, and that the lines end up in the file package e4 reads.
func TestTemporalLines(t *testing.T) {
	dir := t.TempDir()
	l, err := newTemporalLines(dir, 2)
	if err != nil {
		t.Fatal(err)
	}
	pods := []e3.Pod{{Name: "a", Seen: 1}, {Name: "b", Seen: 1}}
	for i, step := range []struct {
		pod, line string
		want      bool
	}{
		{"a", shardLine(1, "acquired"), false},
		{"b", shardLine(2, "acquired"), false}, // every shard has a host, and no ring is known
		{"a", ringLine("history", "x"), false},
		{"b", ringLine("history", "y"), false},
		{"b", ringLine("history", "x"), true},
		{"b", ringLine("frontend", "z"), true},
		{"a", "a message of Temporal's own", true},
		{"b", shardLine(1, "acquired"), true}, // taken from a, which gives it up after
		{"a", shardLine(1, "closed"), true},
		{"b", shardLine(1, "closed"), false},
		{"a", shardLine(1, "acquired"), true},
	} {
		if err := l.read(step.pod, strings.NewReader(step.line+"\n")); err != nil {
			t.Fatal(err)
		}
		if got := l.settled(pods, 100); got != step.want {
			t.Errorf("after line %d, %s from %s, settled is %v, want %v", i+1, step.line, step.pod, got, step.want)
		}
	}
	pods[0].Deleted = 50
	if l.settled(pods, 100) {
		t.Error("a shard on a pod that is gone counts as owned")
	}
	if err := l.read("a", strings.NewReader(shardLine(0, "acquired"))); err == nil {
		t.Error("a line of shard 0 gives no error")
	}
	if err := l.close(); err != nil {
		t.Fatal(err)
	}

	run := e4.Run{HistoryShards: 2, Trigger: 1, End: 2, Before: 1}
	b, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}
	gzipTo(t, filepath.Join(dir, "workflows.csv.gz"), e4.WorkflowHeader+"\n7,1797433000300000000,Completed\n")
	st, err := newStarts(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.read("load", strings.NewReader(`{"L":"INFO","T":"2026-12-16T14:56:39.000Z","C":"x.go:1","M":"Starting"}
{"L":"DEBUG","T":"2026-12-16T14:56:40.123Z","C":"x.go:1","M":"Running iteration 6"}
{"L":"DEBUG","T":"2026-12-16T14:56:40.125Z","C":"x.go:1","M":"Executing kitchen sink workflow with options: &{...}","iteration":7}
{"L":"DEBUG","T":"2026-12-16T18:56:41.000+0400","C":"x.go:1","M":"Executing kitchen sink workflow with options: &{...}","iteration":8}
`)); err != nil {
		t.Fatal(err)
	}
	if err := st.close(); err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"run.json": string(b), "load.csv": e4.LoadHeader + "\n1,2,3,4\n", "apiserver.csv": e3.APIServerHeader + "\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	d, err := e4.Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Shards) != 6 || d.Shards[0] != (e4.ShardEvent{Pod: "a", Shard: 1, Acquired: true, UnixNano: 5}) || len(d.Rings) != 4 {
		t.Errorf("the lines read back are %+v and %+v", d.Shards, d.Rings)
	}

	if want := []e4.Workflow{{Start: 1797433000125000000, Close: 1797433000300000000, Status: "Completed"}, {Start: 1797433001000000000}}; !slices.Equal(d.Workflows, want) {
		t.Errorf("the workflows read back are %+v, want %+v", d.Workflows, want)
	}

	// fetch takes the files of E4 when there are any.
	var out strings.Builder
	if err := fetch(dir, &out); err != nil || !strings.Contains(out.String(), "temporal.jsonl.gz") || !strings.Contains(out.String(), "starts.csv.gz") || !strings.Contains(out.String(), "run.json") {
		t.Errorf("fetch returns %v and an archive without E4's files", err)
	}
}

// TestSampleLoad checks that the load generator's counts are sampled while its file changes, and
// that a missing or half-written file gives no line.
func TestSampleLoad(t *testing.T) {
	dir := t.TempDir()
	result := filepath.Join(dir, "result.json")
	write := func(text string) {
		if err := os.WriteFile(result, []byte(text), 0o600); err != nil {
			t.Error(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- sampleLoad(ctx, result, dir, 5*time.Millisecond) }()
	count := func() []string {
		b, _ := os.ReadFile(filepath.Join(dir, "load.csv")) //nolint:gosec // G304: a file this test wrote
		return strings.Split(strings.TrimSpace(string(b)), "\n")
	}
	waitLines := func(suffix string) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			lines := count()
			if strings.HasSuffix(lines[len(lines)-1], suffix) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("no line ends in %s: %q", suffix, lines)
			}
		}
	}
	waitLines(e4.LoadHeader)
	write(`{"outcome": "running", "iterations": {"started": 12, "succ`)
	time.Sleep(50 * time.Millisecond)
	write(`{"outcome": "running", "iterations": null}`)
	time.Sleep(50 * time.Millisecond)
	if lines := count(); len(lines) != 1 {
		t.Errorf("a file without counts gives the lines %q", lines)
	}
	write(`{"outcome": "running", "iterations": {"started": 12, "succeeded": 9, "failed": 1}}`)
	waitLines(",12,9,1")
	write(`{"outcome": "running", "iterations": {"started": 20, "succeeded": 15, "failed": 2}}`)
	waitLines(",20,15,2")
	cancel()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// TestTemporalCommand checks the arguments of "collect temporal" and the subcommand cat.
func TestTemporalCommand(t *testing.T) {
	for _, args := range [][]string{
		{"temporal"},
		{"temporal", "-experiment", "deploy", "-configuration", "x", "-history-shards", "512"},
		{"temporal", "-experiment", "steady", "-configuration", "ringpop", "-history-shards", "512"},
		{"temporal", "-experiment", "deploy", "-configuration", "ringpop"},
	} {
		if err := command(t.Context(), args, nil); err == nil || !strings.Contains(err.Error(), "unknown experiment") {
			t.Errorf("collect %q returns %v", args, err)
		}
	}
	dir := t.TempDir()
	if err := mark(dir, "load.csv", "text"); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	if err := command(t.Context(), []string{"cat", "-out", dir, "load.csv"}, &out); err != nil || out.String() != "text" {
		t.Errorf("collect cat writes %q, %v", out.String(), err)
	}
	if err := command(t.Context(), []string{"cat", "-out", dir, "nothing"}, &out); err == nil {
		t.Error("collect cat of a missing file returns no error")
	}
}
