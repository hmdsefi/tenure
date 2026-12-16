// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/bench/internal/e3"
)

const (
	trigger = int64(1_800_000_000_000_000_000)
	ms      = int64(time.Millisecond)
)

// A synthetic run: what the files of one repetition say.
type synthetic struct {
	run       e3.Run
	probes    []string // lines of probes.csv.gz without the pod
	events    []string
	writes    []string
	samples   []e3.Sample
	apiserver []string
}

// event appends an event of a pod at after the trigger.
func (s *synthetic) event(pod string, after int64, kind string, shard int, term uint64) {
	at := time.Unix(0, trigger+after).UTC().Format(time.RFC3339Nano)
	s.events = append(s.events, fmt.Sprintf(`{"pod":%q,"event":{"seq":1,"time":%q,"kind":%q,"space":"bench","shard":%d,"term":%d}}`, pod, at, kind, shard, term))
}

// tables returns the tables of pods that agree that shard s belongs to owners[s] with terms[s].
func tables(pods, owners []string, terms []uint64) []e3.PodTable {
	out := make([]e3.PodTable, len(pods))
	for i, p := range pods {
		out[i].Pod = p
		for s, o := range owners {
			r := e3.Row{State: "idle", Holder: o + "/1", Term: terms[s], Route: o}
			if o == p {
				r.State = "owned"
			}
			out[i].Rows = append(out[i].Rows, r)
		}
	}
	return out
}

// steady returns a run of 60 s with three pods and four shards in which nothing happens: every
// probe succeeds, the tables agree, and each pod writes every 2 s.
func steady(name string, rep int) *synthetic {
	pods := []string{"a", "b", "c"}
	s := &synthetic{run: e3.Run{
		Experiment: name, Repetition: rep, Shards: 4, Slots: 3, Replicas: 3,
		Trigger: trigger, End: trigger + 60_000*ms,
		ProbeInterval: e3.Duration(100 * time.Millisecond), PollInterval: e3.Duration(100 * time.Millisecond), RetryPeriod: e3.Duration(2 * time.Second),
		Polls: 600,
		Clocks: []e3.Clock{
			{Node: "n1", When: "start", Offset: e3.Duration(2 * time.Millisecond), RTT: e3.Duration(time.Millisecond)},
			{Node: "n2", When: "end", Offset: e3.Duration(-3 * time.Millisecond), RTT: e3.Duration(500 * time.Microsecond)},
		},
	}}
	for i, p := range pods {
		s.run.Pods = append(s.run.Pods, e3.Pod{Name: p, UID: p + "-uid", Node: "n" + strconv.Itoa(i+1), Seen: trigger - 60_000*ms})
	}
	for t := int64(-1000); t < 5000; t += 100 {
		for shard := range 4 {
			s.probes = append(s.probes, fmt.Sprintf("%d,%d,true,1", trigger+t*ms, shard))
		}
	}
	for shard := range 4 {
		s.event(pods[shard%3], -50_000*ms, "shard.acquired", shard, 10)
	}
	for t := int64(-20_000); t <= 70_000; t += 10_000 {
		for _, p := range pods {
			n := (t + 20_000) / 2000
			s.writes = append(s.writes,
				fmt.Sprintf("%d,%s,PUT,/apis/coordination.k8s.io/v1/namespaces/x/leases,%d", trigger+t*ms, p, n),
				fmt.Sprintf("%d,%s,GET,/apis/coordination.k8s.io/v1/namespaces/x/leases,%d", trigger+t*ms, p, 7*n))
		}
	}
	s.samples = []e3.Sample{{UnixNano: trigger - 5000*ms, Pods: tables(pods, []string{"a", "b", "c", "a"}, []uint64{10, 10, 10, 10})}}
	s.apiserver = []string{
		// The other clients write 2 a second, and the pods 1.5.
		fmt.Sprintf("%d,idle,start,100", trigger-200_000*ms), fmt.Sprintf("%d,idle,end,160", trigger-170_000*ms),
		fmt.Sprintf("%d,run,start,1000", trigger), fmt.Sprintf("%d,run,end,1210", trigger+60_000*ms),
	}
	return s
}

func gz(t *testing.T, text string) string {
	t.Helper()
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	if _, err := w.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// files returns the files of the run, by path in the set.
func (s *synthetic) files(t *testing.T) map[string]string {
	t.Helper()
	run, err := json.Marshal(s.run)
	if err != nil {
		t.Fatal(err)
	}
	var samples strings.Builder
	for _, x := range s.samples {
		b, err := json.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		samples.Write(append(b, '\n'))
	}
	lines := func(header string, rows []string) string {
		return strings.Join(append([]string{header}, rows...), "\n") + "\n"
	}
	probes := make([]string, len(s.probes))
	for i, p := range s.probes {
		probes[i] = p + ",a"
	}
	dir := s.run.Experiment + "/" + strconv.Itoa(s.run.Repetition) + "/"
	return map[string]string{
		dir + "run.json":        string(run),
		dir + "probes.csv.gz":   gz(t, lines("unix_nano,shard,ok,hops,pod", probes)),
		dir + "events.jsonl.gz": gz(t, strings.Join(s.events, "\n")+"\n"),
		dir + "writes.csv":      lines("unix_nano,pod,method,path,count", s.writes),
		dir + "tables.jsonl.gz": gz(t, samples.String()),
		dir + "apiserver.csv":   lines("unix_nano,window,edge,count", s.apiserver),
	}
}

// e3Files returns the files of a set with five repetitions of each named experiment, each
// changed by change when it is not nil.
func e3Files(t *testing.T, change func(s *synthetic), names ...string) map[string]string {
	t.Helper()
	files := map[string]string{"env.json": testEnv("e3")}
	for _, name := range names {
		for rep := 1; rep <= 5; rep++ {
			s := steady(name, rep)
			if change != nil {
				change(s)
			}
			maps.Copy(files, s.files(t))
		}
	}
	return files
}

const e3Set = "2026-12-01-e3-test"

// summarize writes a set and returns its summary, which benchreport must accept.
func summarize(t *testing.T, name string, files map[string]string) string {
	t.Helper()
	code, stderr, summary := runReport(t, writeSet(t, name, files))
	if code != 0 {
		t.Fatalf("benchreport exits %d: %s", code, stderr)
	}
	return summary
}

// tableRow returns the cells of the first row of the section titled title that starts with
// first, by column.
func tableRow(t *testing.T, summary, title, first string) map[string]string {
	t.Helper()
	_, after, ok := strings.Cut(summary, "\n## "+title+"\n")
	if !ok {
		t.Fatalf("the summary has no section %q:\n%s", title, summary)
	}
	text, _, _ := strings.Cut(after, "\n## ")
	var head []string
	for l := range strings.Lines(text) {
		if !strings.HasPrefix(l, "| ") {
			continue
		}
		cells := strings.Split(strings.Trim(strings.TrimSpace(l), "| "), " | ")
		if head == nil {
			head = cells
			continue
		}
		if cells[0] == first {
			row := make(map[string]string)
			for i, c := range cells {
				row[head[i]] = c
			}
			return row
		}
	}
	t.Fatalf("section %q has no row %q:\n%s", title, first, text)
	return nil
}

// fail makes the probes of shard fail from the given time after the trigger, n in a row.
func (s *synthetic) fail(shard int, from int64, n int) {
	for i, p := range s.probes {
		at, rest, _ := strings.Cut(p, ",")
		v, _ := strconv.ParseInt(at, 10, 64)
		if after := v - trigger; after >= from && after < from+int64(n)*100*ms && strings.HasPrefix(rest, strconv.Itoa(shard)+",") {
			s.probes[i] = fmt.Sprintf("%s,%d,false,3", at, shard)
		}
	}
}

// TestUnavailability checks both views of unavailability: shard 3 failing four probes in a row
// gives 400 ms, failures before the trigger do not count, and a shard.releasing event 350 ms
// before the shard.acquired event on another pod gives a gap of 350 ms (AT-BEN-11).
func TestUnavailability(t *testing.T) {
	summary := summarize(t, e3Set, e3Files(t, func(s *synthetic) {
		s.fail(3, 300*ms, 4)
		s.fail(1, -500*ms, 5)
		s.event("a", 400*ms, "shard.releasing", 3, 10)
		s.event("b", 750*ms, "shard.acquired", 3, 11)
	}, e3.DeploySlots))
	row := tableRow(t, summary, "Unavailability seen by clients", "`deploy-slots`")
	for column, want := range map[string]string{probesMedian: "0 ms", probesP99: "400 ms", probesMax: "400 ms", probesSum: "0.40"} {
		if row[column] != want {
			t.Errorf("%s is %s, want %s", column, row[column], want)
		}
	}
	if !strings.Contains(summary, "probe interval of 100ms") {
		t.Error("the summary does not state the probe interval")
	}
	row = tableRow(t, summary, "Ownership gaps", "`deploy-slots`")
	for column, want := range map[string]string{gapMedian: "350 ms", gapP99: "350 ms", gapMax: "350 ms", gapSum: "0.35", gapError: "6 ms"} {
		if row[column] != want {
			t.Errorf("%s is %s, want %s", column, row[column], want)
		}
	}
}

// TestManyGaps checks a shard that moves 120 times, each time with a gap 1 ms longer than the one
// before: each gap starts at the release of the term before, and the 99th percentile is not the
// longest gap.
func TestManyGaps(t *testing.T) {
	summary := summarize(t, e3Set, e3Files(t, func(s *synthetic) {
		for i := int64(1); i <= 120; i++ {
			from, to := "ab"[(i+1)%2:(i+1)%2+1], "ab"[i%2:i%2+1]
			s.event(from, i*400*ms, "shard.releasing", 0, uint64(9+i))
			s.event(to, (i*400+i)*ms, "shard.acquired", 0, uint64(10+i))
		}
	}, e3.ScaleUp))
	row := tableRow(t, summary, "Ownership gaps", "`scale-up`")
	for column, want := range map[string]string{gapMedian: "60 ms", gapP99: "119 ms", gapMax: "120 ms", gapSum: "7.26"} {
		if column == gapMedian && row[column] == "61 ms" { // 60.5 ms, rounded either way
			continue
		}
		if row[column] != want {
			t.Errorf("%s is %s, want %s", column, row[column], want)
		}
	}
}

// TestKilledPodGap checks that the gap of a shard whose owner was killed starts at the deletion
// of its pod, and that a killed owner without a recorded deletion is refused.
func TestKilledPodGap(t *testing.T) {
	kill := func(s *synthetic) {
		s.run.Pods[2].Deleted = trigger + 100*ms
		s.run.Pods = append(s.run.Pods, e3.Pod{Name: "d", UID: "d-uid", Node: "n3", Seen: trigger + 500*ms})
		s.event("d", 15_100*ms, "shard.acquired", 2, 11)
	}
	summary := summarize(t, e3Set, e3Files(t, kill, e3.CrashSlots))
	if row := tableRow(t, summary, "Ownership gaps", "`crash-slots`"); row[gapMax] != "15.0 s" || row[gapSum] != "15.00" {
		t.Errorf("the gap of the killed pod's shard is %s, summed %s, want 15.0 s", row[gapMax], row[gapSum])
	}
	if row := tableRow(t, summary, "Shard moves", "`crash-slots`"); row[moves] != "1" || row[replaced] != "1" || row[movesPerPod] != "1.0" {
		t.Errorf("the moves are %v, want 1 move and 1 pod replaced", row)
	}
	dir := writeSet(t, e3Set, e3Files(t, func(s *synthetic) {
		kill(s)
		s.run.Pods[2].Deleted = 0
	}, e3.CrashSlots))
	want := "benchreport: " + dir + "/crash-slots/1: shard 2: term 10 of c has neither an event of its end nor a deleted pod\n"
	if code, stderr, _ := runReport(t, dir); code != 1 || stderr != want {
		t.Errorf("a gap without a start: exits %d with %q, want 1 with %q", code, stderr, want)
	}
}

// TestExpiredGap checks the end of a term that the owner did not release: the first of the events
// that end it counts, not the later deletion of its pod, and an overlap of two owners that the clocks
// do not explain is refused.
func TestExpiredGap(t *testing.T) {
	expire := func(at int64) func(s *synthetic) {
		return func(s *synthetic) {
			s.event("c", at+100*ms, "shard.lost", 2, 10)
			s.event("c", at, "shard.expired", 2, 10)
			s.event("a", 1000*ms, "shard.acquired", 2, 11)
			s.run.Pods[2].Deleted = trigger + 2000*ms
		}
	}
	for at, want := range map[int64]string{400 * ms: "600 ms", 1004 * ms: "0 ms"} {
		summary := summarize(t, e3Set, e3Files(t, expire(at), e3.ScaleDown))
		if row := tableRow(t, summary, "Ownership gaps", "`scale-down`"); row[gapMax] != want {
			t.Errorf("a term that expired %d ms after the trigger leaves a gap of %s, want %s", at/ms, row[gapMax], want)
		}
	}
	dir := writeSet(t, e3Set, e3Files(t, expire(1100*ms), e3.ScaleDown))
	want := "benchreport: " + dir + "/scale-down/1: shard 2: term 11 began 100ms before term 10 of c had ended\n"
	if code, stderr, _ := runReport(t, dir); code != 1 || stderr != want {
		t.Errorf("two owners at once: exits %d with %q, want 1 with %q", code, stderr, want)
	}
}

// TestCrashHandover checks that a set whose crashed pod drained first is refused, and that a
// rolling update's pods may drain.
func TestCrashHandover(t *testing.T) {
	drain := func(s *synthetic) {
		s.run.Pods[2].Deleted = trigger + 500*ms
		s.event("c", 100*ms, "node.draining", 0, 0)
		s.event("c", 200*ms, "shard.releasing", 2, 10)
		s.event("a", 300*ms, "shard.acquired", 2, 11)
	}
	dir := writeSet(t, e3Set, e3Files(t, drain, e3.CrashIDs))
	want := "benchreport: " + dir + "/crash-ids/1: pod c handed its shards over, so it did not crash\n"
	if code, stderr, _ := runReport(t, dir); code != 1 || stderr != want {
		t.Errorf("a crash with a handover: exits %d with %q, want 1 with %q", code, stderr, want)
	}
	summarize(t, e3Set, e3Files(t, drain, e3.DeployIDs))
}

// TestConvergence checks that the last disagreement ending 1.2 s after the trigger gives 1.2 s,
// with the poll interval stated, and that a run that ends in disagreement is refused
// (AT-BEN-12).
func TestConvergence(t *testing.T) {
	pods := []string{"a", "b", "c"}
	before := tables(pods, []string{"a", "b", "c", "a"}, []uint64{10, 10, 10, 10})
	moving := tables(pods, []string{"a", "b", "c", "b"}, []uint64{10, 10, 10, 11})
	moving[2].Rows[3] = before[2].Rows[3] // c has not heard of the move
	after := tables(pods, []string{"a", "b", "c", "b"}, []uint64{10, 10, 10, 11})
	polls := func(s *synthetic) {
		s.samples = append(s.samples,
			e3.Sample{UnixNano: trigger + 300*ms, Pods: moving},
			e3.Sample{UnixNano: trigger + 700*ms, Pods: after},
			e3.Sample{UnixNano: trigger + 900*ms, Pods: moving},
			e3.Sample{UnixNano: trigger + 1200*ms, Pods: after})
	}
	summary := summarize(t, e3Set, e3Files(t, polls, e3.DeployIDs))
	if row := tableRow(t, summary, "Convergence", "`deploy-ids`"); row[convergence] != "1200 ms" {
		t.Errorf("the convergence is %s, want 1200 ms", row[convergence])
	}
	if !strings.Contains(summary, "polled every 100ms") {
		t.Error("the summary does not state the poll interval")
	}
	if row := tableRow(t, summarize(t, e3Set, e3Files(t, nil, e3.Steady)), "Convergence", "`steady`"); row[convergence] != "0 ms" {
		t.Errorf("the convergence of a steady group is %s, want 0 ms", row[convergence])
	}
	dir := writeSet(t, e3Set, e3Files(t, func(s *synthetic) {
		polls(s)
		s.samples = s.samples[:4]
	}, e3.DeployIDs))
	want := "benchreport: " + dir + "/deploy-ids/1: the group had not converged at the last poll\n"
	if code, stderr, _ := runReport(t, dir); code != 1 || stderr != want {
		t.Errorf("a run that did not converge: exits %d with %q, want 1 with %q", code, stderr, want)
	}
}

// TestWritesExpectation checks that three members over 60 s with four moves are expected to
// write 98 times, next to the measured count, and the cross-check with the API server's count
// (AT-BEN-13).
func TestWritesExpectation(t *testing.T) {
	summary := summarize(t, e3Set, e3Files(t, func(s *synthetic) {
		for shard := range 4 {
			from, to := "abca"[shard:shard+1], "bcab"[shard:shard+1]
			s.event(from, 1000*ms, "shard.releasing", shard, 10)
			s.event(to, 1100*ms, "shard.acquired", shard, 11)
		}
		// Pod a writes 9 times more in the window, and once more before it.
		for i, w := range s.writes {
			f := strings.Split(w, ",")
			at, _ := strconv.ParseInt(f[0], 10, 64)
			if f[1] != "a" || f[2] != "PUT" {
				continue
			}
			n, _ := strconv.Atoi(f[4])
			if at >= trigger {
				n++
			}
			if at > trigger {
				n += 9
			}
			f[4] = strconv.Itoa(n)
			s.writes[i] = strings.Join(f, ",")
		}
	}, e3.DeploySlots))
	row := tableRow(t, summary, "Kubernetes API writes", "`deploy-slots`")
	for column, want := range map[string]string{memberTime: "180.0", writes: "99", expected: "98", perMember: "1.10", extraWrites: "9"} {
		if row[column] != want {
			t.Errorf("%s is %s, want %s", column, row[column], want)
		}
	}
	// 210 writes in the run, minus 60 s of the others' 2 a second.
	row = tableRow(t, summary, "API server cross-check", "`deploy-slots`")
	if row[serverWrites] != "90.0" || row[podWrites] != "99.0" {
		t.Errorf("the cross-check says %s and %s, want 90.0 and 99.0", row[serverWrites], row[podWrites])
	}
}

// TestE3Summary checks the spread over repetitions, the losses of the variant with slots, the
// note on absent experiments and the refusal of incomplete sets.
func TestE3Summary(t *testing.T) {
	files := e3Files(t, nil, e3.DeployIDs, e3.DeployStatefulSet)
	for rep, n := range map[int]int{1: 5, 2: 1, 3: 3, 4: 2, 5: 9} {
		s := steady(e3.DeploySlots, rep)
		s.fail(0, 1000*ms, n)
		maps.Copy(files, s.files(t))
	}
	summary := summarize(t, e3Set, files)
	if row := tableRow(t, summary, "Unavailability seen by clients", "`deploy-slots`"); row[probesMax] != "300 ms (100 ms to 900 ms)" {
		t.Errorf("the worst shard's unavailability is %q, want the median with the range", row[probesMax])
	}
	if !strings.Contains(summary, "This set does not have `steady`, `crash-slots`, `crash-ids`, `scale-up`, `scale-down`.") {
		t.Error("the summary does not name the absent experiments")
	}
	losses := lossSection(t, summary)
	for _, want := range []string{
		"| `deploy-slots` | " + probesMax + " | 300 ms | 0 ms (`deploy-ids`) | from 0 (p=0.008) |",
		"| `deploy-slots` | " + probesMax + " | 300 ms | 0 ms (`deploy-statefulset`) | from 0 (p=0.008) |",
		"| `deploy-slots` | " + probesSum + " | 0.30 | 0.00 (`deploy-ids`) | from 0 (p=0.008) |",
	} {
		if !strings.Contains(losses, want) {
			t.Errorf("the losses lack %q:\n%s", want, losses)
		}
	}
	if n := strings.Count(losses, "| `deploy-slots` |"); n != 4 {
		t.Errorf("%d losses, want 4:\n%s", n, losses)
	}

	for _, tc := range []struct {
		name   string
		change func(files map[string]string)
		want   string
	}{
		{"four repetitions", func(f map[string]string) {
			for path := range f {
				if strings.HasPrefix(path, "deploy-ids/5/") {
					delete(f, path)
				}
			}
		}, "/deploy-ids: 4 repetitions, want 5"},
		{"a missing file", func(f map[string]string) { delete(f, "deploy-ids/2/writes.csv") }, "/deploy-ids/2/writes.csv: no such file or directory"},
		{"another repetition's files", func(f map[string]string) { f["deploy-ids/2/run.json"] = f["deploy-ids/1/run.json"] }, "/deploy-ids/2: run.json is of repetition 1 of deploy-ids"},
		{"other settings", func(f map[string]string) {
			f["deploy-ids/3/run.json"] = strings.Replace(f["deploy-ids/3/run.json"], `"probe_interval":"100ms"`, `"probe_interval":"200ms"`, 1)
		}, "/deploy-ids/3: run.json has other settings than repetition 1"},
		{"an API server that could not be read", func(f map[string]string) {
			f["deploy-ids/4/apiserver.csv"] = strings.Replace(f["deploy-ids/4/apiserver.csv"], "run,start,1000", "run,start,0", 1)
		}, "/deploy-ids/4: apiserver.csv: the run window goes from 0 to 1210 writes"},
		{"another API server at the end", func(f map[string]string) {
			f["deploy-ids/4/apiserver.csv"] = strings.Replace(f["deploy-ids/4/apiserver.csv"], "idle,end,160", "idle,end,60", 1)
		}, "/deploy-ids/4: apiserver.csv: the idle window goes from 100 to 60 writes"},
		{"no experiment", func(f map[string]string) {
			for path := range f {
				if path != "env.json" {
					delete(f, path)
				}
			}
		}, ": no experiment"},
		{"a wrong header", func(f map[string]string) {
			f["deploy-ids/1/writes.csv"] = "unix_nano,pod,method,count\n"
		}, `/deploy-ids/1/writes.csv: header "unix_nano,pod,method,count", want "unix_nano,pod,method,path,count"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := e3Files(t, nil, e3.DeployIDs)
			tc.change(files)
			dir := writeSet(t, e3Set, files)
			code, stderr, _ := runReport(t, dir)
			if want := dir + tc.want + "\n"; code != 1 || !strings.HasSuffix(stderr, want) {
				t.Errorf("exits %d with %q, want 1 with %q", code, stderr, want)
			}
		})
	}
}

// TestPercentile checks the percentiles on samples worked out by hand.
func TestPercentile(t *testing.T) {
	hundred := make([]float64, 100)
	for i := range hundred {
		hundred[i] = float64(100 - i)
	}
	for _, tc := range []struct {
		values []float64
		p      float64
		want   float64
	}{
		{nil, 50, 0}, {[]float64{7}, 99, 7}, {[]float64{3, 1, 2}, 50, 2}, {[]float64{4, 1, 2, 3}, 50, 2.5},
		{hundred, 50, 50.5}, {hundred, 99, 99}, {hundred, 100, 100}, {slices.Repeat([]float64{1, 2}, 32), 99, 2},
	} {
		if got := percentile(tc.values, tc.p); got != tc.want {
			t.Errorf("the %g-th percentile of %d values is %g, want %g", tc.p, len(tc.values), got, tc.want)
		}
	}
}

// TestE2Summary checks the E2 tables: tenure's placements next to hashring on equal inputs, the
// cases hashring does not have, the sums under churn, the slot rows and the losses.
func TestE2Summary(t *testing.T) {
	files := map[string]string{
		"env.json": testEnv("e2"),
		"balance.csv": `placement,members,input,keys,min,max,mean,stddev,max_over_mean,counts
balanced,10,shards,64,6,7,6.40,0.49,1.09,x
balanced,10,shards,512,51,52,51.20,0.40,1.02,x
hashring,10,corpus,65536,1,2,3,635.40,1.14,x
hashring,10,shards,512,36,69,51.20,9.46,1.35,x
rank,10,corpus,65536,1,2,3,71.35,1.02,x
rank,10,shards,512,38,60,51.20,6.65,1.45,x
ringcompat,10,corpus,65536,1,2,3,635.40,1.14,x
ringcompat,10,shards,512,36,69,51.20,9.46,1.35,x
`,
		"moves.csv": `placement,members,input,keys,change,events,moves_mean,moves_max,minimal_mean,excess_mean,excess_max
balanced,10,shards,512,leave,10,64.20,68,51.20,13.00,17
balanced,10,shards,512,slot-replace,10,0.00,0,0.00,0.00,0
hashring,10,shards,512,leave,10,51.20,69,51.20,0.00,0
rank,10,shards,512,leave,10,51.20,60,51.20,0.00,0
ringcompat,10,shards,512,leave,10,51.20,69,51.20,0.00,0
`,
		"churn.csv": `placement,members,step,change,member,live,moves,minimal
balanced,10,1,leave,x,9,455,409
balanced,10,2,join,x,10,452,409
hashring,10,1,leave,x,9,400,400
hashring,10,2,join,x,10,410,410
rank,10,1,leave,x,9,390,390
rank,10,2,join,x,10,419,419
ringcompat,10,1,leave,x,9,400,400
ringcompat,10,2,join,x,10,410,410
`,
	}
	const name = "2026-12-01-e2-test"
	summary := summarize(t, name, files)
	check := func(title, first string, want map[string]string) {
		t.Helper()
		row := tableRow(t, summary, title, first)
		for column, w := range want {
			if row[column] != w {
				t.Errorf("%s, %s: %s is %s, want %s", title, first, column, row[column], w)
			}
		}
	}
	check("Balance: the fullest member", "10 members, 512 shards", map[string]string{"hashring": "1.35", "ringcompat": "1.35", "rank": "1.45", "balanced": "1.02"})
	check("Balance: the fullest member", "10 members, 64 shards", map[string]string{"hashring": "–", "ringcompat": "–", "rank": "–", "balanced": "1.09"})
	check("Balance: spread", "10 members, 65536 keys", map[string]string{"hashring": "635.40", "rank": "71.35", "balanced": "–"})
	check("Moves when one member joins or leaves", "10 members, 512 shards, leave", map[string]string{"hashring": "51.20", "balanced": "64.20"})
	check("Excess moves", "10 members, 512 shards, leave", map[string]string{"hashring": "0.00", "balanced": "13.00"})
	check("Moves under churn", "10 members", map[string]string{"hashring": "810", "ringcompat": "810", "rank": "809", "balanced": "907"})
	check("Excess moves under churn", "10 members", map[string]string{"hashring": "0", "balanced": "89"})
	check("Replacing the member of a slot", "10 members, 512 shards", map[string]string{"mean moves": "0.00", "largest": "0"})

	var rows []string
	for l := range strings.Lines(lossSection(t, summary)) {
		if strings.HasPrefix(l, "| ") && !strings.HasPrefix(l, "| Case") {
			rows = append(rows, strings.TrimSpace(l))
		}
	}
	want := []string{
		"| rank, 10 members, 512 shards | keys of the fullest member over the mean | 1.45 | 1.35 (hashring) | +7.4% |",
		"| balanced, 10 members, 512 shards, leave | keys moved by one change | 64.20 | 51.20 (hashring) | +25.4% |",
		"| balanced, 10 members, 512 shards, leave | excess moves by one change | 13.00 | 0.00 (hashring) | from 0 |",
		"| balanced, 10 members | moves under churn | 907 | 810 (hashring) | +12.0% |",
		"| balanced, 10 members | excess moves under churn | 89 | 0 (hashring) | from 0 |",
	}
	if !slices.Equal(rows, want) {
		t.Errorf("the losses are\n%s\nwant\n%s", strings.Join(rows, "\n"), strings.Join(want, "\n"))
	}

	delete(files, "churn.csv")
	dir := writeSet(t, name, files)
	if code, stderr, _ := runReport(t, dir); code != 1 || stderr != "benchreport: "+dir+": missing churn.csv\n" {
		t.Errorf("a set without churn.csv exits %d with %q", code, stderr)
	}
	files["churn.csv"] = "placement,members,moves\nrank,1,2\n"
	dir = writeSet(t, name, files)
	if code, stderr, _ := runReport(t, dir); code != 1 || stderr != "benchreport: "+filepath.Join(dir, "churn.csv")+": no column minimal\n" {
		t.Errorf("a set with a column missing exits %d with %q", code, stderr)
	}
	if _, err := os.Stat(filepath.Join(dir, "summary.md")); err == nil {
		t.Error("a refused set got a summary.md")
	}
}
