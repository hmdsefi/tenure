// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package e3

import (
	"encoding/json"
	"testing"
	"time"
)

// agree returns the tables of pods a and b, with shard 0 on a and shard 1 on b.
func agree() []PodTable {
	return []PodTable{
		{Pod: "a", Rows: []Row{{"owned", "a/1", 5, "a"}, {"idle", "b/1", 6, "b"}}},
		{Pod: "b", Rows: []Row{{"idle", "a/1", 5, "a"}, {"owned", "b/1", 6, "b"}}},
	}
}

// TestConverged checks each condition of convergence on its own.
func TestConverged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(p []PodTable) []PodTable
		want   bool
	}{
		{"agreement", func(p []PodTable) []PodTable { return p }, true},
		{"no pod", func([]PodTable) []PodTable { return nil }, false},
		{"a shard without an owner", func(p []PodTable) []PodTable { p[1].Rows[1].State = "acquiring"; return p }, false},
		{"a shard with two owners", func(p []PodTable) []PodTable { p[1].Rows[0].State = "owned"; return p }, false},
		{"a degraded owner", func(p []PodTable) []PodTable { p[0].Rows[0].State = "degraded"; return p }, false},
		{"another holder", func(p []PodTable) []PodTable { p[1].Rows[0].Holder = "a/0"; return p }, false},
		{"another term", func(p []PodTable) []PodTable { p[1].Rows[0].Term = 4; return p }, false},
		{"a pod that does not know the record", func(p []PodTable) []PodTable { p[1].Rows[0].Holder, p[1].Rows[0].Term = "", 0; return p }, true},
		{"a released record", func(p []PodTable) []PodTable { p[1].Rows[0].Holder = ""; return p }, false},
		{"no record but another route", func(p []PodTable) []PodTable { p[1].Rows[0] = Row{"idle", "", 0, "b"}; return p }, false},
		{"another route", func(p []PodTable) []PodTable { p[1].Rows[0].Route = "b"; return p }, false},
		{"the owner routes elsewhere", func(p []PodTable) []PodTable { p[0].Rows[0].Route = "b"; return p }, false},
		{"a pod that does not answer", func(p []PodTable) []PodTable { return append(p, PodTable{Pod: "c"}) }, false},
		{"a leaving pod that does not answer", func(p []PodTable) []PodTable { return append(p, PodTable{Pod: "c", Leaving: true}) }, true},
		{"a leaving pod with an old table", func(p []PodTable) []PodTable {
			return append(p, PodTable{Pod: "c", Leaving: true, Rows: []Row{{"idle", "c/1", 4, "c"}, {"idle", "", 0, ""}}})
		}, true},
		{"a leaving pod that still owns a shard", func(p []PodTable) []PodTable {
			return append(p, PodTable{Pod: "c", Leaving: true, Rows: []Row{{"owned", "c/1", 4, "c"}, {"idle", "", 0, ""}}})
		}, false},
		{"only leaving pods", func(p []PodTable) []PodTable { p[0].Leaving, p[1].Leaving = true, true; return p }, false},
		{"too few rows", func(p []PodTable) []PodTable { p[0].Rows = p[0].Rows[:1]; return p }, false},
	} {
		if got := Converged(tc.change(agree()), 2); got != tc.want {
			t.Errorf("%s: Converged = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestDuration checks that durations go through JSON as text.
func TestDuration(t *testing.T) {
	b, err := json.Marshal(Clock{Node: "n", When: "end", Offset: Duration(-1500 * time.Microsecond), RTT: Duration(time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"node":"n","when":"end","offset":"-1.5ms","rtt":"1ms"}`; string(b) != want {
		t.Errorf("a clock is %s, want %s", b, want)
	}
	var c Clock
	if err := json.Unmarshal(b, &c); err != nil || c.Offset != Duration(-1500*time.Microsecond) {
		t.Errorf("the offset read back is %v, %v", time.Duration(c.Offset), err)
	}
	if err := json.Unmarshal([]byte(`{"offset":"fast"}`), &c); err == nil {
		t.Error("a duration that is none is read without an error")
	}
}

// TestRestartedCounts checks that a pod with the name of an earlier one, as a StatefulSet's are,
// counts its own writes: the counts start again at 0.
func TestRestartedCounts(t *testing.T) {
	const s = int64(time.Second)
	d := &Data{Run: Run{Trigger: 100 * s, End: 160 * s, RetryPeriod: Duration(2 * time.Second)}}
	for _, c := range [][2]int64{{90, 40}, {100, 45}, {108, 50}, {112, 0}, {122, 7}, {132, 12}, {160, 26}} {
		d.Writes = append(d.Writes, Write{UnixNano: c[0] * s, Pod: "b-0", Method: "PUT", Path: "/x", Count: c[1]})
	}
	got, err := d.CountWrites()
	if err != nil {
		t.Fatal(err)
	}
	// The old pod: 8 s and 5 writes. The new one: 48 s and 26 writes.
	if got.Measured != 31 || got.MemberTime != 56*time.Second {
		t.Errorf("CountWrites = %+v, want 31 writes over 56 s", got)
	}
	d.APIServer = []APICount{{0, "idle", "start", 5}, {s, "idle", "end", 5}, {100 * s, "run", "start", 5}, {160 * s, "run", "end", 45}}
	if server, pods, err := d.CrossCheck(); err != nil || server != 40 || pods != 31 {
		t.Errorf("CrossCheck = %g, %g, %v, want 40 and 31", server, pods, err)
	}
}

// TestCrossCheckHandover checks the pods' side of the cross-check for a pod that renews every 2 s
// and hands over 21 shards right after the window begins: all 21 writes belong to the window.
func TestCrossCheckHandover(t *testing.T) {
	const s = int64(time.Second)
	d := &Data{Run: Run{RetryPeriod: Duration(2 * time.Second)}, APIServer: []APICount{{0, "idle", "start", 5}, {s, "idle", "end", 5}, {100 * s, "run", "start", 5}, {160 * s, "run", "end", 45}}}
	for _, c := range [][2]int64{{84, 40}, {94, 45}, {102, 70}} {
		d.Writes = append(d.Writes, Write{UnixNano: c[0] * s, Pod: "a", Method: "PUT", Path: "/x", Count: c[1]})
	}
	// At 100 s the pod has written 45 and 3 renewals; it ends at 70.
	if _, pods, err := d.CrossCheck(); err != nil || pods != 22 {
		t.Errorf("the pods' count is %g, %v, want 22", pods, err)
	}
}

// TestPartialCounts checks the writes of pods that start and end during the run: each counts
// from its first count to its last, and one that ended before the trigger not at all.
func TestPartialCounts(t *testing.T) {
	const s = int64(time.Second)
	w := func(at int64, pod string, n int64) Write {
		return Write{UnixNano: at * s, Pod: pod, Method: "PUT", Path: "/x", Count: n}
	}
	d := &Data{Run: Run{Trigger: 100 * s, End: 160 * s, RetryPeriod: Duration(2 * time.Second)}, Writes: []Write{
		w(80, "gone", 0), w(95, "gone", 50),
		w(85, "old", 10), w(95, "old", 15), w(105, "old", 20), w(112, "old", 30),
		{UnixNano: 110 * s, Pod: "new", Method: "GET"}, w(120, "new", 6), w(165, "new", 28), w(175, "new", 99),
	}}
	got, err := d.CountWrites()
	if err != nil {
		t.Fatal(err)
	}
	// old: 95 to 112 s, 15 writes; new: 110 to 165 s, 28 writes; 72 s in all.
	if got.Measured != 43 || got.MemberTime != 72*time.Second || got.Expected != 36 {
		t.Errorf("CountWrites = %+v, want 43 writes over 72 s and 36 expected", got)
	}
	if n := got.PerMember(2 * time.Second); n < 1.194 || n > 1.195 {
		t.Errorf("%g writes per member per RetryPeriod, want 43/36", n)
	}
}
