// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/hmdsefi/tenure/bench"
	"github.com/hmdsefi/tenure/core"
)

var csvNames = []string{"balance.csv", "moves.csv", "churn.csv"}

// outputs runs the command twice, built without the race detector, and returns the files each
// run wrote. The tests share the two runs, which take most of their time.
var outputs = sync.OnceValues(func() ([2]map[string][]byte, error) {
	var runs [2]map[string][]byte
	dir, err := os.MkdirTemp("", "placement")
	if err != nil {
		return runs, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	bin := filepath.Join(dir, "placement.exe")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil { //nolint:gosec // G204: the go command with fixed arguments.
		return runs, fmt.Errorf("go build: %w\n%s", err, out)
	}
	for i := range runs {
		// The directory does not exist yet, and the second run has another degree of parallelism.
		out := filepath.Join(dir, "new", strconv.Itoa(i))
		cmd := exec.Command(bin, "-out", out) //nolint:gosec // G204: the binary built above
		cmd.Env = append(os.Environ(), "GOMAXPROCS="+strconv.Itoa(max(2, runtime.NumCPU()-i)))
		if text, err := cmd.CombinedOutput(); err != nil {
			return runs, fmt.Errorf("placement -out: %w\n%s", err, text)
		}
		runs[i] = make(map[string][]byte)
		for _, name := range csvNames {
			data, err := os.ReadFile(filepath.Join(out, name)) //nolint:gosec // G304: a file this test wrote
			if err != nil {
				return runs, err
			}
			runs[i][name] = data
		}
	}
	return runs, nil
})

// table returns the rows of a file of the first run as maps from column to value, after checking
// its header.
func table(t *testing.T, name string, header string) []map[string]string {
	t.Helper()
	if _, err := exec.LookPath("go"); err != nil {
		t.Skipf("no go command: %v", err)
	}
	runs, err := outputs()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := csv.NewReader(bytes.NewReader(runs[0][name])).ReadAll()
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if got := strings.Join(rows[0], ","); got != header {
		t.Fatalf("%s has the header %s, want %s", name, got, header)
	}
	var recs []map[string]string
	for _, r := range rows[1:] {
		rec := make(map[string]string)
		for i, c := range rows[0] {
			rec[c] = r[i]
		}
		recs = append(recs, rec)
	}
	return recs
}

func atoi(t *testing.T, s string) int {
	t.Helper()
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// cases are the placement, member count, input and key count of balance.csv's rows, in order.
func cases() []string {
	var want []string
	for _, p := range []string{"balanced", "hashring", "rank", "ringcompat"} {
		inputs := []string{"corpus,65536", "shards,512", "shards,4096"}
		if p == "balanced" {
			inputs = []string{"shards,64", "shards,512", "shards,1024", "shards,4096"}
		}
		for _, m := range []int{3, 10, 50, 200} {
			for _, in := range inputs {
				want = append(want, fmt.Sprintf("%s,%d,%s", p, m, in))
			}
		}
	}
	return want
}

func caseOf(r map[string]string) string {
	return r["placement"] + "," + r["members"] + "," + r["input"] + "," + r["keys"]
}

// TestPlacementDeterministic checks that two runs write the same bytes, and balance.csv: one row
// per case, statistics that follow from the counts, and for balanced counts that differ by at
// most one (AT-BEN-05).
func TestPlacementDeterministic(t *testing.T) {
	recs := table(t, "balance.csv", "placement,members,input,keys,min,max,mean,stddev,max_over_mean,counts")
	runs, _ := outputs()
	for _, name := range csvNames {
		if !bytes.Equal(runs[0][name], runs[1][name]) {
			t.Errorf("two runs wrote different %s files", name)
		}
	}
	var got []string
	for _, r := range recs {
		got = append(got, caseOf(r))
		lo, hi, sum := atoi(t, r["min"]), atoi(t, r["max"]), 0
		var counts []int
		for f := range strings.FieldsSeq(r["counts"]) {
			counts = append(counts, atoi(t, f))
			sum += counts[len(counts)-1]
		}
		m, keys := atoi(t, r["members"]), atoi(t, r["keys"])
		if len(counts) != m || sum != keys || slices.Min(counts) != lo || slices.Max(counts) != hi {
			t.Errorf("%s: %d counts that sum to %d with min %d and max %d do not match the row", caseOf(r), len(counts), sum, slices.Min(counts), slices.Max(counts))
		}
		mean := float64(keys) / float64(m)
		if r["mean"] != fmt.Sprintf("%.2f", mean) || r["max_over_mean"] != fmt.Sprintf("%.2f", float64(hi)/mean) {
			t.Errorf("%s: mean %s and max_over_mean %s", caseOf(r), r["mean"], r["max_over_mean"])
		}
		if r["placement"] == "balanced" && hi-lo > 1 {
			t.Errorf("%s: counts from %d to %d", caseOf(r), lo, hi)
		}
	}
	if want := cases(); !slices.Equal(got, want) {
		t.Errorf("balance.csv has the cases\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestSpread checks the statistics on counts worked out by hand.
func TestSpread(t *testing.T) {
	if got, want := strings.Join(spread([]int{2, 4, 4, 4, 5, 5, 7, 9}), "|"), "2|9|5.00|2.00|1.80|2 4 4 4 5 5 7 9"; got != want {
		t.Errorf("spread = %s, want %s", got, want)
	}
}

// TestMoves checks moves.csv: a join and a leave row per case and a slot-replace row for
// balanced, in which no shard moves; the same rows for ringcompat as for hashring; and no excess
// move in any placement but balanced (AT-BEN-06).
func TestMoves(t *testing.T) {
	recs := table(t, "moves.csv", "placement,members,input,keys,change,events,moves_mean,moves_max,minimal_mean,excess_mean,excess_max")
	var got, want []string
	for _, c := range cases() {
		want = append(want, c+",join", c+",leave")
		if strings.HasPrefix(c, "balanced,") {
			want = append(want, c+",slot-replace")
		}
	}
	rest := make(map[string][]string) // placement → rows without it
	balancedExcess := false
	for _, r := range recs {
		got = append(got, caseOf(r)+","+r["change"])
		var row []string
		for _, c := range movesHeader[1:] {
			row = append(row, r[c])
		}
		rest[r["placement"]] = append(rest[r["placement"]], strings.Join(row, ","))
		if r["events"] != r["members"] {
			t.Errorf("%s,%s: %s events, want one per member", caseOf(r), r["change"], r["events"])
		}
		switch r["change"] {
		case "slot-replace":
			if r["moves_mean"] != "0.00" || r["moves_max"] != "0" {
				t.Errorf("%s: replacing the member of a slot moves shards: mean %s, max %s", caseOf(r), r["moves_mean"], r["moves_max"])
			}
		case "leave":
			// The members' keys sum to all keys, so the mean over every member's leave is the mean count.
			mean := fmt.Sprintf("%.2f", float64(atoi(t, r["keys"]))/float64(atoi(t, r["members"])))
			if r["minimal_mean"] != mean {
				t.Errorf("%s: a leave moves at least %s keys in the mean, want %s", caseOf(r), r["minimal_mean"], mean)
			}
		}
		if r["placement"] == "balanced" {
			balancedExcess = balancedExcess || r["excess_max"] != "0"
		} else if r["excess_max"] != "0" || r["excess_mean"] != "0.00" || r["moves_mean"] != r["minimal_mean"] {
			t.Errorf("%s,%s: excess moves: mean %s, max %s", caseOf(r), r["change"], r["excess_mean"], r["excess_max"])
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("moves.csv has the rows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if !slices.Equal(rest["hashring"], rest["ringcompat"]) {
		t.Error("the hashring and ringcompat rows differ")
	}
	if !balancedExcess {
		t.Error("balanced shows no excess move anywhere, though keeping the counts level needs some")
	}
}

// TestMoved checks the count of moves and minimal moves on an assignment worked out by hand.
func TestMoved(t *testing.T) {
	before := []int{0, 0, 1, 1, 2, 2}
	after := []int{0, 1, 0, 1, 0, 1} // member 2 left; keys 1 and 2 moved between 0 and 1 as well
	if moves, minimal := moved(before, after, 2); moves != 4 || minimal != 2 {
		t.Errorf("the leave of member 2: %d moves, %d minimal, want 4 and 2", moves, minimal)
	}
	if moves, minimal := moved(after, before, 2); moves != 4 || minimal != 2 {
		t.Errorf("the join of member 2: %d moves, %d minimal, want 4 and 2", moves, minimal)
	}
}

// TestChurn checks churn.csv: 100 steps per placement and member count, the same member changes
// for every placement, member counts that follow from the changes, and never fewer moves than the
// minimum (AT-BEN-07).
func TestChurn(t *testing.T) {
	recs := table(t, "churn.csv", "placement,members,step,change,member,live,moves,minimal")
	sequences := make(map[string][]string)
	live := make(map[string]int)
	for _, r := range recs {
		g := r["placement"] + "," + r["members"]
		if _, ok := live[g]; !ok {
			live[g] = atoi(t, r["members"])
		}
		if r["change"] == "join" {
			live[g]++
		} else {
			live[g]--
		}
		sequences[g] = append(sequences[g], strings.Join([]string{r["step"], r["change"], r["member"], r["live"]}, ","))
		if n := len(sequences[g]); r["step"] != strconv.Itoa(n) || r["live"] != strconv.Itoa(live[g]) {
			t.Fatalf("%s: row %d has step %s and %s live members, want %d and %d", g, n, r["step"], r["live"], n, live[g])
		}
		if moves, minimal := atoi(t, r["moves"]), atoi(t, r["minimal"]); moves < minimal || minimal == 0 {
			t.Errorf("%s step %s: %d moves, at least %d needed", g, r["step"], moves, minimal)
		}
	}
	if len(sequences) != 8 {
		t.Errorf("churn.csv has %d sequences, want 4 placements with 10 and 50 members", len(sequences))
	}
	for _, m := range []string{"10", "50"} {
		for _, p := range []string{"balanced", "hashring", "rank", "ringcompat"} {
			s := sequences[p+","+m]
			if len(s) != 100 {
				t.Errorf("%s with %s members has %d steps, want 100", p, m, len(s))
			}
			if !slices.Equal(s, sequences["hashring,"+m]) {
				t.Errorf("%s with %s members has other member changes than hashring", p, m)
			}
		}
	}
}

// TestChurnSequenceBounds checks that a long random walk stays between half and twice its size
// and never brings a member back.
func TestChurnSequenceBounds(t *testing.T) {
	for _, m := range churnMembers {
		gone := make(map[int]bool)
		for i, s := range churnSequence(m) {
			if n := len(s.live); n < m/2 || n > 2*m {
				t.Errorf("M=%d step %d: %d members", m, i+1, n)
			}
			if !slices.IsSorted(s.live) || s.join != slices.Contains(s.live, s.member) || s.join && gone[s.member] {
				t.Errorf("M=%d step %d: join %v of member %d with members %v", m, i+1, s.join, s.member, s.live)
			}
			if !s.join {
				gone[s.member] = true
			}
		}
	}
}

// TestRankIsCoreRank checks that the rank placement, which ranks from a table of scores, places
// as core.Rank does, over random member lists.
func TestRankIsCoreRank(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // G404: a test's seeded sequence.
	pool := bench.Members(40)
	in := input{name: "corpus", keys: bench.KeyCorpus()[:500]}
	assign := bindRank(in, pool)
	for range 20 {
		live := upTo(len(pool))
		live = slices.DeleteFunc(live, func(int) bool { return rng.IntN(2) == 0 })
		if len(live) == 0 {
			continue
		}
		ms := make([]core.Member, len(live))
		for i, m := range live {
			ms[i] = pool[m]
		}
		for k, owner := range assign(live) {
			if want := core.Rank("history", in.keys[k], ms, 1)[0].ID; pool[owner].ID != want {
				t.Fatalf("members %v: key %q on %s, core.Rank says %s", live, in.keys[k], pool[owner].ID, want)
			}
		}
	}
}

// TestBalancedIsCoreBalanced checks that the balanced placement puts each shard on the member
// core.Balanced names, for a member list with gaps.
func TestBalancedIsCoreBalanced(t *testing.T) {
	pool := bench.Members(12)
	live := []int{0, 2, 3, 7, 11}
	ids := make([]string, len(live))
	for i, m := range live {
		ids[i] = pool[m].ID
	}
	want := core.Balanced("history", 512, ids)
	for shard, owner := range bindBalanced(shardInput(512), pool)(live) {
		if pool[owner].ID != ids[want[shard]] {
			t.Fatalf("shard %d is on %s, core.Balanced says %s", shard, pool[owner].ID, ids[want[shard]])
		}
	}
}

// TestOutNotWritable checks the exit status and message when -out cannot be written to, and the
// usage errors.
func TestOutNotWritable(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	blocked := t.TempDir()
	if err := os.Mkdir(filepath.Join(blocked, "churn.csv"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{filepath.Join(file, "out"), blocked} {
		var stderr strings.Builder
		if code := run([]string{"-out", dir}, &stderr); code != 1 {
			t.Errorf("-out %s exits %d, want 1", dir, code)
		}
		err := write(dir)
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) {
			t.Fatalf("write(%s) = %v, want the system's error", dir, err)
		}
		if got, want := stderr.String(), "placement: "+err.Error()+"\n"; got != want {
			t.Errorf("-out %s prints %q, want %q", dir, got, want)
		}
	}
	for _, args := range [][]string{nil, {"-out", "x", "y"}, {"-bad"}} {
		var stderr strings.Builder
		if code := run(args, &stderr); code != 2 || stderr.Len() == 0 {
			t.Errorf("run(%q) exits %d and prints %q, want 2 and the usage", args, code, stderr.String())
		}
	}
}
