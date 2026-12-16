// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// e2Placements are tenure's placements, in the order of the tables' columns after hashring.
var e2Placements = []string{"ringcompat", "rank", "balanced"}

// e2Ring is the placement tenure's are compared with.
const e2Ring = "hashring"

// An e2Case is what a row of an E2 table is about, such as 10 members and 4096 shards.
type e2Case struct {
	members, keys int
	input         string // "shards", "corpus" or "" for churn
	change        string // "join" or "leave" in moves.csv
}

func (c e2Case) String() string {
	s := fmt.Sprintf("%d members", c.members)
	switch c.input {
	case "shards":
		s += fmt.Sprintf(", %d shards", c.keys)
	case "corpus":
		s += fmt.Sprintf(", %d keys", c.keys)
	}
	if c.change != "" {
		s += ", " + c.change
	}
	return s
}

// An e2Table holds the values of one measure: case, then placement.
type e2Table struct {
	cases  []e2Case // in the order of the file
	values map[e2Case]map[string]float64
	text   map[e2Case]map[string]string // the values as the file has them
}

func (t *e2Table) add(c e2Case, placement string, v float64, text string) {
	if t.values == nil {
		t.values, t.text = make(map[e2Case]map[string]float64), make(map[e2Case]map[string]string)
	}
	if t.values[c] == nil {
		t.cases = append(t.cases, c)
		t.values[c], t.text[c] = make(map[string]float64), make(map[string]string)
	}
	t.values[c][placement], t.text[c][placement] = v, text
}

// readE2 calls row for every row of a CSV file of set, as a map from column to value.
func readE2(set *resultSet, file string, columns []string, row func(r map[string]string) error) error {
	path := filepath.Join(set.dir, file)
	f, err := os.Open(path) //nolint:gosec // G304: a file of the result set the user names
	if err != nil {
		return missingFile(err, set.dir, file)
	}
	defer func() { _ = f.Close() }()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if len(rows) < 2 {
		return fmt.Errorf("%s: no rows", path)
	}
	for _, c := range columns {
		if !slices.Contains(rows[0], c) {
			return fmt.Errorf("%s: no column %s", path, c)
		}
	}
	for i, fields := range rows[1:] {
		r := make(map[string]string)
		for j, c := range rows[0] {
			r[c] = fields[j]
		}
		if err := row(r); err != nil {
			return fmt.Errorf("%s: line %d: %w", path, i+2, err)
		}
	}
	return nil
}

// summarizeE2 puts tenure's placements next to Ringpop's hashring.
func summarizeE2(set *resultSet) (*summary, error) {
	var ratio, stddev, moves, excess, churn, churnExcess e2Table
	var slotReplace [][]string
	caseOf := func(r map[string]string) (e2Case, error) {
		m, err := strconv.Atoi(r["members"])
		if err != nil {
			return e2Case{}, err
		}
		c := e2Case{members: m, input: r["input"], change: r["change"]}
		if r["keys"] != "" {
			c.keys, err = strconv.Atoi(r["keys"])
		}
		return c, err
	}
	add := func(t *e2Table, c e2Case, r map[string]string, column string) error {
		v, err := strconv.ParseFloat(r[column], 64)
		t.add(c, r["placement"], v, r[column])
		return err
	}
	err := readE2(set, "balance.csv", []string{"placement", "members", "input", "keys", "stddev", "max_over_mean"}, func(r map[string]string) error {
		c, err := caseOf(r)
		if err == nil {
			err = add(&ratio, c, r, "max_over_mean")
		}
		if err == nil {
			err = add(&stddev, c, r, "stddev")
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	err = readE2(set, "moves.csv", []string{"placement", "members", "input", "keys", "change", "moves_mean", "moves_max", "excess_mean"}, func(r map[string]string) error {
		c, err := caseOf(r)
		if err != nil {
			return err
		}
		if c.change == "slot-replace" {
			c.change = ""
			slotReplace = append(slotReplace, []string{c.String(), r["moves_mean"], r["moves_max"]})
			return nil
		}
		if err := add(&moves, c, r, "moves_mean"); err != nil {
			return err
		}
		return add(&excess, c, r, "excess_mean")
	})
	if err != nil {
		return nil, err
	}
	sums := make(map[e2Case]map[string][2]int)
	steps := make(map[e2Case]int)
	err = readE2(set, "churn.csv", []string{"placement", "members", "moves", "minimal"}, func(r map[string]string) error {
		m, err := strconv.Atoi(r["members"])
		if err != nil {
			return err
		}
		moved, err := strconv.Atoi(r["moves"])
		if err != nil {
			return err
		}
		minimal, err := strconv.Atoi(r["minimal"])
		if err != nil {
			return err
		}
		c := e2Case{members: m}
		if sums[c] == nil {
			sums[c] = make(map[string][2]int)
			churn.cases = append(churn.cases, c)
		}
		s := sums[c][r["placement"]]
		sums[c][r["placement"]] = [2]int{s[0] + moved, s[1] + moved - minimal}
		if r["placement"] == e2Ring {
			steps[c]++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	order := churn.cases
	churn.cases = nil
	for _, c := range order {
		for _, p := range append([]string{e2Ring}, e2Placements...) {
			if s, ok := sums[c][p]; ok {
				churn.add(c, p, float64(s[0]), strconv.Itoa(s[0]))
				churnExcess.add(c, p, float64(s[1]), strconv.Itoa(s[1]))
			}
		}
	}

	s := &summary{method: []string{
		"The statistics are computed, not measured: they depend only on the code of the commit below. " +
			"hashring is Ringpop's hash ring as Temporal builds it, with 100 replica points per member; ringcompat is tenure's port of it. " +
			"rank is rendezvous hashing, which tenure's Resolver uses, and balanced is how tenure assigns the shards of a space. " +
			"Every placement gets the same members and the same keys, and a row compares placements on equal inputs; balanced places only shards. " +
			"There is no chance involved, so every difference counts.",
	}}
	s.addE2(&ratio, "Balance: the fullest member", "The keys of the member with the most keys, relative to the mean. 1.00 is perfect.", "keys of the fullest member over the mean")
	s.addE2(&stddev, "Balance: spread", "The standard deviation of the number of keys per member.", "standard deviation of the keys per member")
	s.addE2(&moves, "Moves when one member joins or leaves", "The mean number of keys that change their member.", "keys moved by one change")
	s.addE2(&excess, "Excess moves", "The mean number of keys that move between members that were there before and after the change. A placement that moves only what it must has none.", "excess moves by one change")
	for _, t := range []struct {
		table                 *e2Table
		title, intro, measure string
	}{
		{&churn, "Moves under churn", "The moves of 4096 shards summed over a sequence of random joins and leaves.", "moves under churn"},
		{&churnExcess, "Excess moves under churn", "", "excess moves under churn"},
	} {
		s.addE2(t.table, t.title, t.intro, t.measure)
	}
	if len(slotReplace) > 0 {
		s.sections = append(s.sections, section{
			title: "Replacing the member of a slot",
			intro: "With slots, balanced places shards on slots, so a new pod that takes over the slot of an old one gets exactly its shards. " +
				"The table counts shards that change their slot. The shards of the replaced pod still change their process once.",
			head: []string{"Case", "mean moves", "largest"}, rows: slotReplace,
		})
	}
	return s, nil
}

// addE2 adds the table of one measure, of which smaller values are better, and a loss for every
// case in which a placement of tenure has a larger value than hashring.
func (s *summary) addE2(t *e2Table, title, intro, measure string) {
	sec := section{title: title, intro: intro, head: append([]string{"Case", e2Ring}, e2Placements...)}
	for _, c := range t.cases {
		cell := func(p string) string {
			if text, ok := t.text[c][p]; ok {
				return text
			}
			return "–"
		}
		row := []string{c.String(), cell(e2Ring)}
		ring, compared := t.values[c][e2Ring]
		for _, p := range e2Placements {
			row = append(row, cell(p))
			if v, ok := t.values[c][p]; ok && compared && v > ring {
				s.losses = append(s.losses, loss{
					what: p + ", " + c.String(), measure: measure,
					tenure: t.text[c][p], other: t.text[c][e2Ring] + " (" + e2Ring + ")",
					by: relative(ring, v),
				})
			}
		}
		sec.rows = append(sec.rows, row)
	}
	s.sections = append(s.sections, sec)
}

// relative returns how much larger or smaller v is than base.
func relative(base, v float64) string {
	if base == 0 {
		return "from 0"
	}
	return strings.Replace(fmt.Sprintf("%+.1f%%", (v/base-1)*100), "-0.0%", "+0.0%", 1)
}
