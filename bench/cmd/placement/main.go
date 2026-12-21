// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command placement computes how evenly and how stably tenure's placements spread shards and
// keys, next to Temporal's hash ring, and writes the statistics as CSV files. Its output depends
// on nothing but the code: every run writes the same bytes.
//
// Usage:
//
//	go run ./cmd/placement -out <dir>
//
// It places with four placements: balanced (core.Balanced, shards only), rank (core.Rank),
// ringcompat (core/ringcompat) and hashring (Ringpop's ring as Temporal builds it), the rings with
// 100 replica points per member. The members, the shard keys and the key corpus are those of
// package bench. It writes three files to dir, which it creates if needed; each starts with a
// header line, its rows are sorted by the columns that name a case, and means, deviations and
// ratios have two decimals.
//
// balance.csv has one row per placement, member count and input: the smallest, largest and mean
// number of keys per member, the population standard deviation, the largest count over the mean,
// and the counts themselves in member order.
//
// moves.csv has a row for joins and a row for leaves per placement, member count and input: M
// events, each applied on its own to members 0 … M-1. A join adds member M+i, a leave removes
// member i. A key moves when its member changes. The minimal moves of a join are the keys the new
// member gets, and of a leave the keys the leaving member had: no placement can move fewer. The
// rest are excess moves, between members that were there all along. A slot-replace row, for
// balanced alone, places shards on M slots and replaces the member of each slot in turn: the
// shards keep their slots, so none moves, and only the shards of the replaced member change their
// process.
//
// churn.csv has one row per placement, member count and step for a sequence of 100 random joins
// and leaves, the same sequence for every placement, over 4096 shards.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run runs the command with args and returns its exit status.
func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("placement", flag.ContinueOnError)
	fs.SetOutput(stderr)
	out := fs.String("out", "", "directory to write balance.csv, moves.csv and churn.csv to")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *out == "" || fs.NArg() > 0 {
		_, _ = fmt.Fprintln(stderr, "usage: placement -out <dir>")
		return 2
	}
	if err := write(*out); err != nil {
		_, _ = fmt.Fprintf(stderr, "placement: %v\n", err)
		return 1
	}
	return 0
}

// write computes the statistics and writes the three files to dir. It creates the files first,
// so that a directory it cannot write to fails before the computation.
func write(dir string) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tables := []struct {
		name string
		rows func() [][]string
	}{
		{"balance.csv", func() [][]string { return balanceRows(memberCounts) }},
		{"moves.csv", func() [][]string { return movesRows(memberCounts) }},
		{"churn.csv", churnRows},
	}
	files := make([]*os.File, len(tables))
	for i, t := range tables {
		f, err := os.Create(filepath.Join(dir, t.name)) //nolint:gosec // G304: the directory the user names
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		files[i] = f
	}
	for i, t := range tables {
		if err := errors.Join(writeCSV(files[i], t.rows()), files[i].Close()); err != nil {
			return err
		}
	}
	return nil
}
