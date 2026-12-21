// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// An environment is the content of env.json: how a result set was measured.
type environment map[string]json.RawMessage

// The keys every env.json has, then those each kind of result set adds. commands lists the
// commands that produced the raw outputs.
var (
	commonKeys = []string{
		"tenure_commit", "go_version", "os", "arch", "cpu_model", "cpu_count", "memory", "governor", "commands",
	}
	clusterKeys = []string{
		"kubernetes_version", "cluster", "nodes", "cni", "clock_offset_method", "clock_offsets",
	}
	kindKeys = map[string][]string{
		"e1": {"ringpop_go", "go_farm"},
		"e2": {"ringpop_go", "go_farm"},
		"e3": append(slices.Clone(clusterKeys), "probe_interval"),
		"e4": append(slices.Clone(clusterKeys),
			"temporal_base_commit", "temporal_fork_commit", "temporal_go_version", "omes_version", "load_rate"),
	}
)

// trialKey is the key that marks a set as a trial: its value says why the numbers are not
// published results, and the summary opens with it.
const trialKey = "trial"

// missing returns the first key a result set of the given kind must have and e lacks, or "". A
// key whose value is null or empty is missing.
func (e environment) missing(kind string) string {
	for _, key := range slices.Concat(commonKeys, kindKeys[kind]) {
		switch string(bytes.TrimSpace(e[key])) {
		case "", "null", `""`, "[]", "{}":
			return key
		}
	}
	return ""
}

// text returns the value of key: a string as it is, anything else as JSON.
func (e environment) text(key string) string {
	var s string
	if json.Unmarshal(e[key], &s) == nil {
		return s
	}
	var b bytes.Buffer
	if json.Compact(&b, e[key]) != nil {
		return ""
	}
	return b.String()
}

// commands returns the commands of e.
func (e environment) commands() []string {
	var list []string
	if json.Unmarshal(e["commands"], &list) != nil {
		return []string{e.text("commands")}
	}
	return list
}

// method returns the lines of the Method section that come from env.json: every key but the
// commands in a table, the required ones first, and the commands as they were run.
func (e environment) method(kind string) []string {
	required := slices.Concat(commonKeys, kindKeys[kind])
	lines := []string{"| Environment | |", "|---|---|"}
	add := func(key string) {
		if key != "commands" && key != trialKey {
			lines = append(lines, fmt.Sprintf("| `%s` | %s |", key, cell(e.text(key))))
		}
	}
	for _, key := range required {
		add(key)
	}
	for _, key := range slices.Sorted(maps.Keys(e)) {
		if !slices.Contains(required, key) {
			add(key)
		}
	}
	lines = append(lines, "", "Commands:", "", "```shell")
	lines = append(lines, e.commands()...)
	return append(lines, "```")
}

// cell makes s fit in one cell of a Markdown table.
func cell(s string) string {
	return strings.NewReplacer("|", `\|`, "\n", " ").Replace(s)
}
