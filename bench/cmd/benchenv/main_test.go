// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestBenchenv runs the command, built as a user runs it, twice on one directory: the first run
// creates env.json with the machine's keys, the commands and the keys set; the second keeps what
// it does not set.
func TestBenchenv(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("no go command: %v", err)
	}
	dir := filepath.Join(t.TempDir(), "new", "2026-12-01-e3-x")
	runs := [][]string{
		{"-command", "go test -bench . && true", "-command", "second", "-set", "cluster=three nodes", "-set", `nodes=["a","b"]`, dir},
		{"-set", "cluster=four nodes", dir},
	}
	for _, args := range runs {
		if out, err := exec.Command(gobin, append([]string{"run", "."}, args...)...).CombinedOutput(); err != nil { //nolint:gosec // G204: the go command with this test's arguments.
			t.Fatalf("benchenv %q: %v\n%s", args, err, out)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "env.json")) //nolint:gosec // G304: a file this test wrote
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		Commands []string `json:"commands"`
		Nodes    []string `json:"nodes"`
		CPUCount int      `json:"cpu_count"`
	}
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatal(err)
	}
	if len(env.Commands) != 2 || env.Commands[0] != "go test -bench . && true" || env.Commands[1] != "second" {
		t.Errorf("commands are %q", env.Commands)
	}
	if len(env.Nodes) != 2 || env.CPUCount != runtime.NumCPU() {
		t.Errorf("nodes are %q and cpu_count is %d", env.Nodes, env.CPUCount)
	}
	for _, want := range []string{
		`"cluster": "four nodes"`, `"ringpop_go": "v0.1.1"`, `"go_farm": "v0.0.0-20240924180020-3414d57e47da"`,
		`"os": "` + runtime.GOOS + `"`, `"arch": "` + runtime.GOARCH + `"`, `"go_version": "go`, `"governor": "`,
		`"memory": "`, `"cpu_model": "`, `"kernel": "`, `-bench . && true`,
	} {
		if !strings.Contains(string(data), want) {
			t.Errorf("env.json lacks %s:\n%s", want, data)
		}
	}
}

// TestMachineFiles checks what benchenv reads from Linux's descriptions of the machine.
func TestMachineFiles(t *testing.T) {
	const cpuinfo = "processor\t: 0\nvendor_id\t: GenuineIntel\nmodel name\t: Intel(R) Xeon(R) Gold 6338\ncpu MHz\t\t: 2000\n\nprocessor\t: 1\nmodel name\t: other\n"
	const lscpu = "Architecture:  aarch64\nModel name:            Neoverse-N1\n"
	if got := cpuModel(cpuinfo, lscpu); got != "Intel(R) Xeon(R) Gold 6338" {
		t.Errorf("the model from cpuinfo is %q", got)
	}
	if got := cpuModel("processor\t: 0\nCPU part\t: 0xd0c\n", lscpu); got != "Neoverse-N1" {
		t.Errorf("the model from lscpu is %q", got)
	}
	if got := cpuModel("", ""); got != "" {
		t.Errorf("the model from nothing is %q", got)
	}
	if got := totalMemory("MemTotal:       65843064 kB\nMemFree: 1 kB\n"); got != "62.8 GiB" {
		t.Errorf("the memory is %q", got)
	}
	if got := totalMemory(""); got != "" {
		t.Errorf("the memory from nothing is %q", got)
	}
}

// TestUsage checks the exit statuses of bad command lines and of a directory that cannot be
// written to.
func TestUsage(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		want int
	}{{nil, 2}, {[]string{"a", "b"}, 2}, {[]string{"-set", "novalue", "d"}, 2}, {[]string{file}, 1}} {
		var stderr strings.Builder
		if code := run(tc.args, &stderr); code != tc.want || stderr.Len() == 0 {
			t.Errorf("benchenv %q exits %d with %q, want %d and a message", tc.args, code, stderr.String(), tc.want)
		}
	}
}
