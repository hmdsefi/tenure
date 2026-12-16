// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command benchenv writes env.json, the description of a result set's machine and method, with
// the keys it can find out by itself.
//
// Usage:
//
//	go run ./cmd/benchenv [-command <command>]... [-set <key>=<value>]... <dir>
//
// Run it in the bench module, on the machine the measurements run on. It fills in tenure_commit
// (of the checkout, with "-dirty" when it has changes), go_version, os, arch, kernel, cpu_model,
// cpu_count, memory, governor, and the versions of ringpop-go and go-farm built into it. Each
// -command adds one command to commands, and each -set sets a key to a value: a JSON value if it
// is one, otherwise a string. Keys that env.json already has and this run does not set stay as they
// are, so the keys of a cluster can be added in later runs.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"

	_ "github.com/hmdsefi/tenure/bench" // links ringpop-go and go-farm, so that the build information lists them
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run runs the command with args and returns its exit status.
func run(args []string, stderr io.Writer) int {
	flags := flag.NewFlagSet("benchenv", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var commands []string
	sets := make(map[string]any)
	flags.Func("command", "a `command` that produces the raw outputs; repeat it for each", func(s string) error {
		commands = append(commands, s)
		return nil
	})
	flags.Func("set", "a `key=value` to write", func(s string) error {
		key, value, ok := strings.Cut(s, "=")
		if !ok || key == "" {
			return errors.New("want key=value")
		}
		sets[key] = value
		if json.Valid([]byte(value)) {
			sets[key] = json.RawMessage(value)
		}
		return nil
	})
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() != 1 {
		_, _ = fmt.Fprintln(stderr, "usage: benchenv [-command <command>]... [-set <key>=<value>]... <dir>")
		return 2
	}
	if err := write(flags.Arg(0), commands, sets); err != nil {
		_, _ = fmt.Fprintf(stderr, "benchenv: %v\n", err)
		return 1
	}
	return 0
}

// write merges what it finds out, commands and sets into env.json in dir, which it creates if
// needed.
func write(dir string, commands []string, sets map[string]any) error {
	env := make(map[string]any)
	path := filepath.Join(dir, "env.json")
	data, err := os.ReadFile(path) //nolint:gosec // G304: the result set the user names
	switch {
	case err == nil:
		if err := json.Unmarshal(data, &env); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	case !errors.Is(err, fs.ErrNotExist):
		return err
	}
	for key, value := range detect() {
		env[key] = value
	}
	if len(commands) > 0 {
		env["commands"] = commands
	}
	for key, value := range sets {
		env[key] = value
	}
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(env); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	return os.WriteFile(path, out.Bytes(), 0o644) //nolint:gosec // G306: a file to publish
}

// detect returns the keys it can find out; a key it cannot find out is left out, so that
// benchreport reports it missing.
func detect() map[string]any {
	env := map[string]any{
		"go_version": runtime.Version(),
		"os":         runtime.GOOS,
		"arch":       runtime.GOARCH,
		"cpu_count":  runtime.NumCPU(),
	}
	set := func(key, value string) {
		if value != "" {
			env[key] = value
		}
	}
	set("kernel", output("uname", "-sr"))
	if commit := output("git", "rev-parse", "HEAD"); commit != "" {
		if output("git", "status", "--porcelain") != "" {
			commit += "-dirty"
		}
		set("tenure_commit", commit)
	}
	var model, memory string
	if runtime.GOOS == "darwin" {
		model = output("sysctl", "-n", "machdep.cpu.brand_string")
		if n, err := strconv.ParseInt(output("sysctl", "-n", "hw.memsize"), 10, 64); err == nil {
			memory = gib(n)
		}
	} else {
		model = cpuModel(read("/proc/cpuinfo"), output("lscpu"))
		memory = totalMemory(read("/proc/meminfo"))
	}
	set("cpu_model", model)
	set("memory", memory)
	governor := strings.TrimSpace(read("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"))
	if governor == "" {
		governor = "not reported by the system"
	}
	set("governor", governor)
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			v := d.Version
			if d.Replace != nil {
				v = d.Replace.Version
			}
			switch d.Path {
			case "github.com/temporalio/ringpop-go":
				set("ringpop_go", v)
			case "github.com/dgryski/go-farm":
				set("go_farm", v)
			}
		}
	}
	return env
}

// output returns the trimmed standard output of a command, or "" when it fails.
func output(name string, args ...string) string {
	out, err := exec.Command(name, args...).Output() //nolint:gosec // G204: fixed commands
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// read returns the content of a file, or "" when it cannot be read.
func read(path string) string {
	data, err := os.ReadFile(path) //nolint:gosec // G304: fixed paths
	if err != nil {
		return ""
	}
	return string(data)
}

var (
	cpuinfoModel = regexp.MustCompile(`(?m)^model name\s*:\s*(.+)$`)
	lscpuModel   = regexp.MustCompile(`(?m)^Model name:\s*(.+)$`)
	memTotal     = regexp.MustCompile(`(?m)^MemTotal:\s*(\d+) kB$`)
)

// cpuModel returns the processor's name from /proc/cpuinfo or, on machines whose cpuinfo has
// none, such as arm64 ones, from lscpu.
func cpuModel(cpuinfo, lscpu string) string {
	if m := cpuinfoModel.FindStringSubmatch(cpuinfo); m != nil {
		return strings.TrimSpace(m[1])
	}
	if m := lscpuModel.FindStringSubmatch(lscpu); m != nil {
		return strings.TrimSpace(m[1])
	}
	return ""
}

// totalMemory returns the memory size that /proc/meminfo states.
func totalMemory(meminfo string) string {
	m := memTotal.FindStringSubmatch(meminfo)
	if m == nil {
		return ""
	}
	kb, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return ""
	}
	return gib(kb << 10)
}

// gib formats a number of bytes in GiB with one decimal.
func gib(bytes int64) string {
	return strconv.FormatFloat(float64(bytes)/(1<<30), 'f', 1, 64) + " GiB"
}
