// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
)

const (
	// goFarmPath is go-farm's module path.
	goFarmPath = "github.com/dgryski/go-farm"
	// goFarmPin is the go-farm version Temporal builds with, which ringcompat must equal.
	goFarmPin = "v0.0.0-20240924180020-3414d57e47da"
	// ringpopGoFarm is the older go-farm version ringpop-go v0.1.1 requires itself.
	ringpopGoFarm = "v0.0.0-20140601200337-fc41e106ee0e"
)

// skip32 skips t on 32-bit platforms, where Ringpop's ring orders its points by a negative
// int for hashes from 2^31 up and so differs from ringcompat by design.
func skip32(t *testing.T) {
	t.Helper()
	if strconv.IntSize == 32 {
		t.Skip("Ringpop's hash ring orders points by int(hash), which differs on 32-bit platforms")
	}
}

// goFarmVersion returns the version of go-farm built into the running binary, its
// replacement's version if it is replaced, or "none" if it is not built in. Test binaries of Go
// 1.26 list no dependencies at all; then it builds and runs ./internal/gofarmpin, which reads
// the same build information from a binary of this module's build list.
func goFarmVersion(t *testing.T) string {
	t.Helper()
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("the test binary has no build information")
	}
	for _, d := range bi.Deps {
		if d.Path != goFarmPath {
			continue
		}
		if d.Replace != nil {
			return d.Replace.Version
		}
		return d.Version
	}
	if len(bi.Deps) > 0 {
		return "none"
	}
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("the test binary lists no dependencies and there is no go command: %v", err)
	}
	out, err := exec.Command(gobin, "run", "./internal/gofarmpin").CombinedOutput() //nolint:gosec // G204: the go command with fixed arguments.
	if err != nil {
		t.Fatalf("go run ./internal/gofarmpin: %v\n%s", err, out)
	}
	return strings.TrimSpace(string(out))
}

// TestGoldenGoFarmPin checks that the golden tests run against the go-farm Temporal builds
// with (AT-RCP-10).
func TestGoldenGoFarmPin(t *testing.T) {
	skip32(t)
	if v := goFarmVersion(t); v != goFarmPin {
		t.Fatalf("go-farm must be %s, got %s", goFarmPin, v)
	}
}

// TestGoldenGoFarmPinNeedsRequirement checks that the pin is this module's own doing: in a
// scratch copy of the module without the go-farm requirement, go mod tidy falls back to the
// go-farm ringpop-go requires, and TestGoldenGoFarmPin fails there (AT-RCP-10). It copies the
// module's Go files, go.mod and go.sum, subdirectories included.
func TestGoldenGoFarmPinNeedsRequirement(t *testing.T) {
	skip32(t)
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skipf("no go command: %v", err)
	}
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	err = filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		name := d.Name()
		if name != "go.mod" && name != "go.sum" && !strings.HasSuffix(name, ".go") {
			return nil
		}
		data, err := os.ReadFile(path) //nolint:gosec // G122: a test copying its own module directory
		if err != nil {
			return err
		}
		dst := filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			return err
		}
		return os.WriteFile(dst, data, 0o600) //nolint:gosec // G703: path is a file of this module
	})
	if err != nil {
		t.Fatal(err)
	}
	env := append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod", "GOTOOLCHAIN=local")
	run := func(args ...string) (string, error) {
		cmd := exec.Command(gobin, args...) //nolint:gosec // G204: the go command with fixed arguments.
		cmd.Dir = dir
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	for _, args := range [][]string{
		{"mod", "edit", "-replace", "github.com/hmdsefi/tenure=" + root},
		{"mod", "edit", "-droprequire", goFarmPath},
		{"mod", "tidy"},
	} {
		if out, err := run(args...); err != nil {
			t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, out)
		}
	}
	out, err := run("test", "-count=1", "-run", "^TestGoldenGoFarmPin$", ".")
	want := "go-farm must be " + goFarmPin + ", got " + ringpopGoFarm
	if err == nil || !strings.Contains(out, want) {
		t.Fatalf("TestGoldenGoFarmPin without the go-farm requirement: err %v, output\n%s\nwant a failure with %q", err, out, want)
	}
}
