// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Command gofarmpin prints the version of github.com/dgryski/go-farm built into it, as
// runtime/debug.ReadBuildInfo reports it: its replacement's version if it is replaced, or
// "none". The bench module's pin test runs it where the test binary itself carries no
// dependency list, as test binaries of Go 1.26 do not.
package main

import (
	"fmt"
	"runtime/debug"

	_ "github.com/dgryski/go-farm" // linked so that the build information lists it
)

func main() {
	v := "none"
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if d.Path != "github.com/dgryski/go-farm" {
				continue
			}
			v = d.Version
			if d.Replace != nil {
				v = d.Replace.Version
			}
		}
	}
	fmt.Println(v)
}
