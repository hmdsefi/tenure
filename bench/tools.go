// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

//go:build tools

// This file keeps golang.org/x/perf in go.mod, so that "go run
// golang.org/x/perf/cmd/benchstat" uses the version this module pins.

package bench

import _ "golang.org/x/perf/cmd/benchstat"
