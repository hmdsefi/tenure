// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Package bench measures tenure against the placement Temporal uses today, Ringpop's hash ring,
// and checks that core/ringcompat equals that ring.
//
// It is a module of its own so that the root module keeps no third-party requirement: it pins
// github.com/temporalio/ringpop-go v0.1.1 and github.com/dgryski/go-farm at
// v0.0.0-20240924180020-3414d57e47da, the versions Temporal builds with, and its golden tests
// compare ringcompat with them, with go-farm's assembly and, under the purego build tag, with
// its generic code.
package bench
