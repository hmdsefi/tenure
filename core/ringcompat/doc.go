// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Package ringcompat places keys on members exactly as Ringpop's hash ring does, as Temporal
// builds it: hashring.New(farm.Fingerprint32, 100) from github.com/temporalio/ringpop-go/hashring
// v0.1.1, with github.com/dgryski/go-farm at commit 3414d57e47da.
//
// A service that moves its membership from Ringpop to tenure can keep Ringpop's placement with
// it: a Ring built from the same addresses and replica-point count returns the same owners, in
// the same order, as Ringpop's ring on a 64-bit platform, so hosts on either side agree on every
// key while a cluster migrates.
//
// The package carries its own port of go-farm's Fingerprint32 and imports nothing outside the
// standard library and core, so its results are equal on every platform, 32-bit ones included.
// A Ring is a core.Placement: build one per member list and reuse it for every lookup.
package ringcompat
