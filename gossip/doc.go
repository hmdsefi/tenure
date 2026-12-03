// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Package gossip is a tenure membership that needs no external service: members find each other
// through seed addresses and detect failures by gossip, with the SWIM protocol of
// github.com/hashicorp/memberlist.
//
// Create a Membership with Members and a Config. Members checks the Config and builds
// memberlist's configuration from it: the timing defaults of the Profile, the addresses, the
// cluster label and the encryption keys, and then Config.Tune, which may change anything.
// Members opens no socket.
//
// # Member data
//
// Each member's data travels in memberlist's node metadata, in a compact binary encoding: a
// version byte, a flags byte (Draining, and whether JoinAt and LeaveAt are present), Addr, JoinAt
// and LeaveAt as Unix milliseconds, and the Meta entries in key order. The member's ID is
// memberlist's node name. Times therefore keep millisecond precision and arrive in UTC, and a
// member's Slot is always -1. memberlist limits node metadata to MaxMemberData bytes, and a
// member keeps 10 bytes of it free for a LeaveAt set later, so long Meta values do not fit. A
// decoder reads data of later versions by their version-1 fields and ignores what it does not
// know.
//
// # Logging
//
// memberlist's log lines reach Config.Logger at their levels, debug, info, warn or error, with
// the attribute component=gossip. With a nil Logger they are discarded; nothing is written to
// standard error.
package gossip
