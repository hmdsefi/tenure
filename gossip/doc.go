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
// # Joining and views
//
// Join starts memberlist with the member's ID as its node name, listening on BindAddr, and joins
// the cluster through Seeds, trying again every RetryInterval until a seed answers or the
// context ends. A member whose Seeds list no address but its own founds a new cluster, so every
// member of a cluster can be given the same Seeds. Join returns once the member is in its own
// view.
//
// A view lists the members that memberlist knows to be alive or suspects of failure, sorted by
// ID, with no slots. A member that fails leaves the views once memberlist declares it dead. A
// Membership that has not joined sees no one: its view is the empty view with Version 1. Like
// every tenure membership, a view comes only when member data changes, each channel holds the
// newest view, and memberlist is never kept waiting by a slow receiver.
//
// Leave tells the other members that this one leaves, stops gossip, delivers the view without
// the member and closes the channels. A Membership cannot join again after Leave; create a new
// one.
//
// # Draining and scheduled leave
//
// SetDraining and LeaveAt change the member that joined. The member's own view shows the change
// at once, and gossip spreads it: each method returns once memberlist has sent the change to
// other members, or when its context ends, in which case the change still spreads. Propagation
// estimates how long a change takes to reach every member, from memberlist's retransmission
// count and gossip interval and the number of members in the latest view. A Membership
// implements tenure.Membership, tenure.LeaveScheduler and tenure.PropagationEstimator.
//
// # Failures
//
// A member that crashes stays in the views while memberlist suspects it, and leaves them once
// memberlist declares it dead; one that leaves with Leave goes at once. Either comes back, with
// its latest data, when a process with the same ID joins again, at the same address or, after
// memberlist's DeadNodeReclaimTime, at another. A node whose data does not decode as a member, or
// whose name is not a valid member ID, is never a peer; a member whose data stops decoding leaves
// the views until it decodes again. A node that claims the name of a member from another address
// is ignored and logged at error level.
//
// Clusters that formed separately, for example because every member restarted at once, merge
// when a member joins through Seeds again: after Join, each member does so every
// RejoinInterval.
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
