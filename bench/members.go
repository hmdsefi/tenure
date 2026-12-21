// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"strconv"

	"github.com/hmdsefi/tenure/core"
)

// MemberAddr returns the address of generated member i, for i from 0:
// 10.<i/62500>.<(i/250)%250>.<i%250+1>:7234, an address of Temporal's history service. Addresses
// are distinct below 16,000,000 members.
func MemberAddr(i int) string {
	return "10." + strconv.Itoa(i/62500) + "." + strconv.Itoa(i/250%250) + "." + strconv.Itoa(i%250+1) + ":7234"
}

// Addrs returns the addresses of the generated members 0 to m-1, in that order.
func Addrs(m int) []string {
	addrs := make([]string, m)
	for i := range addrs {
		addrs[i] = MemberAddr(i)
	}
	return addrs
}

// Members returns the generated members 0 to m-1, in that order. The ID of a member is its
// address, as a host's identity on Temporal's ring is its address, so every placement hashes the
// same text for the same member.
func Members(m int) []core.Member {
	ms := make([]core.Member, m)
	for i := range ms {
		a := MemberAddr(i)
		ms[i] = core.Member{ID: a, Addr: a, Slot: -1}
	}
	return ms
}
