// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	farm "github.com/dgryski/go-farm"
	"github.com/temporalio/ringpop-go/hashring"
	"github.com/temporalio/ringpop-go/membership"
)

// RefMember is a member of the reference ring, as Temporal adds its hosts to Ringpop's ring:
// GetAddress and Identity both return the address, and it has no labels.
type RefMember string

// GetAddress returns the member's address.
func (m RefMember) GetAddress() string { return string(m) }

// Identity returns the member's address: the identity Temporal's hosts have on the ring.
func (m RefMember) Identity() string { return string(m) }

// Label reports that the member has no labels.
func (m RefMember) Label(string) (string, bool) { return "", false }

var _ membership.Member = RefMember("")

// NewRefRing returns the reference ring Temporal builds: a new
// hashring.New(farm.Fingerprint32, replicaPoints) with the members at addrs added in one
// AddMembers call. A repeated address is added once, as Ringpop adds it.
func NewRefRing(replicaPoints int, addrs []string) *hashring.HashRing {
	r := hashring.New(farm.Fingerprint32, replicaPoints)
	ms := make([]membership.Member, len(addrs))
	for i, a := range addrs {
		ms[i] = RefMember(a)
	}
	r.AddMembers(ms...)
	return r
}
