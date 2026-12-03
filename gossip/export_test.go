// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip

import (
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure/core"
)

// Test hooks (GSP §11).

// EncodeMember returns the version-1 encoding of m.
func EncodeMember(m core.Member) []byte { return encodeMember(m) }

// DecodeMember decodes data as the member with the given ID.
func DecodeMember(id string, data []byte) (core.Member, error) { return decodeMember(id, data) }

// EffectiveConfig returns a copy of the memberlist configuration Members built for m.
func EffectiveConfig(m *Membership) *memberlist.Config {
	c := *m.conf
	return &c
}

// Intervals returns m's RetryInterval and RejoinInterval after defaults.
func Intervals(m *Membership) (retry, rejoin time.Duration) {
	return m.cfg.RetryInterval, m.cfg.RejoinInterval
}

// PropagationOf returns Propagation's estimate for n members under m's effective configuration.
func PropagationOf(m *Membership, n int) time.Duration { return propagation(m.conf, n) }

// SelfData returns the data m's memberlist holds and gossips for m's own node, and the encoding
// of m's own record, or nil and nil when m has not joined.
func SelfData(m *Membership) (gossiped, record []byte) {
	m.mu.Lock()
	r := m.cur
	if r == nil || !r.joined {
		m.mu.Unlock()
		return nil, nil
	}
	list, record := r.list, encodeMember(r.self)
	m.mu.Unlock()
	return list.LocalNode().Meta, record
}
