// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip

import (
	"github.com/hashicorp/memberlist"
)

// Membership is one member of a gossip cluster. Create one with Members; the zero value is not
// usable. A Membership is safe for concurrent use.
type Membership struct {
	// cfg is the Config passed to Members, with defaults applied and its own Seeds and
	// SecretKeys.
	cfg Config
	// conf is the effective memberlist configuration Members built. It is never modified: Join
	// works on a copy.
	conf *memberlist.Config
}

// newMembership returns a Membership of cfg, which Members checked, and its effective memberlist
// configuration.
func newMembership(cfg Config, conf *memberlist.Config) *Membership {
	return &Membership{cfg: cfg, conf: conf}
}

// GossipAddr returns the ip:port gossip is bound to, or "" when the Membership has not joined.
func (m *Membership) GossipAddr() string {
	return ""
}
