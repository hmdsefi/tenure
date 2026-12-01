// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
)

var _ tenure.NameChecker = (*Members)(nil)

// Members keeps one member of a group in etcd and follows the group's members. Create one with
// NewMembers; the zero value is not usable. A Members is safe for concurrent use.
type Members struct {
	config
}

// NewMembers returns a Members of the group whose keys begin with prefix followed by "/", the
// prefix of the group's Store. Every request goes through the KV, Lease and Watcher fields of
// client, read at the time of the request. NewMembers sends no request and never fails: when
// client is nil, prefix is not a valid prefix or an option is invalid, every method of the
// Members returns an error that describes the first of these problems, in that order, with
// options in argument order. Prefixes follow NewStore's rules.
func NewMembers(client *clientv3.Client, prefix string, opts ...Option) *Members {
	return &Members{config: newConfig(client, prefix, opts)}
}

// CheckNames returns the Members' configuration error, if any. Otherwise it returns an error
// when the Members cannot hold the member ID member. It ignores spaces, which a Members does
// not keep, and sends no request.
func (m *Members) CheckNames(_ []string, member string) error {
	return checkNames(m.err, nil, member)
}
