// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"database/sql"

	"github.com/hmdsefi/tenure"
)

var _ tenure.NameChecker = (*Members)(nil)

// Members keeps one member of a group in PostgreSQL and follows the group's other members.
// Create one with NewMembers; the zero value is not usable. A Members is safe for concurrent use.
type Members struct {
	config
}

// NewMembers returns a Members of group in db, whose search_path must reach the tables of
// Schema. It runs no statement and never fails: when db is nil, group is not a valid name or an
// option is invalid, every method of the Members returns an error that describes the first of
// these problems, in that order, with options in argument order.
func NewMembers(db *sql.DB, group string, opts ...Option) *Members {
	return &Members{config: newConfig(db, group, opts)}
}

// CheckNames returns the Members' configuration error, if any. Otherwise it returns an error for
// the first space, in order, that the group's store cannot hold, and then for a member ID the
// Members cannot hold. It runs no statement.
func (m *Members) CheckNames(spaces []string, member string) error {
	return checkNames(m.err, spaces, member)
}
