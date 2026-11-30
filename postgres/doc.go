// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Package postgres keeps tenure groups in PostgreSQL through database/sql: a Store keeps a
// group's sessions, shard records and slots, a Members keeps one member of a group and follows
// the others, and Fence and Check make a stale owner's writes fail when a shard's state lives in
// PostgreSQL too. Every session and member expires by the database server's clock, now(), never
// by a member's clock.
//
// The package imports no driver. Open the *sql.DB with any PostgreSQL driver for database/sql,
// such as github.com/jackc/pgx/v5/stdlib, and run Schema once to create the tables. It needs
// PostgreSQL 14 or later.
//
// # Names
//
// A group, a space, a member ID and a holder are each 1 to 255 bytes of valid UTF-8 without a
// zero byte. A space and a member ID hold no "/", and a space is none of the names tenure keeps
// for itself: generation, member, request, slot and slots. A holder's member ID is the text
// before its first "/", or all of it, and must be a valid member ID. Shards are 0 or more, slots
// 0 to 9999 and slot counts 0 to 10000. CheckNames reports a space or a member ID that a Store
// or a Members cannot hold.
//
// # Configuration
//
// NewStore and NewMembers never fail and run no statement. Each records the first problem it
// finds with its arguments, and every method then returns that error before doing anything else.
package postgres
