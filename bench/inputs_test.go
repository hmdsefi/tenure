// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"hash/fnv"
	"slices"
	"strings"
	"testing"
)

// TestMemberGenerator checks the addresses around each carry of the generator, that a member's ID
// is its address, and that no address repeats.
func TestMemberGenerator(t *testing.T) {
	const n = 62_502
	ms := Members(n)
	addrs := Addrs(n)
	if len(ms) != n || len(addrs) != n {
		t.Fatalf("Members and Addrs returned %d and %d entries, want %d", len(ms), len(addrs), n)
	}
	for i, want := range map[int]string{
		0:      "10.0.0.1:7234",
		249:    "10.0.0.250:7234",
		250:    "10.0.1.1:7234",
		62_499: "10.0.249.250:7234",
		62_500: "10.1.0.1:7234",
	} {
		if got := ms[i].Addr; got != want {
			t.Errorf("member %d has address %s, want %s", i, got, want)
		}
	}
	seen := make(map[string]bool, n)
	for i, m := range ms {
		if m.ID != m.Addr || m.Addr != addrs[i] || m.Slot != -1 {
			t.Fatalf("member %d is %+v, want ID and Addr %s and Slot -1", i, m, addrs[i])
		}
		if err := m.Validate(); err != nil {
			t.Fatalf("member %d: %v", i, err)
		}
		if seen[m.ID] {
			t.Fatalf("member %d repeats the address %s", i, m.ID)
		}
		seen[m.ID] = true
	}
}

// TestShardKeys checks the shard keys: "1" … "n", as Temporal numbers its shards from 1.
func TestShardKeys(t *testing.T) {
	if got, want := ShardKeys(11), strings.Fields("1 2 3 4 5 6 7 8 9 10 11"); !slices.Equal(got, want) {
		t.Errorf("ShardKeys(11) = %q, want %q", got, want)
	}
	if got := ShardKeys(4096); len(got) != 4096 || got[4095] != "4096" {
		t.Errorf("ShardKeys(4096) has %d keys, the last %q", len(got), got[len(got)-1])
	}
}

// TestKeyCorpus checks the corpus's size, key lengths and alphabet, that two calls agree, and,
// through a hash of every key, that the corpus stays the one published results were measured on.
func TestKeyCorpus(t *testing.T) {
	keys := KeyCorpus()
	if len(keys) != 65_536 {
		t.Fatalf("the corpus has %d keys, want 65536", len(keys))
	}
	if !slices.Equal(keys, KeyCorpus()) {
		t.Fatal("two calls returned different corpora")
	}
	h := fnv.New64a()
	lengths := make(map[int]int)
	for i, k := range keys {
		if len(k) < 8 || len(k) > 64 {
			t.Fatalf("key %d, %q, has %d bytes, want 8 to 64", i, k, len(k))
		}
		if strings.Trim(k, "abcdefghijklmnopqrstuvwxyz0123456789") != "" {
			t.Fatalf("key %d, %q, has bytes outside [a-z0-9]", i, k)
		}
		lengths[len(k)]++
		_, _ = h.Write([]byte(k + "\n"))
	}
	if len(lengths) != 57 {
		t.Errorf("the corpus has keys of %d lengths, want all 57 from 8 to 64", len(lengths))
	}
	if got := h.Sum64(); got != corpusSum {
		t.Errorf("the corpus hashes to %#x, want %#x: results measured on it are no longer comparable", got, uint64(corpusSum))
	}
}

// corpusSum is the 64-bit FNV-1a hash of the corpus's keys, each followed by a newline.
const corpusSum = 0xc604a4299aa1bece
