// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"math/rand/v2"
	"strconv"
)

// CorpusSize is the number of keys KeyCorpus returns, a power of two so that a benchmark can
// cycle through the keys with a mask.
const CorpusSize = 1 << 16

// ShardKeys returns the keys Temporal looks n history shards up by: "1" … "n".
func ShardKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = strconv.Itoa(i + 1)
	}
	return keys
}

// KeyCorpus returns the corpus of CorpusSize random keys, the same keys in the same order on
// every call and every platform: each key has 8 to 64 bytes from [a-z0-9], its length drawn first
// and then its bytes, from one seeded PCG sequence.
func KeyCorpus() []string {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	rng := rand.New(rand.NewPCG(0x7465_6e75, 0x7265_0001)) //nolint:gosec // G404: a fixed sequence on purpose
	keys := make([]string, CorpusSize)
	var buf [64]byte
	for i := range keys {
		b := buf[:8+rng.IntN(57)]
		for j := range b {
			b[j] = alphabet[rng.IntN(len(alphabet))]
		}
		keys[i] = string(b)
	}
	return keys
}
