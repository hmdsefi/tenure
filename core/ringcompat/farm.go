// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

// Copyright (c) 2014-2017 Damian Gryski
// Copyright (c) 2016-2017 Nicola Asuni - Tecnick.com
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

// This file ports the generic Hash32 path of github.com/dgryski/go-farm at commit 3414d57e47da
// (v0.0.0-20240924180020-3414d57e47da), which its Fingerprint32 calls when it does not use
// assembly. The port loads little-endian words with shifts, as core may not import
// encoding/binary, and rotates right with bits.RotateLeft32 and a negative count, as go-farm does.

package ringcompat

import "math/bits"

// Magic numbers for 32-bit hashing, copied from Murmur3.
const (
	c1 uint32 = 0xcc9e2d51
	c2 uint32 = 0x1b873593
)

// Fingerprint32 returns the 32-bit FarmHash fingerprint of b: the value go-farm's
// Fingerprint32 returns for b, at the commit Temporal pins, on every platform. It is the
// hash a Ring places members and keys with.
func Fingerprint32(b []byte) uint32 {
	n := len(b)
	switch {
	case n <= 4:
		return hash32Len0to4(b)
	case n <= 12:
		return hash32Len5to12(b)
	case n <= 24:
		return hash32Len13to24(b)
	}

	// More than 24 bytes.
	h := uint32(n) //nolint:gosec // go-farm truncates the length to 32 bits in the same way
	g := c1 * h
	f := g
	a0 := bits.RotateLeft32(fetch32(b, n-4)*c1, -17) * c2
	a1 := bits.RotateLeft32(fetch32(b, n-8)*c1, -17) * c2
	a2 := bits.RotateLeft32(fetch32(b, n-16)*c1, -17) * c2
	a3 := bits.RotateLeft32(fetch32(b, n-12)*c1, -17) * c2
	a4 := bits.RotateLeft32(fetch32(b, n-20)*c1, -17) * c2
	h ^= a0
	h = bits.RotateLeft32(h, -19)
	h = h*5 + 0xe6546b64
	h ^= a2
	h = bits.RotateLeft32(h, -19)
	h = h*5 + 0xe6546b64
	g ^= a1
	g = bits.RotateLeft32(g, -19)
	g = g*5 + 0xe6546b64
	g ^= a3
	g = bits.RotateLeft32(g, -19)
	g = g*5 + 0xe6546b64
	f += a4
	f = bits.RotateLeft32(f, -19) + 113
	for len(b) > 20 {
		a := fetch32(b, 0)
		bb := fetch32(b, 4)
		c := fetch32(b, 8)
		d := fetch32(b, 12)
		e := fetch32(b, 16)
		h += a
		g += bb
		f += c
		h = mur(d, h) + e
		g = mur(c, g) + a
		f = mur(bb+e*c1, f) + d
		f += g
		g += f
		b = b[20:]
	}
	g = bits.RotateLeft32(g, -11) * c1
	g = bits.RotateLeft32(g, -17) * c1
	f = bits.RotateLeft32(f, -11) * c1
	f = bits.RotateLeft32(f, -17) * c1
	h = bits.RotateLeft32(h+g, -19)
	h = h*5 + 0xe6546b64
	h = bits.RotateLeft32(h, -17) * c1
	h = bits.RotateLeft32(h+f, -19)
	h = h*5 + 0xe6546b64
	h = bits.RotateLeft32(h, -17) * c1
	return h
}

// hash32Len0to4 hashes 0 to 4 bytes with seed 0. Each byte is folded in as a signed value,
// so bytes from 0x80 up subtract.
func hash32Len0to4(b []byte) uint32 {
	var h uint32
	c := uint32(9)
	for _, x := range b {
		h = h*c1 + uint32(int8(x)) //nolint:gosec // the signed fold go-farm does on purpose
		c ^= h
	}
	return fmix(mur(h, mur(uint32(len(b)), c))) //nolint:gosec // at most 4
}

// hash32Len5to12 hashes 5 to 12 bytes with seed 0.
func hash32Len5to12(b []byte) uint32 {
	n := len(b)
	a := uint32(n) //nolint:gosec // at most 12
	bb := a * 5
	c := uint32(9)
	d := bb
	a += fetch32(b, 0)
	bb += fetch32(b, n-4)
	c += fetch32(b, (n>>1)&4)
	return fmix(mur(c, mur(bb, mur(a, d))))
}

// hash32Len13to24 hashes 13 to 24 bytes with seed 0.
func hash32Len13to24(b []byte) uint32 {
	n := len(b)
	a := fetch32(b, (n>>1)-4)
	bb := fetch32(b, 4)
	c := fetch32(b, n-8)
	d := fetch32(b, n>>1)
	e := fetch32(b, 0)
	f := fetch32(b, n-4)
	h := d*c1 + uint32(n) //nolint:gosec // at most 24
	a = bits.RotateLeft32(a, -12) + f
	h = mur(c, h) + a
	a = bits.RotateLeft32(a, -3) + c
	h = mur(e, h) + a
	a = bits.RotateLeft32(a+f, -12) + d
	h = mur(bb, h) + a
	return fmix(h)
}

// fetch32 returns the little-endian uint32 at b[i:i+4].
func fetch32(b []byte, i int) uint32 {
	b = b[i : i+4]
	return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
}

// fmix is Murmur3's 32-bit finalizer.
func fmix(h uint32) uint32 {
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}

// mur combines two 32-bit values as Murmur3 does.
func mur(a, h uint32) uint32 {
	a *= c1
	a = bits.RotateLeft32(a, -17)
	a *= c2
	h ^= a
	h = bits.RotateLeft32(h, -19)
	return h*5 + 0xe6546b64
}
