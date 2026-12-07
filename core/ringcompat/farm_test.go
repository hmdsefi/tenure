// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package ringcompat_test

import (
	"go/build"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/hmdsefi/tenure/core/ringcompat"
)

// TestFingerprint32Vectors checks Fingerprint32 against values go-farm's Fingerprint32 returns
// at commit 3414d57e47da (AT-RCP-01): every length class of its Hash32 path, signed bytes in the
// 0–4 byte class, and the strings a ring hashes.
func TestFingerprint32Vectors(t *testing.T) {
	tests := []struct {
		in   string
		want uint32
	}{
		{"", 0xdc56d17a},
		{"a", 0x3c973d4d},
		{"\xff", 0x1d89fece},
		{"é", 0x75a86f6b},
		{"abcd", 0x98b51e95},
		{"\x80\x81\xfe\xff", 0x4624cb4d},
		{"abcde", 0xa3f366ac},
		{"abcdefghijkl", 0x697662d2},
		{"0123456789~01", 0x0d92cafb},
		{"10.0.0.1:7234", 0x46867263},
		{"10.0.0.1:72340", 0xb7eef5ea},
		{"abcdefghijklmnopqrstuvwx", 0x0d4652a4},
		{"abcdefghijklmnopqrstuvwxy", 0x6e629503},
		{"I wouldn't marry him with a ten foot pole.", 0x363394d1},
		{strings.Repeat("0123456789", 10), 0x1efb31e9},
	}
	for _, tt := range tests {
		if got := ringcompat.Fingerprint32([]byte(tt.in)); got != tt.want {
			t.Errorf("Fingerprint32(%q) (%d bytes) = %#08x, want %#08x", tt.in, len(tt.in), got, tt.want)
		}
	}
}

// TestFingerprint32KeepsInput checks that Fingerprint32 does not modify its input.
func TestFingerprint32KeepsInput(t *testing.T) {
	for n := range 64 {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(0x80 + i)
		}
		want := slices.Clone(b)
		ringcompat.Fingerprint32(b)
		if !slices.Equal(b, want) {
			t.Fatalf("Fingerprint32 modified a %d-byte input", n)
		}
	}
}

// farmHeader is how farm.go starts (RCP-310): tenure's license header, then go-farm's copyright
// lines and MIT permission text from its LICENSE at commit 3414d57e47da.
const farmHeader = `// Copyright 2026 Hamed Yousefi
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

`

// allowedImports is core's import allow-list (DET-300) plus core itself: the only packages
// ringcompat may import (AT-RCP-14).
var allowedImports = []string{
	"cmp", "errors", "fmt", "hash/fnv", "math", "math/bits", "slices", "sort", "strconv",
	"strings", "time", "github.com/hmdsefi/tenure/core",
}

// TestImportsAndProvenance checks that the package imports only allow-list packages and core,
// that farm.go carries go-farm's notice under tenure's header, and that no other source file
// carries a third-party notice, so nothing else is copied (AT-RCP-14).
func TestImportsAndProvenance(t *testing.T) {
	pkg, err := build.ImportDir(".", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(pkg.IgnoredGoFiles) > 0 || len(pkg.SFiles) > 0 || len(pkg.CgoFiles) > 0 {
		t.Errorf("ignored, assembly or cgo files: %v %v %v", pkg.IgnoredGoFiles, pkg.SFiles, pkg.CgoFiles)
	}
	for _, imp := range pkg.Imports {
		if !slices.Contains(allowedImports, imp) {
			t.Errorf("import %q is not allowed in ringcompat; it imports only %s", imp, strings.Join(allowedImports, ", "))
		}
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".go" {
			t.Errorf("%s: ringcompat holds only Go files", e.Name())
		}
	}
	sawFarm := false
	for _, name := range pkg.GoFiles {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		src := string(data)
		if name == "farm.go" {
			sawFarm = true
			if !strings.HasPrefix(src, farmHeader) {
				t.Errorf("farm.go does not start with tenure's header and go-farm's notice:\n%s", farmHeader)
			}
			continue
		}
		for _, notice := range []string{"Copyright (c)", "Permission is hereby granted", "Uber Technologies"} {
			if strings.Contains(src, notice) {
				t.Errorf("%s contains %q: only farm.go carries third-party code", name, notice)
			}
		}
	}
	if !sawFarm {
		t.Error("farm.go is missing")
	}
}
