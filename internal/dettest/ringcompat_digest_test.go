// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package dettest

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/core/ringcompat"
)

// ringcompatFPInputs returns the inputs of the ringcompat case's fp lines (RCP-320): four fixed
// strings, k0 … k999, then "0123456789" repeated 1 to 10 times.
func ringcompatFPInputs() []string {
	in := []string{"", "\xff", "é", "10.0.0.1:7234"}
	for i := range 1000 {
		in = append(in, "k"+strconv.Itoa(i))
	}
	for j := 1; j <= 10; j++ {
		in = append(in, strings.Repeat("0123456789", j))
	}
	return in
}

// ringcompatLines adds the ringcompat case's lines (RCP-320): first one line per fp input,
// fp, the quoted input and ringcompat.Fingerprint32 as 0x%08x; then, for each replica-point
// count R in 1, 7, 100, member count M in 1, 3, 10 (ID m<i>, Addr 10.0.0.<i+1>:7234) and key
// "1" … "512", ring, R, M, the key and the addresses LookupN(key, 3) returns joined by ",".
func ringcompatLines(add func(line string)) {
	for _, s := range ringcompatFPInputs() {
		add("fp " + strconv.Quote(s) + " " + fmt.Sprintf("0x%08x", ringcompat.Fingerprint32([]byte(s))))
	}
	for _, rp := range []int{1, 7, 100} {
		for _, m := range []int{1, 3, 10} {
			members := make([]core.Member, m)
			for i := range members {
				members[i] = core.Member{ID: "m" + strconv.Itoa(i), Addr: "10.0.0." + strconv.Itoa(i+1) + ":7234", Slot: -1}
			}
			r := ringcompat.New(rp, members)
			for k := 1; k <= 512; k++ {
				key := strconv.Itoa(k)
				add("ring " + strconv.Itoa(rp) + " " + strconv.Itoa(m) + " " + key + " " + strings.Join(r.LookupN(key, 3), ","))
			}
		}
	}
}

// TestATRCP15RingcompatDigest checks the ringcompat case (AT-RCP-15): 1014 fp lines, then
// 4608 ring lines, the first line and the line of 10.0.0.1:7234, and that every ring line names
// min(3, M) distinct addresses.
func TestATRCP15RingcompatDigest(t *testing.T) {
	lines := caseLines(t, "ringcompat")
	if len(lines) != 5622 {
		t.Fatalf("ringcompat has %d lines, want 5622", len(lines))
	}
	for i, want := range map[int]string{0: `fp "" 0xdc56d17a`, 3: `fp "10.0.0.1:7234" 0x46867263`} {
		if lines[i] != want {
			t.Errorf("ringcompat line %d = %q, want %q", i+1, lines[i], want)
		}
	}
	for i, line := range lines {
		f := strings.Fields(line)
		if i < 1014 {
			if f[0] != "fp" {
				t.Fatalf("ringcompat line %d = %q, want an fp line", i+1, line)
			}
			continue
		}
		if len(f) != 5 || f[0] != "ring" {
			t.Fatalf("ringcompat line %d = %q, want a ring line", i+1, line)
		}
		m, _ := strconv.Atoi(f[2])
		addrs := strings.Split(f[4], ",")
		seen := map[string]bool{}
		for _, a := range addrs {
			seen[a] = true
		}
		if len(addrs) != min(3, m) || len(seen) != len(addrs) {
			t.Fatalf("ringcompat line %d = %q, want %d distinct addresses", i+1, line, min(3, m))
		}
	}
	if last := lines[len(lines)-1]; !strings.HasPrefix(last, "ring 100 10 512 ") {
		t.Errorf("last ringcompat line = %q, want the line of R 100, M 10, key 512", last)
	}
}
