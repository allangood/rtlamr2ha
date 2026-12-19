package meter

import "testing"

// Cases ported from rtlamr2mqtt tests/test_read_output.py (TestFormatNumber),
// plus edge cases of the same algorithm.
func TestFormat(t *testing.T) {
	cases := []struct {
		value  uint64
		format string
		want   string
	}{
		{1978226, "######.###", "001978.226"},
		{12345, "#####", "12345"},
		{42, "######.###", "000000.042"},
		{1234567, "####.##", "12345.67"}, // more digits than '#': integer part grows
		{123456, "#####", "123456"},
		{0, "###.#", "000.0"},
		{5, "#,###.##", "0,000.05"}, // literal characters are kept
		{101714, "", "101714"},      // no format: raw integer
	}
	for _, c := range cases {
		if got := Format(c.value, c.format); got != c.want {
			t.Errorf("Format(%d, %q) = %q, want %q", c.value, c.format, got, c.want)
		}
	}
}
