package display

import "testing"

func TestTerminalCellWidths(t *testing.T) {
	for _, tc := range []struct {
		text  string
		cells int
	}{{"plain", 5}, {"é", 1}, {"e\u0301", 1}, {"界", 2}, {"Ａ", 2}} {
		if got := Width(tc.text); got != tc.cells {
			t.Fatalf("%q width %d, want %d", tc.text, got, tc.cells)
		}
		if got := PadRight(tc.text, tc.cells+2); got != tc.text+"  " {
			t.Fatalf("padding %q", got)
		}
	}
}
