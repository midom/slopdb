// Package display provides consistent terminal cell widths for text results.
package display

import (
	"strings"
	"unicode"

	"golang.org/x/text/width"
)

func Width(text string) int {
	n := 0
	for _, r := range text {
		if unicode.Is(unicode.Mn, r) || unicode.Is(unicode.Me, r) || r == '\u200d' {
			continue
		}
		switch width.LookupRune(r).Kind() {
		case width.EastAsianFullwidth, width.EastAsianWide:
			n += 2
		default:
			n++
		}
	}
	return n
}

func PadRight(text string, cells int) string {
	return text + strings.Repeat(" ", max(0, cells-Width(text)))
}
