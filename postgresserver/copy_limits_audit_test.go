package postgresserver

import (
	"bufio"
	"errors"
	"strings"
	"testing"
)

func TestCopyBoundsEncodedRecordBytes(t *testing.T) {
	for _, tc := range []struct {
		options, input string
		columns        int
	}{
		{"FORMAT csv, ESCAPE '!'", strings.Repeat(`""`, 20) + "\n", 1},
		{"FORMAT csv", strings.Repeat("a,", 8) + "a\n", 9},
		{"FORMAT text", strings.Repeat("\t", 20) + "\n", 21},
	} {
		command, err := parseCopy("COPY t FROM STDIN (" + tc.options + ")")
		if err != nil {
			t.Fatal(err)
		}
		records := copyRecords{reader: bufio.NewReader(strings.NewReader(tc.input)), command: command, limit: 16}
		_, err = records.next(tc.columns)
		var protocol *protocolError
		if !errors.As(err, &protocol) || protocol.code != "54000" {
			t.Fatalf("encoded COPY record escaped its bound: %s %v", tc.options, err)
		}
	}
}

func FuzzCopyTextRecords(f *testing.F) {
	f.Add(false, "a\tb\n")
	f.Add(true, "\"a,b\",\"quoted\"\n")
	f.Add(true, "\"\"\"\"\r\n")
	f.Fuzz(func(t *testing.T, csv bool, data string) {
		if len(data) > 8192 {
			return
		}
		format := "text"
		if csv {
			format = "csv"
		}
		command, err := parseCopy("COPY t FROM STDIN (FORMAT " + format + ")")
		if err != nil {
			t.Fatal(err)
		}
		records := copyRecords{reader: bufio.NewReader(strings.NewReader(data)), command: command, limit: 1024}
		for i := 0; i < 8; i++ {
			if _, err := records.next(2); err != nil {
				break
			}
		}
	})
}
