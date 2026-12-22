package mysqlserver

import (
	"bytes"
	"testing"
)

func FuzzReadLogicalPacket(f *testing.F) {
	f.Add([]byte{1, 0, 0, 0, 3})
	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		_, _, _ = readPacket(bytes.NewReader(data), 0, 4096)
	})
}
