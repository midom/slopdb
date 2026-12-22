package postgresserver

import "testing"

func FuzzDecodeFrontendMessage(f *testing.F) {
	f.Add(byte('Q'), []byte("SELECT 1\x00"))
	f.Add(byte('B'), []byte{})
	f.Add(byte('P'), []byte{0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, kind byte, body []byte) {
		if len(body) > 1<<20 {
			return
		}
		_, _ = decodeMessage(kind, body)
	})
}
