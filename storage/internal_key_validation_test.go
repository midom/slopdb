package storage

import (
	"path/filepath"
	"testing"
)

func TestSSTableReadsRejectMalformedInternalKeys(t *testing.T) {
	for _, raw := range [][]byte{[]byte("row"), EncodeInternalKey(InternalKey{UserKey: []byte("row"), SeqNum: 1, OpType: 255})} {
		path := filepath.Join(t.TempDir(), "bad-key.sst")
		writer, err := NewSSTableWriter(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = writer.Close() })
		if err := writer.Add(InternalKey{UserKey: []byte("row"), SeqNum: 1, OpType: kTypeValue}, []byte("payload")); err != nil {
			t.Fatal(err)
		}
		// Keep valid checksums, bloom/index entries and bounds; damage only the
		// independently encoded data key, as a malformed historical writer could.
		writer.curBlock.reset()
		writer.curBlock.Add(raw, []byte("payload"))
		if _, err := writer.Finish(); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		for pass := 0; pass < 2; pass++ {
			reader, err := OpenSSTable(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reader.Close() })
			if _, _, err := reader.Get([]byte("row")); err == nil {
				t.Errorf("point read accepted malformed internal key %x", raw)
			}
			it := reader.NewIterator()
			if it.Err() == nil || it.Valid() {
				t.Errorf("iterator accepted malformed internal key %x: %v", raw, it.Err())
			}
			it.Close()
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}
