package storage

import (
	"encoding/binary"
	"testing"
)

func TestBlockRejectsMissingFirstRestart(t *testing.T) {
	b := NewBlockBuilder(128)
	b.Add([]byte("key"), []byte("value"))
	encoded := b.Finish()
	raw := encoded[:len(encoded)-4]
	missing := append([]byte(nil), raw[:len(raw)-8]...)
	missing = binary.LittleEndian.AppendUint32(missing, 0)
	shifted := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint32(shifted[len(shifted)-8:], 1)
	for _, data := range [][]byte{missing, shifted} {
		if err := NewBlockReader(data).NewIterator().Err(); err == nil {
			t.Fatal("block silently omitted data preceding its restart array")
		}
	}
}

func FuzzDecodeManifest(f *testing.F) {
	f.Add(encodeManifest(manifestFixture()))
	f.Add([]byte{})
	f.Add([]byte("MANI"))
	f.Fuzz(func(t *testing.T, data []byte) { _, _ = decodeManifest(data) })
}

func FuzzBlockIterator(f *testing.F) {
	b := NewBlockBuilder(128)
	b.Add([]byte("a"), []byte("one"))
	b.Add([]byte("b"), []byte("two"))
	data := b.Finish()
	f.Add(data[:len(data)-4], []byte("b"))
	f.Add([]byte{}, []byte{})
	f.Fuzz(func(t *testing.T, data, key []byte) {
		if len(data) > 1<<20 || len(key) > 1<<16 {
			return
		}
		it := NewBlockReader(data).NewIterator()
		it.Seek(key)
		it.Next()
		it.Prev()
		it.SeekToLast()
		it.Prev()
	})
}
