//go:build unix

package storage

import (
	"path/filepath"
	"testing"
)

func TestDirectSSTableGetsReleaseCachedBlockPins(t *testing.T) {
	path := filepath.Join(t.TempDir(), "direct.sst")
	writer, err := NewSSTableWriter(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	if err := writer.Add(InternalKey{UserKey: []byte("row"), SeqNum: 1, OpType: kTypeValue}, []byte("kept value")); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenSSTable(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	cache := newBlockCacheWithMemory(blockCacheShards*4096, BlockCacheLRU, BlockCacheMmap)
	t.Cleanup(cache.close)
	reader.blocks = cache
	var held []byte
	for i := 0; i < 32; i++ {
		value, found, err := reader.Get([]byte("row"))
		if err != nil || !found || string(value) != "kept value" {
			t.Fatal(string(value), found, err)
		}
		held = value
	}
	if mapped, _, failures := cache.arenaStatistics(); mapped == 0 || failures != 0 {
		t.Fatal("fixture did not use cache mapping", mapped, failures)
	}
	cache.close()
	if mapped, used, _ := cache.arenaStatistics(); mapped != 0 || used != 0 {
		t.Fatal("direct reads retained off-heap block pins", mapped, used)
	}
	if string(held) != "kept value" {
		t.Fatal("public result lost its ownership")
	}
}
