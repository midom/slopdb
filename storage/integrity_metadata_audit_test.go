package storage

import (
	"context"
	"path/filepath"
	"testing"
)

func TestIntegrityCrossChecksPersistedTableMetadata(t *testing.T) {
	for _, kind := range []string{"table_bounds", "sequence", "manifest_bounds"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			tree, err := NewLSMTree(dir, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := tree.Close(); err != nil {
				t.Fatal(err)
			}
			writer, err := NewSSTableWriter(filepath.Join(dir, "100.sst"), nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = writer.Close() })
			if err := writer.Add(InternalKey{UserKey: []byte("row"), SeqNum: 1, OpType: kTypeValue}, []byte("payload")); err != nil {
				t.Fatal(err)
			}
			if kind == "table_bounds" {
				writer.firstKey.UserKey = []byte("wrong")
				writer.lastKey.UserKey = []byte("wrong")
			} else if kind == "sequence" {
				writer.maxSeq = 99
			}
			metadata, err := writer.Finish()
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			metadata.Number = 100
			if kind == "manifest_bounds" {
				metadata.Smallest.UserKey = []byte("other")
			}
			var levels [maxLevels][]*FileMetaData
			levels[0] = []*FileMetaData{&metadata}
			if err := writeManifestFile(dir, levels, 101); err != nil {
				t.Fatal(err)
			}
			tree, err = NewLSMTree(dir, nil)
			if err != nil {
				if kind == "manifest_bounds" {
					return
				}
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tree.Close() })
			if kind == "manifest_bounds" {
				t.Fatal("startup trusted manifest bounds inconsistent with the SSTable")
			}
			if _, err := tree.CheckIntegrity(context.Background()); err == nil {
				t.Fatal("checksum-valid metadata contradicts the table's data", kind)
			}
		})
	}
}
