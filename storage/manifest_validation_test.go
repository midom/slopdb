package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestLiveFileNumberExhaustionDoesNotWrap(t *testing.T) {
	options := DefaultOptions()
	options.DisableWAL = true
	tree, err := NewLSMTree(t.TempDir(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tree.Close() })
	if err := tree.Put([]byte("kept"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	tree.mu.Lock()
	tree.fileNum = math.MaxUint64
	tree.mu.Unlock()
	if err := tree.Flush(); !errors.Is(err, ErrFileNumbersExhausted) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(tree.dir, "0.sst")); !os.IsNotExist(err) {
		t.Fatal("file allocator wrapped", err)
	}
}

func TestSSTableWriterRejectsInvalidKeysWithoutChangingState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.sst")
	writer, err := NewSSTableWriter(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	if err := writer.Add(InternalKey{UserKey: []byte("b"), SeqNum: 1, OpType: kTypeValue}, []byte("kept")); err != nil {
		t.Fatal(err)
	}
	for _, key := range []InternalKey{{UserKey: []byte("a"), SeqNum: 1, OpType: kTypeValue}, {UserKey: []byte("c"), SeqNum: 1 << 56, OpType: kTypeValue}, {UserKey: []byte("c"), SeqNum: 2, OpType: 255}} {
		if err := writer.Add(key, []byte("invalid")); err == nil {
			t.Fatal("invalid key accepted", key)
		}
	}
	if err := writer.Add(InternalKey{UserKey: []byte("c"), SeqNum: 2, OpType: kTypeValue}, []byte("also kept")); err != nil {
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
	got, found, err := reader.Get([]byte("b"))
	if err != nil || !found || string(got) != "kept" {
		t.Fatal(string(got), found, err)
	}
}

func TestRecoveryRejectsOverflowingWALSequence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "WAL-1.log")
	writer, err := NewWalWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.AddRecord(EncodeWALRecord(kTypeValue, []byte("invalid"), []byte("value"), 1<<56)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := NewLSMTree(dir, nil)
	if tree != nil {
		_ = tree.Close()
	}
	if err == nil {
		t.Fatal("overflowing sequence recovered")
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("failed recovery changed WAL evidence", err)
	}
}

func manifestFixture() [maxLevels][]*FileMetaData {
	var levels [maxLevels][]*FileMetaData
	levels[0] = []*FileMetaData{{Number: 1, FileSize: 4096, Smallest: InternalKey{UserKey: []byte("a"), SeqNum: 2, OpType: kTypeValue}, Largest: InternalKey{UserKey: []byte("z"), SeqNum: 1, OpType: kTypeValue}}}
	return levels
}

func TestManifestRejectsInvalidFileMetadata(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*FileMetaData)
	}{
		{"zero_number", func(f *FileMetaData) { f.Number = 0 }},
		{"exhausted_number", func(f *FileMetaData) { f.Number = math.MaxUint64 }},
		{"zero_size", func(f *FileMetaData) { f.FileSize = 0 }},
		{"reversed_bounds", func(f *FileMetaData) { f.Smallest, f.Largest = f.Largest, f.Smallest }},
		{"unknown_operation", func(f *FileMetaData) { f.Smallest.OpType = 255 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			levels := manifestFixture()
			tc.change(levels[0][0])
			if _, err := decodeManifest(encodeManifest(levels)); err == nil {
				t.Fatal("invalid manifest metadata accepted")
			}
		})
	}
	levels := manifestFixture()
	levels[1] = levels[0]
	if _, err := decodeManifest(encodeManifest(levels)); err == nil {
		t.Error("duplicate file IDs accepted")
	}
	if _, err := decodeManifest(append(encodeManifest(manifestFixture()), 42)); err == nil {
		t.Error("trailing bytes accepted")
	}
}

func TestManifestDetectsChangedMetadata(t *testing.T) {
	data := encodeManifest(manifestFixture())
	data[24] ^= 1 // File size remains syntactically valid, but its checksum changes.
	if _, err := decodeManifest(data); err == nil {
		t.Fatal("manifest metadata corruption was not detected")
	}
}

func TestManifestLegacyFormat(t *testing.T) {
	data := binary.LittleEndian.AppendUint32(nil, manifestMagic)
	data = binary.LittleEndian.AppendUint32(data, 1)
	data = binary.LittleEndian.AppendUint32(data, maxLevels)
	for i := 0; i < maxLevels; i++ {
		data = binary.LittleEndian.AppendUint32(data, 0)
	}
	if _, err := decodeManifest(data); err != nil {
		t.Fatal("legacy manifest rejected", err)
	}
}

func TestLegacyManifestDataSurvivesUpgrade(t *testing.T) {
	dir := t.TempDir()
	writer, err := NewSSTableWriter(filepath.Join(dir, "1.sst"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	key := InternalKey{UserKey: []byte("legacy"), SeqNum: 1, OpType: kTypeValue}
	if err := writer.Add(key, []byte("original")); err != nil {
		t.Fatal(err)
	}
	meta, err := writer.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	// Encode the historical layout directly, without the current encoder or CRC.
	data := binary.LittleEndian.AppendUint32(nil, manifestMagic)
	data = binary.LittleEndian.AppendUint32(data, 1)
	data = binary.LittleEndian.AppendUint32(data, maxLevels)
	data = binary.LittleEndian.AppendUint32(data, 1)
	data = binary.LittleEndian.AppendUint64(data, 1)
	data = binary.LittleEndian.AppendUint64(data, meta.FileSize)
	for i := 0; i < 2; i++ {
		encoded := EncodeInternalKey(key)
		data = binary.AppendUvarint(data, uint64(len(encoded)))
		data = append(data, encoded...)
	}
	for i := 1; i < maxLevels; i++ {
		data = binary.LittleEndian.AppendUint32(data, 0)
	}
	if err := os.WriteFile(filepath.Join(dir, "MANIFEST"), data, 0600); err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 2; pass++ {
		tree, err := NewLSMTree(dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tree.Close() })
		value, found, err := tree.Get([]byte("legacy"))
		if err != nil || !found || string(value) != "original" {
			t.Fatal("legacy data lost", string(value), found, err)
		}
		if _, err := tree.CheckIntegrity(context.Background()); err != nil {
			t.Fatal("valid legacy/upgraded manifest failed integrity verification", err)
		}
		if pass == 0 {
			if err := tree.Put([]byte("new"), []byte("added")); err != nil {
				t.Fatal(err)
			}
		} else if value, found, err := tree.Get([]byte("new")); err != nil || !found || string(value) != "added" {
			t.Fatal("new data lost", string(value), found, err)
		}
		if err := tree.Close(); err != nil {
			t.Fatal(err)
		}
	}
	upgraded, err := os.ReadFile(filepath.Join(dir, "MANIFEST"))
	if err != nil || len(upgraded) < 8 || binary.LittleEndian.Uint32(upgraded[4:8]) != manifestVersion {
		t.Fatal("legacy manifest was not upgraded", err)
	}
}

func TestStorageRejectsExhaustedFileNumbers(t *testing.T) {
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "MANIFEST"), encodeManifest([maxLevels][]*FileMetaData{}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "18446744073709551615.sst"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	tree, err := NewLSMTree(directory, nil)
	if tree != nil {
		_ = tree.Close()
	}
	if err == nil {
		t.Fatal("exhausted file allocator wrapped instead of rejecting open")
	}
}

func TestStorageRejectsSequenceOverflowAtomically(t *testing.T) {
	directory := t.TempDir()
	tree, err := NewLSMTree(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tree.Close() })
	tree.mu.Lock()
	tree.seqNum = (1 << 56) - 2
	tree.published.Store(tree.seqNum)
	tree.mu.Unlock()
	if err := tree.WriteBatch([]Mutation{{Key: []byte("a"), Value: []byte("one")}, {Key: []byte("b"), Value: []byte("two")}}); err == nil {
		t.Fatal("overflowing batch accepted")
	}
	if _, found, err := tree.Get([]byte("a")); err != nil || found {
		t.Fatal("failed batch published data", found, err)
	}
	if err := tree.Put([]byte("last"), []byte("valid")); err != nil {
		t.Fatal(err)
	}
	if err := tree.Put([]byte("overflow"), []byte("invalid")); err == nil {
		t.Fatal("exhausted sequence accepted")
	}
	if err := tree.Close(); err != nil {
		t.Fatal(err)
	}
	tree, err = NewLSMTree(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := tree.Get([]byte("last"))
	if err != nil || !found || string(got) != "valid" {
		t.Fatal(string(got), found, err)
	}
}
