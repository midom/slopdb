package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
)

type failingIter struct {
	err error
}

func (f *failingIter) Valid() bool      { return false }
func (f *failingIter) Next()            {}
func (f *failingIter) Prev()            {}
func (f *failingIter) Seek([]byte)      {}
func (f *failingIter) Key() InternalKey { return InternalKey{} }
func (f *failingIter) Value() []byte    { return nil }
func (f *failingIter) Close()           {}
func (f *failingIter) Err() error       { return f.err }

func TestBoundedIteratorPropagatesErrors(t *testing.T) {
	want := errors.New("corrupt data block")
	it := BoundIterator(&failingIter{err: want}, []byte("a"), []byte("z"))
	if got := IteratorError(it); !errors.Is(got, want) {
		t.Fatalf("IteratorError(boundedIterator) = %v, want %v", got, want)
	}
}

func TestNoWALRotationAfterWALDelete(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions()
	opt.WriteBufferSize = 1024
	opt.DisableWALSync = true
	l, err := NewLSMTree(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 600)
	for i := 0; i < 4; i++ {
		if err := l.Put([]byte(fmt.Sprintf("k%03d", i)), payload); err != nil {
			t.Fatalf("durable put %d: %v", i, err)
		}
	}
	if err := l.Flush(); err != nil {
		t.Fatalf("first flush: %v", err)
	}
	// Now write only NoWAL mutations until memtable rotates again.
	for i := 0; i < 8; i++ {
		err := l.WriteBatch([]Mutation{{
			Key:   []byte(fmt.Sprintf("\x03tmp%03d", i)),
			Value: payload,
			NoWAL: true,
		}})
		if err != nil {
			t.Fatalf("NoWAL write %d: %v", i, err)
		}
	}
	if err := l.Flush(); err != nil {
		t.Fatalf("flush after NoWAL rotation: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close after NoWAL rotation: %v", err)
	}
}

func TestEstimateRangeAndGetAtReleaseArenaPins(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions()
	opt.DisableWALSync = true
	opt.BlockCacheMemory = BlockCacheMmap
	opt.BlockCacheSize = 256 << 10
	l, err := NewLSMTree(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		if err := l.Put([]byte(fmt.Sprintf("key%04d", i)), []byte("value-payload-1234567890")); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := l.EstimateRange(context.Background(), nil, nil, math.MaxUint64); err != nil {
		t.Fatal(err)
	}
	// Also test SSTableReader.GetAt directly on a cached reader.
	l.mu.RLock()
	num := l.levels[0][0].Number
	l.mu.RUnlock()
	entry, err := l.tableCache.acquire(num)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := entry.reader.GetAt([]byte("key0050"), math.MaxUint64); err != nil || !found {
		l.tableCache.release(entry)
		t.Fatalf("GetAt failed: found=%v err=%v", found, err)
	}
	l.tableCache.release(entry)

	// Evict all cached blocks and verify arena has zero leaked live pins.
	l.tableCache.blocks.close()
	for i := range l.tableCache.blocks.shards {
		a := l.tableCache.blocks.shards[i].arena
		if a == nil {
			continue
		}
		a.mu.Lock()
		live := a.live
		a.mu.Unlock()
		if live != 0 {
			t.Fatalf("shard %d leaked %d live arena pins", i, live)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBlockCacheSmallBlocksEvictBeforeAllocate(t *testing.T) {
	bc := newBlockCacheWithMemory(64<<10, BlockCacheLRU, BlockCacheMmap)
	defer bc.close()
	payload := bytes.Repeat([]byte("a"), 64)
	// Insert many small blocks (64 bytes each); arena overhead per block is ~192 bytes.
	// Without evict-before-allocate, the 2*capacity arena fills up while used < capacity.
	for i := uint64(0); i < 1000; i++ {
		r := NewBlockReader(append(append([]byte{}, payload...), 0, 0, 0, 0))
		r.numRestarts = 0
		bc.addReader(blockCacheKey{table: 1, offset: i * 64}, r)
		r.release()
	}
	var totalSkips int64
	for i := range bc.shards {
		totalSkips += bc.shards[i].admissionSkips.Load()
	}
	if totalSkips > 0 {
		t.Fatalf("expected 0 admission skips for small blocks, got %d", totalSkips)
	}
}

func TestBlockAndSSTableIteratorPrevDoesNotWrapBOF(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "1.sst")
	opt := DefaultOptions()
	opt.BlockSize = 64
	w, err := NewSSTableWriter(path, opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		k := InternalKey{UserKey: []byte(fmt.Sprintf("k%03d", i)), SeqNum: uint64(i + 1), OpType: kTypeValue}
		if err := w.Add(k, []byte("val")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := OpenSSTable(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	it := r.NewIterator()
	defer it.Close()
	if !it.Valid() {
		t.Fatal("expected valid iterator at first key")
	}
	it.Prev()
	if it.Valid() {
		t.Fatalf("expected invalid iterator after Prev at BOF, got %q", it.Key().UserKey)
	}
	it.Prev()
	if it.Valid() {
		t.Fatalf("second Prev at BOF wrapped to %q", it.Key().UserKey)
	}
}

func TestWALReplayRejectsTruncationInEarlierWAL(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions()
	w1, err := NewWalWriter(filepath.Join(dir, "WAL-1.log"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w1.AddRecord(EncodeWALRecord(kTypeValue, []byte("a"), []byte("1"), 1)); err != nil {
		t.Fatal(err)
	}
	if err := w1.Close(); err != nil {
		t.Fatal(err)
	}
	// Truncate WAL-1.log mid-record.
	raw, err := os.ReadFile(filepath.Join(dir, "WAL-1.log"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "WAL-1.log"), raw[:len(raw)-2], 0644); err != nil {
		t.Fatal(err)
	}
	w2, err := NewWalWriter(filepath.Join(dir, "WAL-2.log"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w2.AddRecord(EncodeWALRecord(kTypeValue, []byte("b"), []byte("2"), 2)); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	if l, err := NewLSMTree(dir, opt); err == nil {
		_ = l.Close()
		t.Fatal("expected WAL replay to fail on truncated non-final WAL-1.log")
	}
}

func TestWALRecoveryIgnoresOnlyNewestZeroSuffix(t *testing.T) {
	for _, mode := range []string{"latest", "earlier", "before-record"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "WAL-1.log")
			writer, err := NewWalWriter(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.AddRecord(EncodeWALRecord(kTypeValue, []byte("a"), []byte("kept"), 1)); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			tail := make([]byte, kBlockSize)
			if mode == "before-record" {
				tail[len(tail)-1] = 1
			}
			file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = file.Write(tail)
			if err = errors.Join(err, file.Close()); err != nil {
				t.Fatal(err)
			}
			if mode == "earlier" {
				if err := os.WriteFile(filepath.Join(dir, "WAL-2.log"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			tree, err := NewLSMTree(dir, DefaultOptions())
			if tree != nil {
				defer tree.Close()
			}
			if mode != "latest" {
				if err == nil {
					t.Fatal("expected corruption to remain fatal")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			value, ok, err := tree.Get([]byte("a"))
			if err != nil || !ok || string(value) != "kept" {
				t.Fatalf("valid WAL prefix was lost: %q %t %v", value, ok, err)
			}
		})
	}
}

func TestCompactionDropsBottomTombstonesAndRangeTombstones(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions()
	opt.DisableWALSync = true
	l, err := NewLSMTree(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	for i := 0; i < 50; i++ {
		if err := l.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := l.Delete([]byte("k000")); err != nil {
		t.Fatal(err)
	}
	if err := l.DeleteRange([]byte("k001"), []byte("k040")); err != nil {
		t.Fatal(err)
	}
	if err := l.CompactRange(); err != nil {
		t.Fatal(err)
	}
	// After bottom-level full compaction with no active snapshots, tombstones and
	// range tombstones should be reclaimed.
	l.mu.RLock()
	for lv, files := range l.levels {
		for _, f := range files {
			if f.hasRangeDeletes || len(f.rangeDeletes) > 0 {
				l.mu.RUnlock()
				t.Fatalf("level %d file %d still retains range tombstones after full compaction", lv, f.Number)
			}
		}
	}
	l.mu.RUnlock()
	// Verify surviving keys k040..k049 are intact and deleted keys are gone.
	for i := 0; i < 50; i++ {
		k := []byte(fmt.Sprintf("k%03d", i))
		_, found, err := l.Get(k)
		if err != nil {
			t.Fatal(err)
		}
		want := i >= 40
		if found != want {
			t.Fatalf("key %s: found=%v want=%v", k, found, want)
		}
	}
}

func TestMaxOpenFilesEnforcedAcrossManySSTables(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions()
	opt.DisableWALSync = true
	opt.MaxOpenFiles = 4
	opt.CompactionL0Trigger = 100
	l, err := NewLSMTree(dir, opt)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	for i := 0; i < 20; i++ {
		if err := l.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := l.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 20; i++ {
		if _, found, err := l.Get([]byte(fmt.Sprintf("k%03d", i))); err != nil || !found {
			t.Fatalf("get k%03d: found=%v err=%v", i, found, err)
		}
	}
	cached := 0
	for i := range l.tableCache.shards {
		s := &l.tableCache.shards[i]
		s.mu.Lock()
		cached += len(s.entries)
		s.mu.Unlock()
	}
	if cached > opt.MaxOpenFiles {
		t.Fatalf("tableCache cached %d entries, exceeds MaxOpenFiles=%d", cached, opt.MaxOpenFiles)
	}
}
