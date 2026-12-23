package storage

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCompactionChoosesFullerLevelAndConsolidatesL0(t *testing.T) {
	opt := DefaultOptions()
	opt.BaseLevelSize = 1
	opt.CompactionL0Trigger = 2
	l := &LSMTree{opt: opt, compacting: map[uint64]bool{}}
	file := func(n uint64, lo, hi string, size uint64) *FileMetaData {
		return &FileMetaData{Number: n, Smallest: InternalKey{UserKey: []byte(lo)}, Largest: InternalKey{UserKey: []byte(hi)}, FileSize: size}
	}
	l.levels[0] = []*FileMetaData{file(1, "a", "z", 1), file(2, "a", "z", 1)}
	l.levels[1] = []*FileMetaData{file(3, "b", "d", 8<<20), file(4, "m", "p", 8<<20)}
	for _, expected := range []uint64{3, 4} {
		level, batch := l.pickCompactionLocked()
		if level != 1 || len(batch) != 1 || batch[0].Number != expected {
			t.Fatalf("expected disjoint L1 job %d, got level %d / %v", expected, level, batch)
		}
		l.compacting[expected] = true
	}
	if level, _ := l.pickCompactionLocked(); level != -1 || len(l.intraL0InputsLocked()) != 2 {
		t.Fatal("blocked L1 promotion should leave an intra-L0 job available")
	}
}

func TestBackgroundCompactionBoundsL0WithConcurrentWriters(t *testing.T) {
	opt := DefaultOptions()
	opt.BaseLevelSize = 1
	opt.CompactionL0Trigger = 2
	opt.L0StopWritesTrigger = 5
	opt.MaxBackgroundJobs = 3
	opt.WriteBufferSize = 32 << 10
	opt.TargetFileSize = 32 << 10
	opt.CompressionType = NoCompression
	opt.DisableWAL = true
	l, err := NewLSMTree(t.TempDir(), opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	value := bytes.Repeat([]byte("x"), 2048)
	var group sync.WaitGroup
	for writer := range 4 {
		group.Go(func() {
			for row := range 192 {
				key := []byte(fmt.Sprintf("%04d:%d", row, writer))
				if err := l.Put(key, value); err != nil {
					t.Error(err)
					return
				}
				l.mu.Lock()
				files := len(l.levels[0])
				l.mu.Unlock()
				if files > opt.L0StopWritesTrigger {
					t.Errorf("automatic writes accumulated %d L0 files", files)
					return
				}
			}
		})
	}
	group.Wait()
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	for l.compactions != 0 {
		l.cond.Wait()
	}
	bottom, err := len(l.levels[2]), l.bgErr
	l.mu.Unlock()
	if err != nil || bottom == 0 {
		t.Fatalf("L1 did not drain into L2: %d tables, %v", bottom, err)
	}
	it := l.NewIterator()
	defer it.Close()
	rows := 0
	for ; it.Valid(); it.Next() {
		rows++
	}
	if err := IteratorError(it); rows != 768 || err != nil {
		t.Fatalf("compaction preserved %d rows: %v", rows, err)
	}
}

func TestCompactionTargetUsesEncodedBytes(t *testing.T) {
	opt := DefaultOptions()
	opt.TargetFileSize = 32 << 10
	opt.CompressionType = ZstdCompression
	opt.DisableWAL = true
	l, err := NewLSMTree(t.TempDir(), opt)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	value := bytes.Repeat([]byte("compressible"), 512)
	for i := range 120 {
		if err := l.Put([]byte(fmt.Sprintf("%04d", i)), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.CompactRange(); err != nil {
		t.Fatal(err)
	}
	bottom := l.Stats().Levels[maxLevels-1]
	if bottom.FileCount != 1 || bottom.TotalSize > opt.TargetFileSize {
		t.Fatalf("compressible rows should fit in one encoded output: %+v", bottom)
	}
}

func TestReadViewKeepsOpenReaderAcrossCacheEviction(t *testing.T) {
	l, err := NewLSMTree(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	key := []byte("key")
	if err := l.Put(key, []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	view, _ := l.acquireView()
	defer view.release()
	number := view.files[0].meta.Number
	first, err := view.acquireFile(number)
	if err != nil {
		t.Fatal(err)
	}
	view.releaseFile(first)
	l.tableCache.evict(number)
	if err := l.CompactRange(); err != nil {
		t.Fatal(err)
	}
	hits, misses := l.tableCache.Hits(), l.tableCache.Misses()
	entry, err := view.acquireFile(number)
	if err != nil || entry != first {
		t.Fatalf("view lost its pinned reader: %v", err)
	}
	defer view.releaseFile(entry)
	if value, ok, err := entry.reader.Get(key); err != nil || !ok || string(value) != "value" {
		t.Fatalf("retired reader lost its data: %q %v %v", value, ok, err)
	}
	if l.tableCache.Hits() != hits || l.tableCache.Misses() != misses {
		t.Fatal("pinned view still looked up the reader in the table cache")
	}
}

func BenchmarkSharedSSTableLookups(b *testing.B) {
	opt := DefaultOptions()
	opt.DisableWAL = true
	l, err := NewLSMTree(b.TempDir(), opt)
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	key := []byte("key")
	if err := l.Put(key, []byte("value")); err != nil {
		b.Fatal(err)
	}
	if err := l.Flush(); err != nil {
		b.Fatal(err)
	}
	if _, _, err := l.GetAt(key, ^uint64(0)); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var readers atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		reader := readers.Add(1)
		for pb.Next() {
			if value, ok, err := l.GetAtForReader(key, ^uint64(0), reader); err != nil || !ok || len(value) != 5 {
				b.Errorf("point lookup: %v, %v", ok, err)
				return
			}
		}
	})
}
