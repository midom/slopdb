package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestCompactionOutputTargetPreservesVersions(t *testing.T) {
	dir := t.TempDir()
	options := DefaultOptions()
	options.BaseLevelSize = 128
	options.TargetFileSize = 16 << 10
	options.CompressionType = NoCompression
	options.CompactionL0Trigger = 100
	options.DisableWAL = true
	l, err := NewLSMTree(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	first := bytes.Repeat([]byte("a"), 8<<10)
	second := bytes.Repeat([]byte("b"), 8<<10)
	for i := range 6 {
		if err := l.Put([]byte(fmt.Sprintf("k%d", i)), first); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := l.Snapshot()
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		if err := l.Put([]byte(fmt.Sprintf("k%d", i)), second); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.CompactRange(); err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	bottom := append([]*FileMetaData(nil), l.levels[maxLevels-1]...)
	l.mu.Unlock()
	if len(bottom) != 6 {
		t.Fatalf("expected one two-version key per compaction output, got %d files", len(bottom))
	}
	for i, file := range bottom {
		key := []byte(fmt.Sprintf("k%d", i))
		if !bytes.Equal(file.Smallest.UserKey, key) || !bytes.Equal(file.Largest.UserKey, key) {
			t.Fatalf("unexpected file bounds for %s: %q to %q", key, file.Smallest.UserKey, file.Largest.UserKey)
		}
		got, found, err := l.GetAt(key, snapshot)
		if err != nil || !found || !bytes.Equal(got, first) {
			t.Fatalf("snapshot lost %s: found=%v err=%v", key, found, err)
		}
	}
	l.ReleaseSnapshot(snapshot)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewLSMTree(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for i := range 6 {
		key := []byte(fmt.Sprintf("k%d", i))
		got, found, err := reopened.GetAt(key, ^uint64(0))
		if err != nil || !found || !bytes.Equal(got, second) {
			t.Fatalf("reopened database lost %s: found=%v err=%v", key, found, err)
		}
	}
}

func TestCompactionRemovesCompletedOutputOnLaterFailure(t *testing.T) {
	options := DefaultOptions()
	options.TargetFileSize = 1
	options.DisableWAL = true
	l, err := NewLSMTree(t.TempDir(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	for _, key := range []string{"a", "b"} {
		if err := l.Put([]byte(key), bytes.Repeat([]byte("v"), 8192)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	l.mu.Lock()
	inputs := append([]*FileMetaData(nil), l.levels[0]...)
	next := l.fileNum
	l.fileNum = math.MaxUint64 - 1
	l.mu.Unlock()
	_, err = l.buildCompaction(inputs, 2, 1, false)
	l.mu.Lock()
	l.fileNum = next
	l.mu.Unlock()
	if !errors.Is(err, ErrFileNumbersExhausted) {
		t.Fatalf("expected output reservation to fail: %v", err)
	}
	files, err := filepath.Glob(filepath.Join(l.dir, "*.sst"))
	if err != nil || len(files) != 1 || filepath.Base(files[0]) != fmt.Sprintf("%d.sst", inputs[0].Number) {
		t.Fatalf("failed compaction changed physical input inventory: %v (%v)", files, err)
	}
}

func BenchmarkCompactionStreamingHeap(b *testing.B) {
	for _, mib := range []int{8, 64} {
		b.Run(fmt.Sprintf("%dMiB", mib), func(b *testing.B) {
			options := DefaultOptions()
			options.TargetFileSize = int64(2*mib) << 20
			options.CompressionType = NoCompression
			options.DisableWAL = true
			l, err := NewLSMTree(b.TempDir(), options)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = l.Close() })
			writer, err := l.newTableOutput(0)
			if err != nil {
				b.Fatal(err)
			}
			value := make([]byte, 3<<10)
			total := mib << 20
			var key [8]byte
			for i := 0; i < total/len(value); i++ {
				binary.BigEndian.PutUint64(key[:], uint64(i))
				if err := writer.Add(InternalKey{UserKey: key[:], SeqNum: 1, OpType: kTypeValue}, value); err != nil {
					writer.discard()
					b.Fatal(err)
				}
			}
			input, err := l.finishTableOutput(writer)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(total))
			b.ReportAllocs()
			var peak uint64
			for b.Loop() {
				b.StopTimer()
				runtime.GC()
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				before := mem.HeapAlloc
				done, sampled := make(chan struct{}), make(chan uint64, 1)
				go func() {
					timer := time.NewTicker(time.Millisecond)
					defer timer.Stop()
					var highest uint64
					for {
						var current runtime.MemStats
						runtime.ReadMemStats(&current)
						if current.HeapAlloc > before {
							highest = max(highest, current.HeapAlloc-before)
						}
						select {
						case <-done:
							sampled <- highest
							return
						case <-timer.C:
						}
					}
				}()
				b.StartTimer()
				output, err := l.buildCompaction([]*FileMetaData{input}, 1, 1, false)
				close(done)
				b.StopTimer()
				peak = max(peak, <-sampled)
				if err != nil || len(output) != 1 {
					b.Fatalf("compaction outputs=%d: %v", len(output), err)
				}
				for _, file := range output {
					l.tableCache.evict(file.Number)
					if err := os.Remove(filepath.Join(l.dir, fmt.Sprintf("%d.sst", file.Number))); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(peak), "peak-heap-B")
			if mib == 64 && peak >= uint64(total/2) {
				b.Fatalf("retained heap grew with value payload: peak=%d payload=%d", peak, total)
			}
		})
	}
}
