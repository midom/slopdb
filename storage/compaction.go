package storage

import (
	"bytes"
	"container/heap"
	"fmt"
	"os"
	"path/filepath"
)

// Compact one higher-level file and its overlapping destination files instead
// of rewriting the entire destination level. Range tombstones can extend past
// a file's largest key, so preserve the full-level policy when they are present.
func (l *LSMTree) compactionInputsLocked(level int) []*FileMetaData {
	return l.compactionInputsForLocked(level, 0)
}
func (l *LSMTree) compactionInputsForLocked(level, start int) []*FileMetaData {
	source, destination := l.levels[level], l.levels[level+1]
	for _, files := range [][]*FileMetaData{source, destination} {
		for _, f := range files {
			if f.hasRangeDeletes {
				return append(append([]*FileMetaData(nil), source...), destination...)
			}
		}
	}
	if level > 0 {
		source = source[start : start+1]
	}
	inputs := append([]*FileMetaData(nil), source...)
	smallest, largest := source[0].Smallest.UserKey, source[0].Largest.UserKey
	for _, f := range source[1:] {
		if bytes.Compare(f.Smallest.UserKey, smallest) < 0 {
			smallest = f.Smallest.UserKey
		}
		if bytes.Compare(f.Largest.UserKey, largest) > 0 {
			largest = f.Largest.UserKey
		}
	}
	for _, f := range destination {
		if bytes.Compare(f.Largest.UserKey, smallest) >= 0 && bytes.Compare(f.Smallest.UserKey, largest) <= 0 {
			inputs = append(inputs, f)
		}
	}
	return inputs
}

type rawTableHeap []*SSTableIterator

func (h rawTableHeap) Len() int           { return len(h) }
func (h rawTableHeap) Less(i, j int) bool { return h[i].Key().Compare(h[j].Key()) < 0 }
func (h rawTableHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *rawTableHeap) Push(v any)        { *h = append(*h, v.(*SSTableIterator)) }
func (h *rawTableHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return last
}

// hasLowerOverlapLocked reports whether any level strictly below destination
// could contain keys overlapping inputs (including range-tombstone spans).
// When false, tombstones at or below the oldest snapshot can be dropped safely.
func (l *LSMTree) hasLowerOverlapLocked(destination int, inputs []*FileMetaData) bool {
	if destination >= maxLevels-1 {
		return false
	}
	var smallest, largest []byte
	haveBounds := false
	include := func(lo, hi []byte) {
		if !haveBounds {
			smallest, largest = lo, hi
			haveBounds = true
			return
		}
		if bytes.Compare(lo, smallest) < 0 {
			smallest = lo
		}
		if bytes.Compare(hi, largest) > 0 {
			largest = hi
		}
	}
	for _, f := range inputs {
		include(f.Smallest.UserKey, f.Largest.UserKey)
		for _, rd := range f.rangeDeletes {
			if len(rd.Value) > 0 && bytes.Compare(rd.Key.UserKey, rd.Value) < 0 {
				include(rd.Key.UserKey, rd.Value)
			}
		}
	}
	if !haveBounds {
		return false
	}
	for lv := destination + 1; lv < maxLevels; lv++ {
		for _, f := range l.levels[lv] {
			if f.hasRangeDeletes {
				return true
			}
			if bytes.Compare(f.Largest.UserKey, smallest) >= 0 && bytes.Compare(f.Smallest.UserKey, largest) <= 0 {
				return true
			}
		}
	}
	return false
}

// Merge sorted raw entries, including tombstones, with bounded output buffers.
// The normal user iterator hides old versions and tombstones and cannot be used
// here. The caller holds no storage mutex during reads, compression or file sync.
func (l *LSMTree) buildCompaction(inputs []*FileMetaData, oldest uint64, level int, dropTombstones bool) (output []*FileMetaData, err error) {
	var entries []*cacheEntry
	var iterators []*SSTableIterator
	defer func() {
		for _, it := range iterators {
			it.Close()
		}
		for _, entry := range entries {
			l.tableCache.release(entry)
		}
		if err != nil {
			for _, f := range output {
				l.tableCache.evict(f.Number)
				os.Remove(filepath.Join(l.dir, fmt.Sprintf("%d.sst", f.Number)))
			}
		}
	}()
	var h rawTableHeap
	var olderRanges []KeyValue
	for _, f := range inputs {
		entry, e := l.tableCache.acquire(f.Number)
		if e != nil {
			return output, e
		}
		entries = append(entries, entry)
		for _, rd := range entry.reader.rangeDeletes {
			if rd.Key.SeqNum <= oldest && len(rd.Value) > 0 && bytes.Compare(rd.Key.UserKey, rd.Value) < 0 {
				olderRanges = append(olderRanges, rd)
			}
		}
		it := entry.reader.newIterator(true, false, false)
		iterators = append(iterators, it)
		if e := it.Err(); e != nil {
			return output, e
		}
		if it.Valid() {
			h = append(h, it)
		}
	}
	rangeDeletedAt := func(userKey []byte, seq uint64) bool {
		for _, rd := range olderRanges {
			if rd.Key.SeqNum > seq && bytes.Compare(userKey, rd.Key.UserKey) >= 0 && bytes.Compare(userKey, rd.Value) < 0 {
				return true
			}
		}
		return false
	}
	heap.Init(&h)
	// File size stays bounded even in large levels. Never split a user key's
	// versions across files, so point and snapshot reads retain their ordering.
	target := l.opt.BaseLevelSize * 1024 * 1024
	var chunk []KeyValue
	var size int64
	flush := func() error {
		l.mu.Lock()
		meta, e := l.writeTableLocked(chunk, level)
		l.mu.Unlock()
		if e != nil {
			return e
		}
		output = append(output, meta)
		chunk = chunk[:0]
		size = 0
		return nil
	}
	var key []byte
	var prevKey InternalKey
	havePrev := false
	below := false
	for h.Len() > 0 {
		it := h[0]
		kv := KeyValue{Key: it.Key(), Value: it.Value()}
		if !bytes.Equal(key, kv.Key.UserKey) {
			if size >= target && len(chunk) > 0 {
				if e := flush(); e != nil {
					return output, e
				}
			}
			key = kv.Key.UserKey
			below = false
			havePrev = false
		}
		duplicate := havePrev && prevKey.SeqNum == kv.Key.SeqNum && prevKey.OpType == kv.Key.OpType
		if !duplicate {
			prevKey = kv.Key
			havePrev = true
			if kv.Key.OpType == kTypeRangeDelete {
				if !dropTombstones || kv.Key.SeqNum > oldest {
					chunk = append(chunk, kv)
					size += int64(len(kv.Key.UserKey) + len(kv.Value) + 48)
				}
			} else if kv.Key.SeqNum > oldest {
				chunk = append(chunk, kv)
				size += int64(len(kv.Key.UserKey) + len(kv.Value) + 48)
			} else if !below {
				below = true
				if !rangeDeletedAt(kv.Key.UserKey, kv.Key.SeqNum) && (!dropTombstones || kv.Key.OpType != kTypeDelete) {
					chunk = append(chunk, kv)
					size += int64(len(kv.Key.UserKey) + len(kv.Value) + 48)
				}
			}
		}
		it.Next()
		if e := it.Err(); e != nil {
			return output, e
		}
		if it.Valid() {
			heap.Fix(&h, 0)
		} else {
			heap.Pop(&h)
			it.Close()
		}
	}
	if len(chunk) > 0 {
		if e := flush(); e != nil {
			return output, e
		}
	}
	return output, nil
}

// Manual full compaction merges every level in one pass. This includes existing
// bottom files and disjoint upper files, so output packing cannot depend on the
// sequence of earlier incremental promotions. writerMu and the manual compaction
// gate prevent new SSTables being installed while the full input is processed.
func (l *LSMTree) compactAllFilesToBottomLocked() error {
	var inputs []*FileMetaData
	for _, files := range l.levels {
		inputs = append(inputs, files...)
	}
	if len(inputs) == 0 {
		return nil
	}
	oldest := l.oldestSnapshotLocked()
	l.mu.Unlock()
	output, err := l.buildCompaction(inputs, oldest, maxLevels-1, true)
	l.mu.Lock()
	if err != nil {
		return err
	}
	return l.installCompactionToLevelLocked(inputs, output, maxLevels-1)
}
