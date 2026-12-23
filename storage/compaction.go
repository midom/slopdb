package storage

import (
	"bytes"
	"container/heap"
	"fmt"
	"os"
	"path/filepath"
	"sort"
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

// Use the current view's sorted ranges to choose a disjoint job without
// scanning the full destination for every possible source file.
func (l *LSMTree) availableCompactionInputsLocked(level int) []*FileMetaData {
	source := l.levels[level]
	if len(source) == 0 {
		return nil
	}
	available := func(inputs []*FileMetaData) []*FileMetaData {
		for _, f := range inputs {
			if l.compacting[f.Number] {
				return nil
			}
		}
		return inputs
	}
	destination := l.levels[level+1]
	if level == 0 {
		return available(l.compactionInputsForLocked(level, 0))
	}
	for _, files := range [][]*FileMetaData{source, destination} {
		for _, f := range files {
			if f.hasRangeDeletes {
				return available(l.compactionInputsForLocked(level, 0))
			}
		}
	}
	if l.view != nil && l.view.ordered[level+1] {
		files := l.view.levels[level+1]
		var best *FileMetaData
		var start, end int
		bestCost := ^uint64(0)
		for _, f := range source {
			if l.compacting[f.Number] {
				continue
			}
			lo := sort.Search(len(files), func(i int) bool {
				return bytes.Compare(files[i].meta.Largest.UserKey, f.Smallest.UserKey) >= 0
			})
			hi := lo
			cost := f.FileSize
			for hi < len(files) && bytes.Compare(files[hi].meta.Smallest.UserKey, f.Largest.UserKey) <= 0 {
				if l.compacting[files[hi].meta.Number] {
					cost = ^uint64(0)
					break
				}
				cost += files[hi].meta.FileSize
				hi++
			}
			if cost < bestCost {
				best, bestCost, start, end = f, cost, lo, hi
			}
		}
		if best == nil {
			return nil
		}
		inputs := make([]*FileMetaData, 1, end-start+1)
		inputs[0] = best
		for _, slot := range files[start:end] {
			inputs = append(inputs, slot.meta)
		}
		return inputs
	}
	var best []*FileMetaData
	bestCost := ^uint64(0)
	for i, f := range source {
		if l.compacting[f.Number] {
			continue
		}
		inputs := available(l.compactionInputsForLocked(level, i))
		if inputs == nil {
			continue
		}
		var cost uint64
		for _, f := range inputs {
			cost += f.FileSize
		}
		if cost < bestCost {
			best, bestCost = inputs, cost
		}
	}
	return best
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
	return l.buildCompactionOutput(inputs, oldest, level, dropTombstones, false)
}

func (l *LSMTree) buildCompactionOutput(inputs []*FileMetaData, oldest uint64, level int, dropTombstones, singleOutput bool) (output []*FileMetaData, err error) {
	var entries []*cacheEntry
	var iterators []*SSTableIterator
	var writer *tableOutput
	defer func() {
		for _, it := range iterators {
			it.Close()
		}
		for _, entry := range entries {
			l.tableCache.release(entry)
		}
		if err != nil {
			if writer != nil {
				writer.discard()
			}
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
		it := entry.reader.newIterator(true, false, true)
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
	target := l.opt.TargetFileSize
	finish := func() error {
		meta, err := l.finishTableOutput(writer)
		writer = nil
		if err != nil {
			return err
		}
		output = append(output, meta)
		return nil
	}
	var versions retainedVersions
	for h.Len() > 0 {
		it := h[0]
		key := it.Key()
		if writer != nil && !singleOutput && writer.offset >= uint64(target) && versions.newUserKey(key.UserKey) {
			if err := finish(); err != nil {
				return output, err
			}
		}
		if versions.keep(key, oldest) && keepCompactionEntry(key, oldest, dropTombstones, rangeDeletedAt) {
			if writer == nil {
				writer, err = l.newTableOutput(level)
				if err != nil {
					return output, err
				}
			}
			// Add copies the value before advancing releases or reuses its block.
			if err := writer.Add(key, it.value); err != nil {
				return output, err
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
	if writer != nil {
		if e := finish(); e != nil {
			return output, e
		}
	}
	return output, nil
}

func keepCompactionEntry(key InternalKey, oldest uint64, dropTombstones bool, rangeDeletedAt func([]byte, uint64) bool) bool {
	if key.SeqNum > oldest {
		return true
	}
	if key.OpType == kTypeRangeDelete {
		return !dropTombstones
	}
	return (!dropTombstones || key.OpType != kTypeDelete) && !rangeDeletedAt(key.UserKey, key.SeqNum)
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
