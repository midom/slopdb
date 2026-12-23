package storage

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync/atomic"
)

type viewFile struct {
	meta  *FileMetaData
	level int
}
type readView struct {
	levelBytes      [maxLevels]int64
	pointIndexBytes int64
	refs            atomic.Int64
	retired         atomic.Bool
	closed          atomic.Bool
	padding         [54]byte // isolate retirement flags from reader reference writes
	readerRefs      [snapshotReaderShards]readerViewRefs
	mem, imm        *MemTable
	tableSeq        uint64
	files           []viewFile
	levels          [][]viewFile
	rangeFiles      [][]viewFile
	ordered         []bool
	hasRanges       []bool
	openFiles       map[uint64]*atomic.Pointer[cacheEntry]
	cache           *tableCache
	lsm             *LSMTree
}

type readerViewRefs struct {
	count   atomic.Int64
	padding [56]byte
}

func (v *readView) release() {
	if v.refs.Add(-1) == 0 {
		v.closeIfUnused()
	}
}

func (v *readView) releaseReader(shard uint64) {
	v.readerRefs[shard].count.Add(-1)
	if v.retired.Load() {
		v.closeIfUnused()
	}
}

func (v *readView) acquireFile(number uint64) (*cacheEntry, error) {
	slot := v.openFiles[number]
	if slot != nil {
		if entry := slot.Load(); entry != nil {
			return entry, nil
		}
	}
	var entry *cacheEntry
	var err error
	if v.lsm != nil {
		entry, err = v.lsm.acquireViewFile(number)
	} else {
		entry, err = v.cache.acquire(number)
	}
	if err == nil && slot != nil && !slot.CompareAndSwap(nil, entry) {
		v.cache.release(entry)
		entry = slot.Load()
	}
	return entry, err
}

func (v *readView) releaseFile(entry *cacheEntry) {
	if v.openFiles[entry.number] == nil {
		v.cache.release(entry)
	}
}

func (v *readView) closeIfUnused() {
	if v.refs.Load() != 0 {
		return
	}
	for i := range v.readerRefs {
		if v.readerRefs[i].count.Load() != 0 {
			return
		}
	}
	if v.closed.CompareAndSwap(false, true) {
		for _, slot := range v.openFiles {
			if entry := slot.Load(); entry != nil {
				v.cache.release(entry)
			}
		}
		if v.lsm != nil {
			v.lsm.unpinViewFiles(v.files)
		}
	}
}

// Reader IDs select an independent registration lock and reference counter.
// Publication excludes all registrations, so retirement cannot free a view
// between loading its pointer and pinning it. Data reads hold no gate lock.
func (l *LSMTree) acquireViewForReader(reader uint64) (*readView, uint64, uint64) {
	index := reader & (snapshotReaderShards - 1)
	shard := &l.readerSnapshots[index]
	shard.mu.Lock()
	v, seq := l.view, l.published.Load()
	if v != nil {
		v.readerRefs[index].count.Add(1)
	}
	shard.mu.Unlock()
	return v, seq, index
}

// Callers serialize publishers with l.mu. Lock order agrees with the legacy
// view gate and snapshot registration; no reader takes viewMu under a shard.
func (l *LSMTree) replaceView(next *readView) *readView {
	l.viewMu.Lock()
	for i := range l.readerSnapshots {
		l.readerSnapshots[i].mu.Lock()
	}
	old := l.view
	l.view = next
	if old != nil {
		old.retired.Store(true)
	}
	for i := len(l.readerSnapshots) - 1; i >= 0; i-- {
		l.readerSnapshots[i].mu.Unlock()
	}
	l.viewMu.Unlock()
	return old
}

// The small view gate makes incrementing refs atomic with retirement. It never
// covers data reads, file opens, WAL work, or memtable installation.
func (l *LSMTree) acquireView() (*readView, uint64) {
	l.viewMu.RLock()
	v := l.view
	seq := l.published.Load()
	if v != nil {
		v.refs.Add(1)
	}
	l.viewMu.RUnlock()
	return v, seq
}

// Open and write validate table metadata before installing a file in levels.
// Publishing the resulting view needs no I/O after the manifest is committed.
func (l *LSMTree) publishViewLocked() {
	if l.closed {
		return
	}
	v := &readView{
		mem:        l.mem,
		imm:        l.imm,
		tableSeq:   l.tableSeq,
		cache:      l.tableCache,
		lsm:        l,
		levels:     make([][]viewFile, len(l.levels)),
		rangeFiles: make([][]viewFile, len(l.levels)),
		ordered:    make([]bool, len(l.levels)),
		hasRanges:  make([]bool, len(l.levels)),
	}
	v.refs.Store(1)
	for level, files := range l.levels {
		for _, f := range files {
			slot := viewFile{meta: f, level: level}
			v.files = append(v.files, slot)
			v.levels[level] = append(v.levels[level], slot)
			v.levelBytes[level] += int64(f.FileSize)
			v.pointIndexBytes += f.pointIndexBytes
			if len(f.rangeDeletes) > 0 {
				v.hasRanges[level] = true
				v.rangeFiles[level] = append(v.rangeFiles[level], slot)
			}
		}
		ordered := v.levels[level]
		sort.Slice(ordered, func(i, j int) bool {
			return bytes.Compare(ordered[i].meta.Smallest.UserKey, ordered[j].meta.Smallest.UserKey) < 0
		})
		v.ordered[level] = level > 0
		for i := 1; i < len(ordered); i++ {
			if bytes.Compare(ordered[i-1].meta.Largest.UserKey, ordered[i].meta.Smallest.UserKey) >= 0 {
				v.ordered[level] = false
			}
		}
	}
	// Newer tables are more likely to contain the winning point version.
	// Once it is found, tables whose maximum sequence is older can be skipped.
	sort.SliceStable(v.levels[0], func(i, j int) bool { return v.levels[0][i].meta.maxSeq > v.levels[0][j].meta.maxSeq })
	// Small views can hold one reader reference per file without pinning a
	// large database's full descriptor inventory. Reuse slots across views
	// through the existing cache when the next view first touches a file.
	if len(v.files) > 0 && len(v.files) <= l.tableCache.capacity {
		slots := make([]atomic.Pointer[cacheEntry], len(v.files))
		v.openFiles = make(map[uint64]*atomic.Pointer[cacheEntry], len(slots))
		for i, file := range v.files {
			v.openFiles[file.meta.Number] = &slots[i]
		}
	}
	l.pinViewFiles(v.files)
	old := l.replaceView(v)
	if old != nil {
		old.release()
	}
}
func (l *LSMTree) iteratorView(snapshot uint64, latest bool) Iterator {
	return l.iteratorViewAt(snapshot, latest, nil)
}

// NewIteratorAtSeek starts at a target without first opening each table's
// first data block. The snapshot must remain pinned for the iterator lifetime.
func (l *LSMTree) NewIteratorAtSeek(snapshot uint64, key []byte) Iterator {
	return l.iteratorViewAt(snapshot, false, key)
}
func (l *LSMTree) NewIteratorSeek(key []byte) Iterator { return l.iteratorViewAt(0, true, key) }
func (l *LSMTree) iteratorViewAt(snapshot uint64, latest bool, key []byte) Iterator {
	return l.iteratorViewRange(snapshot, latest, key, nil, nil, false)
}

func (l *LSMTree) NewIteratorAtRange(snapshot uint64, lower, upper []byte, reverse bool) Iterator {
	return l.iteratorViewRange(snapshot, false, lower, lower, upper, reverse)
}
func (l *LSMTree) NewIteratorRange(lower, upper []byte, reverse bool) Iterator {
	return l.iteratorViewRange(0, true, lower, lower, upper, reverse)
}

// NewIteratorAtRangeReusable is an opt-in streaming iterator over [lower, upper).
// Key and Value borrow iterator buffers and remain valid only until movement or
// Close. Copy retained data, or use IteratorValueInto. The snapshot must remain
// pinned for the iterator lifetime, just as for NewIteratorAtRange.
func (l *LSMTree) NewIteratorAtRangeReusable(snapshot uint64, lower, upper []byte, reverse bool) Iterator {
	return l.iteratorViewRangeMode(snapshot, false, lower, lower, upper, reverse, true)
}

// NewIteratorRangeReusable reads the latest committed snapshot using borrowed
// Key and Value buffers. Their lifetime ends on the next movement or Close.
func (l *LSMTree) NewIteratorRangeReusable(lower, upper []byte, reverse bool) Iterator {
	return l.iteratorViewRangeMode(0, true, lower, lower, upper, reverse, true)
}

func (l *LSMTree) iteratorViewRange(snapshot uint64, latest bool, key, lower, upper []byte, reverse bool) Iterator {
	return l.iteratorViewRangeMode(snapshot, latest, key, lower, upper, reverse, false)
}

// NewIteratorAtRangeKeys visits exactly the visible keys in [lower, upper),
// without copying encoded values. Key borrows iterator scratch until movement
// or Close; Value always returns nil. MVCC versions and point/range tombstones
// use the same rules as NewIteratorAtRange. Keep snapshot pinned until Close.
func (l *LSMTree) NewIteratorAtRangeKeys(snapshot uint64, lower, upper []byte, reverse bool) Iterator {
	return l.iteratorViewRangeOptions(snapshot, false, lower, lower, upper, reverse, true, true)
}

// NewIteratorRangeKeys visits latest committed visible keys. Key borrows
// iterator scratch until movement or Close; Value always returns nil.
func (l *LSMTree) NewIteratorRangeKeys(lower, upper []byte, reverse bool) Iterator {
	return l.iteratorViewRangeOptions(0, true, lower, lower, upper, reverse, true, true)
}

func (l *LSMTree) iteratorViewRangeMode(snapshot uint64, latest bool, key, lower, upper []byte, reverse, reusable bool) Iterator {
	return l.iteratorViewRangeOptions(snapshot, latest, key, lower, upper, reverse, reusable, false)
}
func (l *LSMTree) iteratorViewRangeOptions(snapshot uint64, latest bool, key, lower, upper []byte, reverse, reusable, keysOnly bool) Iterator {
	v, seq := l.acquireView()
	if v == nil {
		return &emptyIterator{err: fmt.Errorf("database closed")}
	}
	if latest || snapshot > seq {
		snapshot = seq
	}
	merged := l.iteratorRangeFromView(v, snapshot, key, lower, upper, reverse, reusable, keysOnly, nil, &viewCloser{view: v})
	if lower != nil || upper != nil {
		return BoundIterator(merged, lower, upper)
	}
	return merged
}

// The supplied closer owns the caller's already acquired view reference.
func (l *LSMTree) iteratorRangeFromView(v *readView, snapshot uint64, key, lower, upper []byte, reverse, reusable, keysOnly bool, ctx context.Context, closer ioCloser) *mergeIterator {
	iters := make([]Iterator, 0, len(v.levels)+2)
	iters = append(iters, v.mem.NewIteratorAt(snapshot))
	if v.imm != nil {
		iters = append(iters, v.imm.NewIteratorAt(snapshot))
	}
	for level, files := range v.levels {
		selected := files
		var extraRanges []KeyValue
		if lower != nil || upper != nil {
			if v.ordered[level] {
				lo, hi := 0, len(files)
				if lower != nil {
					lo = sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].meta.Largest.UserKey, lower) >= 0 })
				}
				if upper != nil {
					hi = sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].meta.Smallest.UserKey, upper) >= 0 })
				}
				if hi < lo {
					hi = lo
				}
				selected = files[lo:hi]
				// Files outside [lo, hi) may still carry range tombstones overlapping [lower, upper).
				for _, rslot := range v.rangeFiles[level] {
					if rslot.meta.rangeDeleteOverlaps(lower, upper) {
						extraRanges = append(extraRanges, rslot.meta.rangeDeletes...)
					}
				}
			} else {
				selected = make([]viewFile, 0, len(files))
				for _, slot := range files {
					pointOverlaps := (lower == nil || bytes.Compare(slot.meta.Largest.UserKey, lower) >= 0) &&
						(upper == nil || bytes.Compare(slot.meta.Smallest.UserKey, upper) < 0)
					if pointOverlaps {
						selected = append(selected, slot)
					} else if slot.meta.rangeDeleteOverlaps(lower, upper) {
						extraRanges = append(extraRanges, slot.meta.rangeDeletes...)
					}
				}
			}
		}
		if len(extraRanges) > 0 {
			var visible []KeyValue
			for _, rd := range extraRanges {
				if rd.Key.SeqNum <= snapshot {
					visible = append(visible, rd)
				}
			}
			if len(visible) > 0 {
				iters = append(iters, &rangeOnlyIterator{ranges: visible})
			}
		}
		if len(selected) == 0 {
			continue
		}
		if v.ordered[level] {
			var child Iterator = &levelIterator{view: v, files: selected, index: -1, reusable: reusable}
			allVisible := true
			for _, slot := range selected {
				if !slot.meta.sequenceBoundsKnown || slot.meta.maxSeq > snapshot {
					allVisible = false
					break
				}
			}
			if !allVisible {
				child = newMaxSeqIter(child, snapshot)
			}
			iters = append(iters, child)
		} else {
			for _, slot := range selected {
				var child Iterator = &viewTableIterator{view: v, meta: slot.meta, reusable: reusable}
				if !slot.meta.sequenceBoundsKnown || slot.meta.maxSeq > snapshot {
					child = newMaxSeqIter(child, snapshot)
				}
				iters = append(iters, child)
			}
		}
	}
	if reverse {
		key = upper
	}
	return newMergeIteratorDirectionalContext(iters, key, reverse, reusable, keysOnly, ctx, closer)
}

type viewCloser struct{ view *readView }

func (c *viewCloser) Close() {
	if c.view != nil {
		c.view.release()
		c.view = nil
	}
}

type rangeOnlyIterator struct {
	ranges []KeyValue
}

func (r *rangeOnlyIterator) Valid() bool                 { return false }
func (r *rangeOnlyIterator) Next()                       {}
func (r *rangeOnlyIterator) Prev()                       {}
func (r *rangeOnlyIterator) Seek([]byte)                 {}
func (r *rangeOnlyIterator) Key() InternalKey            { return InternalKey{} }
func (r *rangeOnlyIterator) Value() []byte               { return nil }
func (r *rangeOnlyIterator) Close()                      {}
func (r *rangeOnlyIterator) RangeTombstones() []KeyValue { return r.ranges }

// viewTableIterator acquires its SSTable reader lazily from tableCache on first
// positioning and releases it on Close, so idle tables do not pin open FDs.
type viewTableIterator struct {
	view     *readView
	meta     *FileMetaData
	reusable bool
	entry    *cacheEntry
	iter     *SSTableIterator
	err      error
	closed   bool
}

func (it *viewTableIterator) ensureOpen() bool {
	if it.iter != nil {
		return true
	}
	if it.closed || it.err != nil {
		return false
	}
	entry, err := it.view.acquireFile(it.meta.Number)
	if err != nil {
		it.err = err
		return false
	}
	it.entry = entry
	it.iter = entry.reader.newIterator(false, true, it.reusable)
	return true
}

func (it *viewTableIterator) Valid() bool {
	return it.err == nil && it.iter != nil && it.iter.Valid()
}
func (it *viewTableIterator) Next() {
	if it.iter != nil {
		it.iter.Next()
	}
}
func (it *viewTableIterator) Prev() {
	if it.iter != nil {
		it.iter.Prev()
	}
}
func (it *viewTableIterator) Seek(key []byte) {
	if !it.ensureOpen() {
		return
	}
	it.iter.Seek(key)
}
func (it *viewTableIterator) SeekToLast() {
	if !it.ensureOpen() {
		return
	}
	it.iter.SeekToLast()
}
func (it *viewTableIterator) Key() InternalKey {
	if it.Valid() {
		return it.iter.Key()
	}
	return InternalKey{}
}
func (it *viewTableIterator) Value() []byte {
	if it.Valid() {
		return it.iter.Value()
	}
	return nil
}
func (it *viewTableIterator) ValueInto(dst []byte) []byte {
	if !it.Valid() {
		return dst[:0]
	}
	return it.iter.ValueInto(dst)
}
func (it *viewTableIterator) SkipUserKey(key []byte) {
	if it.iter != nil {
		it.iter.SkipUserKey(key)
	}
}
func (it *viewTableIterator) RangeTombstones() []KeyValue { return it.meta.rangeDeletes }
func (it *viewTableIterator) Err() error {
	if it.err != nil {
		return it.err
	}
	if it.iter != nil {
		return it.iter.Err()
	}
	return nil
}
func (it *viewTableIterator) Close() {
	if it.closed {
		return
	}
	it.closed = true
	if it.iter != nil {
		it.iter.Close()
		it.iter = nil
	}
	if it.entry != nil {
		it.view.releaseFile(it.entry)
		it.entry = nil
	}
}
