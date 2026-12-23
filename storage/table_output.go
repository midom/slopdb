package storage

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
)

type tableOutput struct {
	*SSTableWriter
	number uint64
}

// Reserve a file number and capture the page size before opening the writer.
// File creation, compression and sync run outside the storage mutex.
func (l *LSMTree) newTableOutput(level int) (*tableOutput, error) {
	l.mu.Lock()
	number := l.fileNum
	if number == 0 || number == math.MaxUint64 {
		l.mu.Unlock()
		return nil, ErrFileNumbersExhausted
	}
	l.fileNum++
	options := *l.opt
	options.BlockSize = int(l.PageSize())
	l.mu.Unlock()
	options.PageSize = 0
	compression, err := options.compressionType(level)
	if err != nil {
		return nil, err
	}
	options.CompressionType = compression
	options.L0CompressionType = "" // The destination codec has already been resolved.
	path := filepath.Join(l.dir, fmt.Sprintf("%d.sst", number))
	writer, err := NewSSTableWriter(path, &options)
	if err != nil {
		return nil, err
	}
	return &tableOutput{SSTableWriter: writer, number: number}, nil
}

func (w *tableOutput) discard() {
	w.Close()
	os.Remove(w.file.Name())
}

// finishTableOutput consumes the writer, even on failure. A successful output
// is still private until the caller publishes it in the manifest.
func (l *LSMTree) finishTableOutput(w *tableOutput) (result *FileMetaData, err error) {
	path := w.file.Name()
	defer func() {
		if err != nil {
			os.Remove(path)
		}
	}()
	meta, err := w.Finish()
	closeErr := w.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return nil, err
	}
	reader, err := openSSTable(path, l.tableCache.blocks, w.number)
	if err != nil {
		return nil, err
	}
	l.tableCache.install(w.number, reader)
	meta.Number = w.number
	meta.AllowedSeeks = int32(l.opt.MaxSeekCompaction)
	meta.populateFromReader(reader)
	l.mu.Lock()
	l.tableSeq = max(l.tableSeq, w.maxSeq)
	l.mu.Unlock()
	return &meta, nil
}

// Sorted inputs keep all versions newer than the oldest snapshot and the
// first point version at or below it. Range tombstones have their own rules.
type retainedVersions struct {
	userKey []byte
	seq     uint64
	op      uint8
	valid   bool
	below   bool
}

func (v *retainedVersions) newUserKey(key []byte) bool {
	return !v.valid || !bytes.Equal(v.userKey, key)
}

func (v *retainedVersions) keep(key InternalKey, oldest uint64) bool {
	if v.newUserKey(key.UserKey) {
		v.userKey = append(v.userKey[:0], key.UserKey...)
		v.below = false
	} else if v.seq == key.SeqNum && v.op == key.OpType {
		return false
	}
	v.seq, v.op, v.valid = key.SeqNum, key.OpType, true
	if key.OpType == kTypeRangeDelete || key.SeqNum > oldest {
		return true
	}
	if v.below {
		return false
	}
	v.below = true
	return true
}

func (l *LSMTree) writeMemTable(imm *MemTable, oldest uint64) (*FileMetaData, error) {
	it := imm.NewIterator()
	defer it.Close()
	if !it.Valid() {
		return nil, nil
	}
	writer, err := l.newTableOutput(0)
	if err != nil {
		return nil, err
	}
	var versions retainedVersions
	for ; it.Valid(); it.Next() {
		key := it.Key()
		if versions.keep(key, oldest) {
			if err := writer.Add(key, it.Value()); err != nil {
				writer.discard()
				return nil, err
			}
		}
	}
	return l.finishTableOutput(writer)
}
