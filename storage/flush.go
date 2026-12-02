package storage

import "fmt"

// Flush seals all completed writes into synced SSTables and a durable manifest.
// Readers keep their pinned views; writers wait until the sealed memtable has
// been installed. It also checkpoints no-WAL databases without closing them.
func (l *LSMTree) Flush() error {
	l.writerMu.Lock()
	defer l.writerMu.Unlock()
	return l.flushWithWriterLocked()
}

// The caller holds writerMu, keeping writes and page-size changes outside the
// flush/compaction boundary while ordinary reads retain their pinned views.
func (l *LSMTree) flushWithWriterLocked() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.imm != nil && !l.closed && l.bgErr == nil {
		l.cond.Wait()
	}
	if l.closed {
		return fmt.Errorf("database closed")
	}
	if l.bgErr != nil {
		return l.bgErr
	}
	if l.mem.ApproximateSize() == 0 {
		return nil
	}
	if l.wal != nil {
		// writerMu pins the active WAL while background jobs remain free to
		// publish errors and readers can acquire their views during fsync.
		wal := l.wal
		l.mu.Unlock()
		err := l.syncWAL()
		closeErr := wal.Close()
		if err == nil {
			err = closeErr
		}
		l.mu.Lock()
		l.wal = nil
		if err != nil {
			if l.bgErr == nil {
				l.bgErr = err
			}
			l.cond.Broadcast()
			return err
		}
		if l.bgErr != nil {
			return l.bgErr
		}
	}
	l.imm = l.mem
	l.flushWALNum = l.walFileNum
	l.walFileNum = 0
	l.mem = newMemTableSized(l.opt.WriteBufferSize, l.opt.HashMemTable)
	if err := l.publishViewLocked(); err != nil {
		l.bgErr = err
		l.cond.Broadcast()
		return err
	}
	if err := l.flushMemTableSync(); err != nil {
		l.bgErr = err
		l.cond.Broadcast()
		return err
	}
	l.scheduleCompaction(0)
	return nil
}
