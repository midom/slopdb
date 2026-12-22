package replication

import (
	"errors"
	"math"
	"testing"

	"github.com/hashicorp/raft"
	"slopdb/storage"
)

func TestAsyncLogPrefixDeletionPreservesHistoryAnchor(t *testing.T) {
	for _, ahead := range []bool{false, true} {
		t.Run(map[bool]string{false: "last_log", true: "snapshot_ahead"}[ahead], func(t *testing.T) {
			dir := t.TempDir()
			tree, err := storage.NewLSMTree(dir, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tree.Close() })
			store := &diskStore{tree: tree, async: true}
			logs := []*raft.Log{{Index: 1, Term: 1, Type: raft.LogNoop}, {Index: 2, Term: 1, Type: raft.LogNoop}}
			if err := store.StoreLogs(logs); err != nil {
				t.Fatal(err)
			}
			index := uint64(2)
			hash, err := store.historyHash(index)
			if err != nil {
				t.Fatal(err)
			}
			if ahead {
				index, hash = 5, [32]byte{99}
				if err := store.installSnapshotAnchor(index, hash); err != nil {
					t.Fatal(err)
				}
				if err := store.DeleteRange(0, 1); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.DeleteRange(0, math.MaxUint64); err != nil {
				t.Fatal(err)
			}
			if last, err := store.LastIndex(); err != nil || last != 0 {
				t.Fatal(last, err)
			}
			var log raft.Log
			if err := store.GetLog(2, &log); !errors.Is(err, raft.ErrLogNotFound) {
				t.Fatal(err)
			}
			if err := tree.Close(); err != nil {
				t.Fatal(err)
			}
			tree, err = storage.NewLSMTree(dir, nil)
			if err != nil {
				t.Fatal(err)
			}
			store.tree = tree
			if got, err := store.historyHash(index); err != nil || got != hash {
				t.Fatal("lost compacted history anchor", got, err)
			}
			next := &raft.Log{Index: index + 1, Term: 2, Type: raft.LogNoop}
			if err := store.StoreLog(next); err != nil {
				t.Fatal(err)
			}
			if got, err := store.historyHash(next.Index); err != nil || got != chainedLogHash(hash, next) {
				t.Fatal("append used a different history", got, err)
			}
			if err := tree.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAsyncLogConflictCanReplaceEntireRetainedSuffix(t *testing.T) {
	tree, err := storage.NewLSMTree(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tree.Close() })
	store := &diskStore{tree: tree, async: true}
	hash := [32]byte{1}
	if err := store.installSnapshotAnchor(5, hash); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreLog(&raft.Log{Index: 6, Term: 1, Type: raft.LogNoop}); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteRange(6, 6); err != nil {
		t.Fatal(err)
	}
	if anchor := readTestAnchor(t, store); anchor.Index != 5 || anchor.Hash != hash {
		t.Fatalf("conflict truncation changed the snapshot anchor: %+v", anchor)
	}
	replacement := &raft.Log{Index: 6, Term: 2, Type: raft.LogNoop}
	if err := store.StoreLog(replacement); err != nil {
		t.Fatal(err)
	}
	if got, err := store.historyHash(6); err != nil || got != chainedLogHash(hash, replacement) {
		t.Fatalf("replacement used a different history: %x, %v", got, err)
	}
}

func FuzzConsensusLogDecoder(f *testing.F) {
	seed, err := encodeLog(&raft.Log{Index: 1, Term: 1, Type: raft.LogCommand, Data: []byte("body")})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte(`{"Index":1,"Term":1,"Type":0}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		var log raft.Log
		_ = decodeLog(data, &log)
	})
}
