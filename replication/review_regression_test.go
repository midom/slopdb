package replication

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"slopdb/db"
	"slopdb/storage"
)

func readTestAnchor(t *testing.T, s *diskStore) hashAnchor {
	t.Helper()
	b, ok, err := s.tree.Get(anchorKey)
	if err != nil || !ok {
		t.Fatalf("read anchor: ok=%v err=%v", ok, err)
	}
	var a hashAnchor
	if err := json.Unmarshal(b, &a); err != nil {
		t.Fatalf("unmarshal anchor: %v", err)
	}
	return a
}

func TestAsyncDiskStoreDeleteRangePreservesAnchorOnSuffixAndSnapshotCompaction(t *testing.T) {
	tree, err := storage.NewLSMTree(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("open tree: %v", err)
	}
	defer tree.Close()
	s := &diskStore{tree: tree, async: true}

	// Store logs 1..10.
	logs := make([]*raft.Log, 10)
	for i := range logs {
		logs[i] = &raft.Log{Index: uint64(i + 1), Term: 1, Type: raft.LogCommand, Data: []byte("entry")}
	}
	if err := s.StoreLogs(logs); err != nil {
		t.Fatalf("StoreLogs 1..10: %v", err)
	}
	// Simulate snapshot at index 5 and log compaction 1..5.
	s.recordSnapshotIndex(5)
	if err := s.DeleteRange(1, 5); err != nil {
		t.Fatalf("DeleteRange 1..5: %v", err)
	}
	anchorBefore := readTestAnchor(t, s)
	if anchorBefore.Index != 5 {
		t.Fatalf("anchor after compaction = %+v; want index 5", anchorBefore)
	}

	// Simulate Raft suffix conflict truncation of uncommitted tail 6..10 (max == last && max > snapshotIndex).
	if err := s.DeleteRange(6, 10); err != nil {
		t.Fatalf("DeleteRange suffix 6..10: %v", err)
	}
	anchorAfterSuffix := readTestAnchor(t, s)
	if anchorAfterSuffix.Index != 5 || anchorAfterSuffix.Hash != anchorBefore.Hash {
		t.Fatalf("anchor after suffix truncation = %+v; want %+v", anchorAfterSuffix, anchorBefore)
	}

	// Subsequent append at index 6 must succeed using the preserved anchor at index 5.
	if err := s.StoreLogs([]*raft.Log{{Index: 6, Term: 2, Type: raft.LogCommand, Data: []byte("new-term")}}); err != nil {
		t.Fatalf("StoreLogs at 6 after suffix truncation failed: %v", err)
	}

	// Backward compaction range (e.g. InstallSnapshot deleting <= current anchor) must not rewind anchor.
	if err := s.DeleteRange(1, 3); err != nil {
		t.Fatalf("DeleteRange backward 1..3: %v", err)
	}
	anchorAfterBackward := readTestAnchor(t, s)
	if anchorAfterBackward.Index != 5 || anchorAfterBackward.Hash != anchorBefore.Hash {
		t.Fatalf("anchor rewound on backward DeleteRange: got %+v want %+v", anchorAfterBackward, anchorBefore)
	}
}

func TestRecoverStableRejectsMissingVoterLog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cfg1 := asyncConfig(t, "n1", "tcp")
	cfg1.Bootstrap = true
	n1 := openTestNode(t, cfg1)
	ready(t, n1)
	exec(t, n1, "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
	if err := n1.FlushDurable(ctx); err != nil {
		t.Fatalf("flush durable n1: %v", err)
	}

	cfg2 := asyncConfig(t, "n2", "tcp")
	cfg2.Join = n1.ControlAddress()
	n2 := openTestNode(t, cfg2)
	waitApplied(t, n2, n1.applied.Load())
	if err := n1.Promote(ctx, "n2"); err != nil {
		t.Fatalf("promote n2: %v", err)
	}
	cfg3 := asyncConfig(t, "n3", "tcp")
	cfg3.Join = n1.ControlAddress()
	n3 := openTestNode(t, cfg3)
	waitApplied(t, n3, n1.applied.Load())
	if err := n1.Promote(ctx, "n3"); err != nil {
		t.Fatalf("promote n3: %v", err)
	}
	if err := n1.FlushDurable(ctx); err != nil {
		t.Fatalf("flush durable after promote: %v", err)
	}
	if err := n3.Close(); err != nil {
		t.Fatalf("close n3: %v", err)
	}
	if err := n2.Close(); err != nil {
		t.Fatalf("close n2: %v", err)
	}
	if err := n1.Close(); err != nil {
		t.Fatalf("close n1: %v", err)
	}

	// Corrupt 2 of 3 voters' raft-logs so inspected voters (1) cannot intersect a 2-of-3 quorum.
	for _, dir := range []string{cfg2.Directory, cfg3.Directory} {
		if err := os.RemoveAll(filepath.Join(dir, "raft-log")); err != nil {
			t.Fatalf("remove raft-log: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "raft-log"), []byte("corrupt"), 0o600); err != nil {
			t.Fatalf("corrupt raft-log: %v", err)
		}
	}

	_, err := RecoverStable(ctx, RecoveryConfig{
		Sources:     []string{cfg1.Directory, cfg2.Directory, cfg3.Directory},
		Destination: filepath.Join(t.TempDir(), "recovered"),
		Token:       testToken,
		Fenced:      true,
	})
	if err == nil {
		t.Fatalf("expected RecoverStable to fail when 2 of 3 voter raft-logs are unreadable")
	}
}

func TestWaitDurableValidatesTermAndCheckSQLControlRespectsReadBarrierOverride(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cfg1 := asyncConfig(t, "n1", "tcp")
	cfg1.Bootstrap = true
	cfg1.ReadBarrier = db.ReadBarrierPrevious
	n1 := openTestNode(t, cfg1)
	ready(t, n1)

	exec(t, n1, "CREATE TABLE t (id INTEGER PRIMARY KEY)")
	if err := n1.FlushDurable(ctx); err != nil {
		t.Fatalf("flush durable: %v", err)
	}
	tok := n1.DurableToken()
	if tok.Index == 0 || tok.Term == 0 {
		t.Fatalf("unexpected durable token %+v", tok)
	}
	bad := tok
	bad.Term = tok.Term + 99
	if err := n1.WaitDurable(ctx, bad); err == nil {
		t.Fatalf("expected WaitDurable to reject mismatched term %+v (actual %+v)", bad, tok)
	}

	// Join a follower with default ReadBarrierPrevious:
	// - checkSQLControl(default) succeeds via durable read health
	// - checkSQLControl(ReadBarrierCommitted override) must NOT bypass leader check and must return ErrNotLeader
	cfg2 := asyncConfig(t, "n2", "tcp")
	cfg2.Join = n1.ControlAddress()
	cfg2.ReadBarrier = db.ReadBarrierPrevious
	n2 := openTestNode(t, cfg2)
	waitApplied(t, n2, n1.applied.Load())

	if err := n2.checkSQLControl(ctx); err != nil {
		t.Fatalf("follower checkSQLControl with default durable barrier failed: %v", err)
	}
	if err := n2.checkSQLControl(db.WithReadBarrier(ctx, db.ReadBarrierCommitted)); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower checkSQLControl with ReadBarrierCommitted override = %v, want ErrNotLeader", err)
	}
}
