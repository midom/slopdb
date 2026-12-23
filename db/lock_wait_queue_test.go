package db

import (
	"testing"

	"slopdb/sql"
)

func TestLockWaitQueueWakesEligibleWaiters(t *testing.T) {
	root := newLockManager()
	request := sql.LockRequest{Resource: "hot", Values: []sql.Value{sql.NewIntValue(7)}, Exclusive: true}
	shard := root.shards[root.shardIndex(request.Resource)]
	holder := new(sql.Schema)
	if err := root.acquire(holder, request); err != nil {
		t.Fatal(err)
	}

	add := func(exclusive bool, key int64) *queuedLock {
		q := &queuedLock{
			request: sql.LockRequest{Resource: request.Resource, Values: []sql.Value{sql.NewIntValue(key)}, Exclusive: exclusive},
			owner:   new(sql.Schema), order: root.order.Add(1), ready: make(chan struct{}, 1),
		}
		shard.mu.Lock()
		shard.enqueueWaiter(q.owner, q)
		shard.mu.Unlock()
		return q
	}
	first := add(true, 7)
	second := add(true, 7)
	readerA := add(false, 7)
	readerB := add(false, 7)
	last := add(true, 7)
	otherKey := add(true, 8)
	check := func(q *queuedLock, want bool) {
		t.Helper()
		select {
		case <-q.ready:
			if !want {
				t.Fatalf("unexpected wake for waiter %d", q.order)
			}
		default:
			if want {
				t.Fatalf("missing wake for waiter %d", q.order)
			}
		}
	}
	remove := func(q *queuedLock, acquired bool) {
		shard.mu.Lock()
		shard.removeWaiting(q.owner, acquired)
		shard.mu.Unlock()
	}
	acquire := func(q *queuedLock) {
		t.Helper()
		if err := root.acquire(q.owner, q.request); err != nil {
			t.Fatal(err)
		}
		remove(q, true)
	}

	root.release(holder)
	check(first, true)
	for _, q := range []*queuedLock{second, readerA, readerB, last, otherKey} {
		check(q, false)
	}
	remove(first, false) // a notified head can cancel before taking ownership
	check(second, true)
	acquire(second)
	check(readerA, false)
	check(last, false)
	root.release(second.owner)
	check(readerA, true)
	check(readerB, true)
	check(last, false)
	acquire(readerB)
	acquire(readerA)
	root.release(readerB.owner)
	check(last, false)
	root.release(readerA.owner)
	check(last, true)
	check(otherKey, false)
	acquire(last)
	root.release(last.owner)
	remove(otherKey, false)
	if len(shard.waiting) != 0 || len(shard.queues) != 0 {
		t.Fatal("queue retained departed waiters")
	}
}
