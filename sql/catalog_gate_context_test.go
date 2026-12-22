package sql

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type observedCatalogContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *observedCatalogContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestSessionCreationCancelsCatalogWait(t *testing.T) {
	root := &Schema{catalogShared: true, rowIDReservations: map[string]int64{}}
	root.commitMu.Lock()
	locked := true
	t.Cleanup(func() {
		if locked {
			root.commitMu.Unlock()
		}
	})
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &observedCatalogContext{Context: parent, observed: make(chan struct{})}
	done := make(chan error, 1)
	go func() { _, err := root.NewSessionContext(ctx); done <- err }()
	select {
	case <-ctx.observed:
	case <-time.After(2 * time.Second):
		t.Fatal("catalog wait did not register cancellation")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("session creation ignored cancellation")
	}
	root.commitMu.Unlock()
	locked = false
	if _, err := root.NewSessionContext(context.Background()); err != nil {
		t.Fatal("canceled waiter damaged the gate", err)
	}
}

func TestCatalogWriterCancellationRestoresReaders(t *testing.T) {
	var gate catalogGate
	gate.RLock()
	held := true
	t.Cleanup(func() {
		if held {
			gate.RUnlock()
		}
	})
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &observedCatalogContext{Context: parent, observed: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- gate.LockContext(ctx) }()
	select {
	case <-ctx.observed:
	case <-time.After(2 * time.Second):
		t.Fatal("writer wait did not register")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writer ignored cancellation")
	}
	if gate.pending.Load() {
		t.Fatal("canceled writer retained intent")
	}
	gate.RUnlock()
	held = false
	if err := gate.RLockContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	gate.RUnlock()
	gate.Lock()
	if !gate.active {
		t.Error("writer acquisition did not publish ownership")
	}
	gate.Unlock()
}
