package db

import (
	"container/list"

	"slopdb/sql"
)

type lockWaitQueue struct {
	waiters   list.List
	exclusive list.List
}

type resourceWaiters struct {
	keyed        map[string]*lockWaitQueue
	unkeyed      int
	publications map[*queuedLock]struct{}
}

func (m *lockManager) enqueueWaiter(owner *sql.Schema, q *queuedLock) {
	m.waiting[owner] = q
	resource := q.request.Resource
	r := m.queues[resource]
	if r == nil {
		r = &resourceWaiters{keyed: make(map[string]*lockWaitQueue)}
		m.queues[resource] = r
	}
	if q.publication {
		if r.publications == nil {
			r.publications = make(map[*queuedLock]struct{})
		}
		r.publications[q] = struct{}{}
	}
	if key, ok := lockValueKey(q.request.Values); ok {
		q.key = key
		queue := r.keyed[key]
		if queue == nil {
			queue = &lockWaitQueue{}
			r.keyed[key] = queue
		}
		q.position = queue.waiters.PushBack(q)
		if q.request.Exclusive {
			q.exclusivePosition = queue.exclusive.PushBack(q)
		}
	} else {
		r.unkeyed++
	}
	m.refreshPointCatalogPendingLocked()
}

// Extended value domains use SQL comparison because their equality cannot
// always be represented by lockValueKey. Ordinary row locks use the keyed FIFO.
func (m *lockManager) waitQueue(request sql.LockRequest) (queue *lockWaitQueue, compare bool) {
	r := m.queues[request.Resource]
	if r == nil {
		return nil, false
	}
	key, ok := lockValueKey(request.Values)
	if !ok || r.unkeyed != 0 {
		return nil, true
	}
	return r.keyed[key], false
}

func (m *lockManager) earlierWaiter(owner *sql.Schema, request sql.LockRequest) bool {
	order := ^uint64(0)
	if q := m.waiting[owner]; q != nil {
		order = q.order
	}
	queue, compare := m.waitQueue(request)
	if compare {
		for _, q := range m.waiting {
			if q.order < order && q.request.Resource == request.Resource &&
				(request.Exclusive || q.request.Exclusive) && sameValues(q.request.Values, request.Values) {
				return true
			}
		}
	}
	if queue != nil {
		head := queue.waiters.Front()
		if !request.Exclusive {
			head = queue.exclusive.Front()
		}
		return head != nil && head.Value.(*queuedLock).order < order
	}
	return false
}

func (q *queuedLock) wake() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

func (m *lockManager) notifyPublicationWaiters(request sql.LockRequest) {
	if r := m.queues[request.Resource]; r != nil {
		for q := range r.publications {
			if sameValues(q.request.Values, request.Values) {
				q.wake()
			}
		}
	}
}

// A release or cancellation can make the next writer or a leading group of
// readers eligible. A shared release cannot enable another queued reader.
func (m *lockManager) notifyResource(request sql.LockRequest, sharedRelease bool) {
	queue, compare := m.waitQueue(request)
	if compare {
		for _, q := range m.waiting {
			if q.request.Resource == request.Resource && sameValues(q.request.Values, request.Values) {
				q.wake()
			}
		}
	}
	if queue == nil {
		return
	}
	entry := m.entry(request)
	for pos := queue.waiters.Front(); pos != nil; pos = pos.Next() {
		q := pos.Value.(*queuedLock)
		if (sharedRelease && !q.request.Exclusive) || m.ownershipBlocks(entry, q.owner, q.request) {
			break
		}
		q.wake()
		if q.request.Exclusive || (pos.Next() != nil && pos.Next().Value.(*queuedLock).request.Exclusive) {
			break
		}
	}
}

func (m *lockManager) removeWaiting(owner *sql.Schema, acquired bool) {
	q := m.waiting[owner]
	if q == nil {
		return
	}
	delete(m.waiting, owner)
	r := m.queues[q.request.Resource]
	delete(r.publications, q)
	// Cancellation only changes eligibility when it removes the head or
	// removes a writer that was separating two groups of readers.
	wake := !acquired
	if q.position != nil {
		queue := r.keyed[q.key]
		wake = wake && (r.unkeyed != 0 || q.position == queue.waiters.Front() || q.request.Exclusive)
		queue.waiters.Remove(q.position)
		if q.exclusivePosition != nil {
			queue.exclusive.Remove(q.exclusivePosition)
		}
		if queue.waiters.Len() == 0 {
			delete(r.keyed, q.key)
		}
	} else {
		r.unkeyed--
	}
	if len(r.keyed) == 0 && r.unkeyed == 0 {
		delete(m.queues, q.request.Resource)
	}
	m.refreshPointCatalogPendingLocked()
	if wake {
		m.notifyResource(q.request, false)
	}
}
