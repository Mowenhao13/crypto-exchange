package sequencer

import "sync"

const marketApplyQueueInitialCapacity = 16

// marketApplyQueue is a bounded, dynamically sized ring of pooled pointers.
// Each cold market only retains a 16-pointer backing array; hot markets grow up
// to the configured apply depth without paying for one full channel per market.
type marketApplyQueue struct {
	mu      sync.Mutex
	cond    *sync.Cond
	entries []*applyRequest
	head    int
	size    int
	maxSize int
	closed  bool
	pool    sync.Pool
}

func newMarketApplyQueue(maxSize int) *marketApplyQueue {
	if maxSize < 1 {
		maxSize = 1
	}
	initial := marketApplyQueueInitialCapacity
	if initial > maxSize {
		initial = maxSize
	}
	queue := &marketApplyQueue{
		entries: make([]*applyRequest, initial),
		maxSize: maxSize,
	}
	queue.cond = sync.NewCond(&queue.mu)
	queue.pool.New = func() any { return &applyRequest{} }
	return queue
}

func (q *marketApplyQueue) acquire() *applyRequest {
	return q.pool.Get().(*applyRequest)
}

func (q *marketApplyQueue) release(request *applyRequest) {
	if request == nil {
		return
	}
	*request = applyRequest{}
	q.pool.Put(request)
}

func (q *marketApplyQueue) push(request *applyRequest) bool {
	q.mu.Lock()
	for q.size == q.maxSize && !q.closed {
		q.cond.Wait()
	}
	if q.closed {
		q.mu.Unlock()
		q.release(request)
		return false
	}
	if q.size == len(q.entries) {
		q.grow()
	}
	index := (q.head + q.size) % len(q.entries)
	q.entries[index] = request
	q.size++
	q.cond.Signal()
	q.mu.Unlock()
	return true
}

func (q *marketApplyQueue) pop() (*applyRequest, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.size == 0 && !q.closed {
		q.cond.Wait()
	}
	if q.size == 0 {
		return nil, false
	}
	request := q.entries[q.head]
	q.entries[q.head] = nil
	q.head = (q.head + 1) % len(q.entries)
	q.size--
	if q.size == 0 {
		q.head = 0
	}
	q.cond.Signal()
	return request, true
}

func (q *marketApplyQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
}

func (q *marketApplyQueue) grow() {
	current := len(q.entries)
	next := current * 2
	if next > q.maxSize {
		next = q.maxSize
	}
	entries := make([]*applyRequest, next)
	if q.head+q.size <= len(q.entries) {
		copy(entries, q.entries[q.head:q.head+q.size])
	} else {
		first := copy(entries, q.entries[q.head:])
		copy(entries[first:], q.entries[:q.size-first])
	}
	q.entries = entries
	q.head = 0
}
