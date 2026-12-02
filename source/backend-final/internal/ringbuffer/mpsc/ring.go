// Package mpsc provides a bounded lock-free multi-producer, single-consumer
// queue. The queue preserves the order in which producers reserve slots.
package mpsc

import (
	"math/bits"
	"sync/atomic"
	"time"
)

const cacheLineBytes = 64

type cursor struct {
	value uint64
	_     [cacheLineBytes - 8]byte
}

type waiter struct {
	value uint32
	_     [cacheLineBytes - 4]byte
}

type cell[T any] struct {
	sequence uint64
	value    T
}

// DequeueStatus distinguishes an empty queue from a reserved slot whose
// producer has not published its value yet.
type DequeueStatus uint8

const (
	DequeueEmpty DequeueStatus = iota
	DequeuePending
	DequeueReady
)

func (s DequeueStatus) String() string {
	switch s {
	case DequeueEmpty:
		return "EMPTY"
	case DequeuePending:
		return "PENDING"
	case DequeueReady:
		return "READY"
	default:
		return "UNKNOWN"
	}
}

// Queue is a bounded FIFO for multiple producers and one consumer.
//
// A producer first reserves an enqueue position with CAS, then publishes the
// slot with a release store. The consumer only reads a slot after observing
// that publication. This makes the queue usable as a bounded ingress queue
// without allocating a channel element for every request.
type Queue[T any] struct {
	enqueue cursor
	dequeue cursor
	waiting waiter
	mask    uint64
	cell    []cell[T]
	wake    chan struct{}
}

// New creates a queue with at least capacity slots. Capacity is rounded up to
// the next power of two so slot lookup can use a mask.
func New[T any](capacity uint64) *Queue[T] {
	if capacity == 0 {
		panic("mpsc: capacity must be positive")
	}
	capacity = roundUpPowerOfTwo(capacity)
	if capacity > uint64(int(^uint(0)>>1)) {
		panic("mpsc: capacity exceeds platform limit")
	}

	cell := make([]cell[T], int(capacity))
	for i := range cell {
		cell[i].sequence = uint64(i)
	}
	return &Queue[T]{
		mask: capacity - 1,
		cell: cell,
		wake: make(chan struct{}, 1),
	}
}

// TryEnqueue publishes value if the queue has room. It is safe for concurrent
// producers. The reservation order is the queue order, even when a producer is
// preempted between reserving and publishing.
func (q *Queue[T]) TryEnqueue(value T) bool {
	for {
		position := atomic.LoadUint64(&q.enqueue.value)
		dequeued := atomic.LoadUint64(&q.dequeue.value)
		if position-dequeued >= uint64(len(q.cell)) {
			return false
		}
		target := &q.cell[position&q.mask]
		if atomic.LoadUint64(&target.sequence) != position {
			continue
		}
		if !atomic.CompareAndSwapUint64(&q.enqueue.value, position, position+1) {
			continue
		}
		target.value = value
		atomic.StoreUint64(&target.sequence, position+1)
		q.notifyEnqueued()
		return true
	}
}

// TryDequeue returns the oldest published value. DequeuePending means the next
// slot was reserved by a producer but is not published yet; the consumer must
// retry after Wait returns rather than treating the queue as empty. Only one
// consumer goroutine may call TryDequeue.
func (q *Queue[T]) TryDequeue() (T, DequeueStatus) {
	var zero T

	position := atomic.LoadUint64(&q.dequeue.value)
	enqueued := atomic.LoadUint64(&q.enqueue.value)
	if position == enqueued {
		return zero, DequeueEmpty
	}

	target := &q.cell[position&q.mask]
	if atomic.LoadUint64(&target.sequence) != position+1 {
		return zero, DequeuePending
	}

	value := target.value
	target.value = zero
	atomic.StoreUint64(&target.sequence, position+uint64(len(q.cell)))
	atomic.StoreUint64(&q.dequeue.value, position+1)
	return value, DequeueReady
}

// Notify wakes a consumer waiting in Wait. Notifications are coalesced. Callers
// use this for control-state changes such as shutdown or failure.
func (q *Queue[T]) Notify() {
	q.signal()
}

// Wait parks until data or an explicit Notify is available. It returns false
// only when timeout fires. A nil timeout waits indefinitely. Only one consumer
// may call Wait.
func (q *Queue[T]) Wait(timeout <-chan time.Time) bool {
	atomic.StoreUint32(&q.waiting.value, 1)
	if q.Len() > 0 {
		atomic.StoreUint32(&q.waiting.value, 0)
		return true
	}

	notified := false
	if timeout == nil {
		<-q.wake
		notified = true
	} else {
		select {
		case <-q.wake:
			notified = true
		case <-timeout:
		}
	}
	atomic.StoreUint32(&q.waiting.value, 0)
	return notified
}

func (q *Queue[T]) notifyEnqueued() {
	if atomic.LoadUint32(&q.waiting.value) == 0 {
		return
	}
	q.signal()
}

func (q *Queue[T]) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// Len returns an upper-bound snapshot of the number of queued or reserved
// values.
func (q *Queue[T]) Len() uint64 {
	enqueued := atomic.LoadUint64(&q.enqueue.value)
	dequeued := atomic.LoadUint64(&q.dequeue.value)
	return enqueued - dequeued
}

// Capacity returns the usable queue capacity.
func (q *Queue[T]) Capacity() uint64 {
	return uint64(len(q.cell))
}

func roundUpPowerOfTwo(value uint64) uint64 {
	if value&(value-1) == 0 {
		return value
	}
	if value > 1<<63 {
		panic("mpsc: capacity is too large")
	}
	return uint64(1) << bits.Len64(value-1)
}
