// Package spsc provides a bounded, lock-free single-producer, single-consumer
// ring buffer.
package spsc

import (
	"math/bits"
	"sync/atomic"
)

const cacheLineBytes = 64

type cursor struct {
	value uint64
	_     [cacheLineBytes - 8]byte
}

type cell[T any] struct {
	sequence uint64
	value    T
}

// Ring is a bounded FIFO queue for exactly one producer goroutine and one
// consumer goroutine.
type Ring[T any] struct {
	head cursor
	tail cursor
	mask uint64
	cell []cell[T]
}

// New creates a ring with at least the requested capacity. Capacity is rounded
// up to the next power of two so slot indexing can use a mask.
func New[T any](capacity uint64) *Ring[T] {
	if capacity == 0 {
		panic("spsc: capacity must be positive")
	}
	capacity = roundUpPowerOfTwo(capacity)
	if capacity > uint64(int(^uint(0)>>1)) {
		panic("spsc: capacity exceeds platform limit")
	}

	cells := make([]cell[T], int(capacity))
	for i := range cells {
		cells[i].sequence = uint64(i)
	}
	return &Ring[T]{
		mask: capacity - 1,
		cell: cells,
	}
}

// TryPush publishes value when the ring has room. It returns false when full.
// Only one goroutine may call TryPush at a time.
func (r *Ring[T]) TryPush(value T) bool {
	tail := atomic.LoadUint64(&r.tail.value)
	head := atomic.LoadUint64(&r.head.value)
	if tail-head >= uint64(len(r.cell)) {
		return false
	}
	target := &r.cell[tail&r.mask]
	if atomic.LoadUint64(&target.sequence) != tail {
		return false
	}

	target.value = value
	atomic.StoreUint64(&target.sequence, tail+1)
	atomic.StoreUint64(&r.tail.value, tail+1)
	return true
}

// TryPop returns the oldest value when one is available. It returns false when
// empty. Only one goroutine may call TryPop at a time.
func (r *Ring[T]) TryPop() (T, bool) {
	var zero T

	head := atomic.LoadUint64(&r.head.value)
	tail := atomic.LoadUint64(&r.tail.value)
	if head == tail {
		return zero, false
	}

	target := &r.cell[head&r.mask]
	if atomic.LoadUint64(&target.sequence) != head+1 {
		return zero, false
	}

	value := target.value
	target.value = zero
	atomic.StoreUint64(&target.sequence, head+uint64(len(r.cell)))
	atomic.StoreUint64(&r.head.value, head+1)
	return value, true
}

// Len returns an upper-bound snapshot of the number of queued values.
func (r *Ring[T]) Len() uint64 {
	head := atomic.LoadUint64(&r.head.value)
	tail := atomic.LoadUint64(&r.tail.value)
	return tail - head
}

// Capacity returns the usable ring capacity.
func (r *Ring[T]) Capacity() uint64 {
	return uint64(len(r.cell))
}

func roundUpPowerOfTwo(value uint64) uint64 {
	if value&(value-1) == 0 {
		return value
	}
	if value > 1<<63 {
		panic("spsc: capacity is too large")
	}
	return uint64(1) << bits.Len64(value-1)
}
