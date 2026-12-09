// Package eventstream provides bounded data-plane queues over ring buffers.
package eventstream

import (
	"context"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/spsc"
)

// Queue is a bounded SPSC handoff. Exactly one producer may call Publish,
// TryPublish, or PublishContext, and exactly one consumer may call Next or
// TryNext. The ring buffer is the data plane; channels only provide wake-up and
// cancellation signals.
type Queue[T any] struct {
	values    *spsc.Ring[T]
	available chan struct{}
	space     chan struct{}
}

func New[T any](capacity int) *Queue[T] {
	if capacity < 1 {
		panic("eventstream: capacity must be positive")
	}
	return &Queue[T]{
		values:    spsc.New[T](uint64(capacity)),
		available: make(chan struct{}, 1),
		space:     make(chan struct{}, 1),
	}
}

// Publish applies blocking backpressure until the value is queued. Callers must
// not mutate a value after publishing it.
func (q *Queue[T]) Publish(value T) {
	q.PublishContext(context.Background(), value)
}

// PublishContext applies blocking backpressure until the value is queued or the
// context is canceled. It returns false only when canceled.
func (q *Queue[T]) PublishContext(ctx context.Context, value T) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return false
		}
		if q.TryPublish(value) {
			return true
		}
		select {
		case <-q.space:
		case <-ctx.Done():
			return false
		}
	}
}

// TryPublish attempts one non-blocking enqueue.
func (q *Queue[T]) TryPublish(value T) bool {
	if !q.values.TryPush(value) {
		return false
	}
	notify(q.available)
	return true
}

// Next waits for the oldest value or context cancellation.
func (q *Queue[T]) Next(ctx context.Context) (T, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, false
		}
		if value, ok := q.TryNext(); ok {
			return value, true
		}
		select {
		case <-q.available:
		case <-ctx.Done():
			var zero T
			return zero, false
		}
	}
}

// NextBefore waits for the oldest value until deadline. It returns false when
// the deadline expires or the context is canceled.
func (q *Queue[T]) NextBefore(ctx context.Context, deadline time.Time) (T, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, false
		}
		if value, ok := q.TryNext(); ok {
			return value, true
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			var zero T
			return zero, false
		}
		timer := time.NewTimer(remaining)
		select {
		case <-q.available:
			stopTimer(timer)
		case <-timer.C:
			var zero T
			return zero, false
		case <-ctx.Done():
			stopTimer(timer)
			var zero T
			return zero, false
		}
	}
}

// TryNext attempts one non-blocking dequeue.
func (q *Queue[T]) TryNext() (T, bool) {
	value, ok := q.values.TryPop()
	if !ok {
		var zero T
		return zero, false
	}
	notify(q.space)
	return value, true
}

// Len returns an upper-bound snapshot of the queued value count.
func (q *Queue[T]) Len() int {
	return int(q.values.Len())
}

func notify(signal chan struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

func stopTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}
