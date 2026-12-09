package eventstream

import (
	"context"
	"runtime"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
)

// MPSCQueue adapts the bounded MPSC ring to the engine event sink contract.
// Multiple market writers may publish concurrently, while exactly one shard
// router consumes and fans the stream out to downstream SPSC queues.
type MPSCQueue[T any] struct {
	values *mpsc.Queue[T]
	space  chan struct{}
}

func NewMPSC[T any](capacity int) *MPSCQueue[T] {
	if capacity < 1 {
		panic("eventstream: MPSC capacity must be positive")
	}
	return &MPSCQueue[T]{
		values: mpsc.New[T](uint64(capacity)),
		space:  make(chan struct{}, 1),
	}
}

func (q *MPSCQueue[T]) Publish(value T) {
	q.PublishContext(context.Background(), value)
}

func (q *MPSCQueue[T]) PublishContext(ctx context.Context, value T) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return false
		}
		if q.values.TryEnqueue(value) {
			return true
		}
		select {
		case <-q.space:
		case <-ctx.Done():
			return false
		default:
			runtime.Gosched()
		}
	}
}

func (q *MPSCQueue[T]) Next(ctx context.Context) (T, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, false
		}
		value, status := q.values.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			notify(q.space)
			return value, true
		case mpsc.DequeuePending:
			runtime.Gosched()
		default:
			timer := time.NewTimer(10 * time.Millisecond)
			q.values.Wait(timer.C)
			stopTimer(timer)
		}
	}
}

func (q *MPSCQueue[T]) TryNext() (T, bool) {
	value, status := q.values.TryDequeue()
	if status != mpsc.DequeueReady {
		var zero T
		return zero, false
	}
	notify(q.space)
	return value, true
}

func (q *MPSCQueue[T]) Len() int {
	return int(q.values.Len())
}
