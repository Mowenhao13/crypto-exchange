package engine

import (
	"context"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/spsc"
)

// EventKind identifies the payload carried by an Event.
type EventKind uint8

const (
	EventKindOrderState EventKind = iota + 1
	EventKindTrade
)

func (k EventKind) String() string {
	switch k {
	case EventKindOrderState:
		return "ORDER_STATE"
	case EventKindTrade:
		return "TRADE"
	default:
		return "UNKNOWN"
	}
}

// Event is the immutable value envelope emitted by the matching core.
// Exactly one payload is populated according to Kind.
type Event struct {
	Sequence uint64
	Market   string
	Kind     EventKind
	Order    OrderStateEvent
	Trade    TradeEvent
}

// OrderStateEvent contains a detached order snapshot at the moment a state
// transition becomes visible outside the matching core.
type OrderStateEvent struct {
	Order     OrderSnapshot
	Timestamp int64
}

// TradeEvent contains detached snapshots of both sides of a trade. AggressorBid
// reports the taker side and retains the existing "Bid" JSON field.
type TradeEvent struct {
	TradeID      uint64
	AskOrder     OrderSnapshot
	BidOrder     OrderSnapshot
	Size         float64
	Price        float64
	AggressorBid bool `json:"Bid"`
	Timestamp    int64
}

// EventQueue is a bounded asynchronous handoff from the single-writer matching
// core to persistence and broadcast workers. Event values live in an SPSC ring;
// channels only provide blocking and wake-up signals.
type EventQueue struct {
	events    *spsc.Ring[Event]
	available chan struct{}
	space     chan struct{}
}

func NewEventQueue(capacity int) *EventQueue {
	if capacity < 1 {
		panic("engine: event queue capacity must be positive")
	}
	return &EventQueue{
		events:    spsc.New[Event](uint64(capacity)),
		available: make(chan struct{}, 1),
		space:     make(chan struct{}, 1),
	}
}

// Publish applies backpressure when the queue is full. Callers must not mutate
// an event after publishing it. Only the matching-core goroutine may publish.
func (q *EventQueue) Publish(event Event) {
	for {
		if q.events.TryPush(event) {
			notify(q.available)
			return
		}
		<-q.space
	}
}

// TryPublish publishes without blocking and reports whether space was available.
func (q *EventQueue) TryPublish(event Event) bool {
	if !q.events.TryPush(event) {
		return false
	}
	notify(q.available)
	return true
}

// Next waits for the oldest event or context cancellation. Only one goroutine
// may consume from an EventQueue.
func (q *EventQueue) Next(ctx context.Context) (Event, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return Event{}, false
		}
		if event, ok := q.TryNext(); ok {
			return event, true
		}
		select {
		case <-q.available:
		case <-ctx.Done():
			return Event{}, false
		}
	}
}

// TryNext returns the oldest event without blocking.
func (q *EventQueue) TryNext() (Event, bool) {
	event, ok := q.events.TryPop()
	if !ok {
		return Event{}, false
	}
	notify(q.space)
	return event, true
}

// Len returns an upper-bound snapshot of the queued event count.
func (q *EventQueue) Len() int {
	return int(q.events.Len())
}

func notify(signal chan struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}
