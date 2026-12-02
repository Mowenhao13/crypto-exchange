package engine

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
// core to persistence and broadcast workers. The channel element is Event, a
// value type, so publishing never transfers ownership of an internal *Order.
type EventQueue struct {
	events chan Event
}

func NewEventQueue(capacity int) *EventQueue {
	if capacity < 1 {
		panic("engine: event queue capacity must be positive")
	}
	return &EventQueue{events: make(chan Event, capacity)}
}

// Publish applies backpressure when the queue is full. Callers must not mutate
// an event after publishing it.
func (q *EventQueue) Publish(event Event) {
	q.events <- event
}

// Events exposes the receive side of the value-carrying event channel.
func (q *EventQueue) Events() <-chan Event {
	return q.events
}
