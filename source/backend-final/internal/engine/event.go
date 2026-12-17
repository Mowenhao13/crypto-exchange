package engine

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventstream"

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
	// Epoch is the control-plane fencing fence for this emitted event. It is
	// copied into durable/async event paths so stale primaries cannot commit.
	Epoch        uint64
	Sequence     uint64
	Market       string
	PriceScale   uint8
	QtyScale     uint8
	QuoteScale   uint8
	ScaleVersion uint32
	Kind         EventKind
	Order        OrderStateEvent
	Trade        TradeEvent
}

// EventSink is the matching-core boundary for immutable event publication.
// Production may attach either a per-market SPSC queue or a shard MPSC queue.
type EventSink interface {
	Publish(Event)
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
	Size         QtyLots
	Price        PriceTicks
	QuoteUnits   QuoteUnits
	AggressorBid bool `json:"Bid"`
	Timestamp    int64
}

// EventQueue is the bounded SPSC handoff used between the matching core and the
// event router. Only the matching-core goroutine may publish, and only the
// router goroutine may consume.
type EventQueue = eventstream.Queue[Event]

func NewEventQueue(capacity int) *EventQueue {
	return eventstream.New[Event](capacity)
}
