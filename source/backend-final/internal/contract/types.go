package contract

// CommandKind identifies the operation encoded in a hot-path Command.
type CommandKind uint8

const (
	CommandNone CommandKind = iota
	CommandPlaceLimit
	CommandPlaceMarket
	CommandCancel
	CommandMove
	CommandCredit
)

// OrderType identifies limit vs market order semantics.
type OrderType uint8

const (
	OrderTypeNone OrderType = iota
	OrderTypeLimit
	OrderTypeMarket
)

// QuantityUnit selects base-lot or quote-unit sizing.
type QuantityUnit uint8

const (
	QuantityUnitNone QuantityUnit = iota
	QuantityUnitBase
	QuantityUnitQuote
)

// TimeInForce controls resting vs immediate execution semantics.
type TimeInForce uint8

const (
	TimeInForceNone TimeInForce = iota
	TimeInForceGTC
	TimeInForceIOC
	TimeInForceFOK
)

// OrderStatus represents the lifecycle state of an order.
type OrderStatus uint8

const (
	OrderStatusNew OrderStatus = iota
	OrderStatusOpen
	OrderStatusPartiallyFilled
	OrderStatusFilled
	OrderStatusCanceled
	OrderStatusAccepted
	OrderStatusExpired
	OrderStatusRejected
)

// TerminationReason records why a non-filled order terminated.
type TerminationReason uint8

const (
	TerminationReasonNone TerminationReason = iota
	TerminationReasonIOCExpired
	TerminationReasonFOKUnfillable
	TerminationReasonDepthExhausted
	TerminationReasonProtectionTriggered
	TerminationReasonUserCanceled
	TerminationReasonLotSizeRemainder
)

// EventKind identifies the payload carried by a hot-path Event.
type EventKind uint8

const (
	EventKindNone EventKind = iota
	EventKindOrderState
	EventKindTrade
	EventKindBalanceChanged
)

// Command is the immutable, pointer-free (GC noscan) input to the pure
// deterministic cores. All non-determinism (clock, OrderID, WALIndex, Epoch,
// interned IDs) must be populated by the architecture shell before submission.
type Command struct {
	Epoch           uint64
	WALIndex        uint64
	OrderID         OrderID
	UserID          UserID
	Price           PriceTicks
	Size            QtyLots
	ProtectionPrice PriceTicks
	ReserveAmount   QuoteUnits
	Timestamp       int64
	ScaleVersion    uint32
	MarketID        MarketID
	MarketSlot      MarketSlot
	AssetID         AssetID
	Kind            CommandKind
	QuantityUnit    QuantityUnit
	TimeInForce     TimeInForce
	PriceScale      uint8
	QtyScale        uint8
	QuoteScale      uint8
	Bid             bool
}

// OrderSnapshot is a detached, pointer-free snapshot of an order state.
type OrderSnapshot struct {
	ID                OrderID
	UserID            UserID
	Price             PriceTicks
	Size              QtyLots
	OriginalSize      QtyLots
	FilledSize        QtyLots
	Timestamp         int64
	Status            OrderStatus
	Type              OrderType
	QuantityUnit      QuantityUnit
	TimeInForce       TimeInForce
	TerminationReason TerminationReason
	Bid               bool
}

// OrderStateEvent records a visible order lifecycle transition.
type OrderStateEvent struct {
	Order     OrderSnapshot
	Timestamp int64
}

// TradeEvent records one maker-taker fill.
type TradeEvent struct {
	TradeID      uint64
	AskOrder     OrderSnapshot
	BidOrder     OrderSnapshot
	Size         QtyLots
	Price        PriceTicks
	QuoteUnits   QuoteUnits
	Timestamp    int64
	AggressorBid bool
}

// BalanceEvent records the updated (available, frozen) snapshot of an account.
type BalanceEvent struct {
	UserID    UserID
	Available int64
	Frozen    int64
	Timestamp int64
	AssetID   AssetID
}

// Event is the immutable, pointer-free (GC noscan) envelope emitted into an
// EventBuffer borrowed from the architecture layer.
type Event struct {
	Epoch        uint64
	Sequence     uint64
	ScaleVersion uint32
	MarketID     MarketID
	MarketSlot   MarketSlot
	PriceScale   uint8
	QtyScale     uint8
	QuoteScale   uint8
	Kind         EventKind
	Order        OrderStateEvent
	Trade        TradeEvent
	Balance      BalanceEvent
}

// CommandOutcome holds the per-command result written in-place by a core
// into the architecture-owned outcomes slice.
type CommandOutcome struct {
	EventOffset uint32
	EventCount  uint16
	MatchCount  uint16
	Reject      RejectCode
	FinalStatus OrderStatus
	OrderOpen   bool
}
