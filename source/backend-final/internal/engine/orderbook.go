package engine

import (
	"errors"
	"fmt"
	"math"
	"sync"
)

var ErrEventQueueAlreadySet = errors.New("engine: event queue already set")

type OrderType uint8

const (
	OrderTypeLimit OrderType = iota + 1
	OrderTypeMarket
)

func (t OrderType) String() string {
	switch t {
	case OrderTypeLimit:
		return "LIMIT"
	case OrderTypeMarket:
		return "MARKET"
	default:
		return "UNKNOWN"
	}
}

type QuantityUnit uint8

const (
	QuantityUnitBase QuantityUnit = iota + 1
	QuantityUnitQuote
)

func (u QuantityUnit) String() string {
	switch u {
	case QuantityUnitBase:
		return "BASE"
	case QuantityUnitQuote:
		return "QUOTE"
	default:
		return "UNKNOWN"
	}
}

type TimeInForce uint8

const (
	TimeInForceGTC TimeInForce = iota + 1
	TimeInForceIOC
	TimeInForceFOK
)

func (t TimeInForce) String() string {
	switch t {
	case TimeInForceGTC:
		return "GTC"
	case TimeInForceIOC:
		return "IOC"
	case TimeInForceFOK:
		return "FOK"
	default:
		return "UNKNOWN"
	}
}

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

func (r TerminationReason) String() string {
	switch r {
	case TerminationReasonNone:
		return "NONE"
	case TerminationReasonIOCExpired:
		return "IOC_EXPIRED"
	case TerminationReasonFOKUnfillable:
		return "FOK_UNFILLABLE"
	case TerminationReasonDepthExhausted:
		return "DEPTH_EXHAUSTED"
	case TerminationReasonProtectionTriggered:
		return "PROTECTION_TRIGGERED"
	case TerminationReasonUserCanceled:
		return "USER_CANCELED"
	case TerminationReasonLotSizeRemainder:
		return "LOT_SIZE_REMAINDER"
	default:
		return "UNKNOWN"
	}
}

type MarketRules struct {
	PriceTick   float64
	BaseLotSize float64
	QuoteStep   float64

	priceTickInv   float64
	baseLotSizeInv float64
	quoteStepInv   float64
}

func DefaultMarketRules() MarketRules {
	return MarketRules{
		PriceTick:   0.00000001,
		BaseLotSize: 0.00000001,
		QuoteStep:   0.000001,
	}.normalized()
}

func (r MarketRules) normalized() MarketRules {
	r.priceTickInv = 1 / r.PriceTick
	r.baseLotSizeInv = 1 / r.BaseLotSize
	r.quoteStepInv = 1 / r.QuoteStep
	return r
}

func (r MarketRules) Validate() error {
	steps := []struct {
		name  string
		value float64
	}{
		{name: "price tick", value: r.PriceTick},
		{name: "base lot", value: r.BaseLotSize},
		{name: "quote step", value: r.QuoteStep},
	}
	for _, step := range steps {
		if step.value <= 0 || math.IsNaN(step.value) || math.IsInf(step.value, 0) {
			return fmt.Errorf("%s must be finite and positive", step.name)
		}
	}
	return nil
}

func (r MarketRules) ValidatePrice(price float64) error {
	if price <= 0 || math.IsNaN(price) || math.IsInf(price, 0) {
		return fmt.Errorf("price must be finite and positive")
	}
	if !alignedToStep(price, r.PriceTick, r.priceTickInv) {
		return fmt.Errorf("price %v is not aligned to tick %v", price, r.PriceTick)
	}
	return nil
}

func (r MarketRules) ValidateBaseQuantity(quantity float64) error {
	if quantity <= 0 || math.IsNaN(quantity) || math.IsInf(quantity, 0) {
		return fmt.Errorf("base quantity must be finite and positive")
	}
	if !alignedToStep(quantity, r.BaseLotSize, r.baseLotSizeInv) {
		return fmt.Errorf("base quantity %v is not aligned to lot %v", quantity, r.BaseLotSize)
	}
	return nil
}

func (r MarketRules) ValidateQuoteQuantity(quantity float64) error {
	if quantity <= 0 || math.IsNaN(quantity) || math.IsInf(quantity, 0) {
		return fmt.Errorf("quote quantity must be finite and positive")
	}
	if !alignedToStep(quantity, r.QuoteStep, r.quoteStepInv) {
		return fmt.Errorf("quote quantity %v is not aligned to step %v", quantity, r.QuoteStep)
	}
	return nil
}

func alignedToStep(value, step, inverse float64) bool {
	if inverse == 0 {
		inverse = 1 / step
	}
	ratio := value * inverse
	return math.Abs(ratio-math.Round(ratio)) <= math.Max(1e-9, math.Abs(ratio)*1e-12)
}

func floorToStep(value, step float64) float64 {
	if value <= 0 {
		return 0
	}
	ratio := value / step
	return math.Round(math.Floor(ratio+1e-12)) * step
}

func floorToStepInverse(value, step, inverse float64) float64 {
	if value <= 0 {
		return 0
	}
	if inverse == 0 {
		inverse = 1 / step
	}
	ratio := value * inverse
	return math.Round(math.Floor(ratio+1e-12)) / inverse
}

type OrderStatus uint8

const quantityEpsilon = 1e-12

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

func (s OrderStatus) String() string {
	switch s {
	case OrderStatusNew:
		return "NEW"
	case OrderStatusAccepted:
		return "ACCEPTED"
	case OrderStatusOpen:
		return "OPEN"
	case OrderStatusPartiallyFilled:
		return "PARTIALLY_FILLED"
	case OrderStatusFilled:
		return "FILLED"
	case OrderStatusCanceled:
		return "CANCELED"
	case OrderStatusExpired:
		return "EXPIRED"
	case OrderStatusRejected:
		return "REJECTED"
	default:
		return "UNKNOWN"
	}
}

type Order struct {
	ID                OrderID
	UserID            int64
	Size              float64
	OriginalSize      float64
	FilledSize        float64
	Bid               bool
	Timestamp         int64
	Status            OrderStatus
	Type              OrderType
	QuantityUnit      QuantityUnit
	TimeInForce       TimeInForce
	ProtectionPrice   float64
	TerminationReason TerminationReason

	// Internal arena indices are never exposed outside the engine package.
	limitIdx uint32
	prevIdx  uint32
	nextIdx  uint32

	poolShard uint32
	poolSlot  uint32
	pooled    bool
}

type OrderSpec struct {
	ID              OrderID
	UserID          int64
	Size            float64
	Bid             bool
	Timestamp       int64
	Type            OrderType
	QuantityUnit    QuantityUnit
	TimeInForce     TimeInForce
	ProtectionPrice float64
}

// NewOrderWithID is the deterministic constructor used by replay and tests.
// External ingress must obtain the ID from OrderIDSequencer.
func NewOrderWithID(id OrderID, userID int64, size float64, bid bool, timestamp int64) *Order {
	return NewOrderWithSpec(OrderSpec{
		ID:        id,
		UserID:    userID,
		Size:      size,
		Bid:       bid,
		Timestamp: timestamp,
	})
}

func NewOrderWithSpec(spec OrderSpec) *Order {
	o := &Order{}
	applyOrderSpec(o, spec)
	return o
}

func applyOrderSpec(o *Order, spec OrderSpec) {
	o.prepare(spec.ID, spec.UserID, spec.Size, spec.Bid, spec.Timestamp)
	if spec.Type != 0 {
		o.Type = spec.Type
	}
	if spec.QuantityUnit != 0 {
		o.QuantityUnit = spec.QuantityUnit
	}
	if spec.TimeInForce != 0 {
		o.TimeInForce = spec.TimeInForce
	}
	o.ProtectionPrice = spec.ProtectionPrice
}

func (o *Order) prepare(id OrderID, userID int64, size float64, bid bool, timestamp int64) {
	o.ID = id
	o.UserID = userID
	o.Size = size
	o.OriginalSize = size
	o.FilledSize = 0
	o.Bid = bid
	o.Timestamp = timestamp
	o.Status = OrderStatusNew
	o.Type = OrderTypeLimit
	o.QuantityUnit = QuantityUnitBase
	o.TimeInForce = TimeInForceGTC
	o.ProtectionPrice = 0
	o.TerminationReason = TerminationReasonNone
	o.limitIdx = invalidIdx
	o.prevIdx = invalidIdx
	o.nextIdx = invalidIdx
	o.pooled = false
}

func (o *Order) reset() {
	*o = Order{
		limitIdx: invalidIdx,
		prevIdx:  invalidIdx,
		nextIdx:  invalidIdx,
	}
}

func (o *Order) String() string {
	return fmt.Sprintf("[size: %.2f] | [id: %d]", o.Size, o.ID)
}

func (o *Order) Side() string {
	if o.Bid {
		return "BID"
	}
	return "ASK"
}

func (o *Order) IsFilled() bool {
	return o.Size <= quantityEpsilon
}

func (o *Order) fill(size float64) {
	o.Size -= size
	o.FilledSize += size
}

func (o *Order) spec() OrderSpec {
	return OrderSpec{
		ID:              o.ID,
		UserID:          o.UserID,
		Size:            o.OriginalSize,
		Bid:             o.Bid,
		Timestamp:       o.Timestamp,
		Type:            o.Type,
		QuantityUnit:    o.QuantityUnit,
		TimeInForce:     o.TimeInForce,
		ProtectionPrice: o.ProtectionPrice,
	}
}

func (o *Order) copySnapshot(snapshot OrderSnapshot) {
	poolShard, poolSlot := o.poolShard, o.poolSlot
	*o = Order{
		ID:                snapshot.ID,
		UserID:            snapshot.UserID,
		Size:              snapshot.Size,
		OriginalSize:      snapshot.OriginalSize,
		FilledSize:        snapshot.FilledSize,
		Bid:               snapshot.Bid,
		Timestamp:         snapshot.Timestamp,
		Status:            snapshot.Status,
		Type:              snapshot.Type,
		QuantityUnit:      snapshot.QuantityUnit,
		TimeInForce:       snapshot.TimeInForce,
		ProtectionPrice:   0,
		TerminationReason: snapshot.TerminationReason,
		limitIdx:          invalidIdx,
		prevIdx:           invalidIdx,
		nextIdx:           invalidIdx,
		poolShard:         poolShard,
		poolSlot:          poolSlot,
	}
}

// Limit is one price level. Orders are linked by uint32 indices in FIFO order,
// while the price index stores uint32 limit slots in a fixed-fanout B-tree.
type Limit struct {
	Price       float64
	TotalVolume float64

	headIdx     uint32
	tailIdx     uint32
	size        int
	freeNextIdx uint32
	inUse       bool
}

func (l *Limit) reset(price float64) {
	l.Price = price
	l.TotalVolume = 0
	l.headIdx = invalidIdx
	l.tailIdx = invalidIdx
	l.size = 0
	l.freeNextIdx = invalidIdx
}

func (l *Limit) Len() int {
	return l.size
}

func (l *Limit) peekIdx() uint32 {
	return l.headIdx
}

func (l *Limit) Orders(arena *orderArena) []OrderSnapshot {
	orders := make([]OrderSnapshot, 0, l.size)
	for orderIdx := l.headIdx; orderIdx != invalidIdx; {
		order := arena.slot(orderIdx)
		if order == nil {
			break
		}
		orders = append(orders, snapshotOrder(order, l.Price))
		orderIdx = order.nextIdx
	}
	return orders
}

func (l *Limit) add(orders *orderArena, limitIdx uint32, o *Order) {
	orderIdx := o.poolSlot
	o.limitIdx = limitIdx
	o.prevIdx = l.tailIdx
	o.nextIdx = invalidIdx
	if l.tailIdx == invalidIdx {
		l.headIdx = orderIdx
	} else {
		tail := orders.slot(l.tailIdx)
		if tail != nil {
			tail.nextIdx = orderIdx
		}
	}
	l.tailIdx = orderIdx
	l.size++
}

func (l *Limit) unlink(orders *orderArena, o *Order) {
	if o.prevIdx == invalidIdx {
		l.headIdx = o.nextIdx
	} else {
		prev := orders.slot(o.prevIdx)
		if prev != nil {
			prev.nextIdx = o.nextIdx
		}
	}
	if o.nextIdx == invalidIdx {
		l.tailIdx = o.prevIdx
	} else {
		next := orders.slot(o.nextIdx)
		if next != nil {
			next.prevIdx = o.prevIdx
		}
	}
	o.limitIdx = invalidIdx
	o.prevIdx = invalidIdx
	o.nextIdx = invalidIdx
	l.size--
}

type OrderSnapshot struct {
	ID                OrderID
	UserID            int64
	Price             float64
	Size              float64
	OriginalSize      float64
	FilledSize        float64
	Timestamp         int64
	Type              OrderType
	QuantityUnit      QuantityUnit
	TimeInForce       TimeInForce
	Bid               bool
	Status            OrderStatus
	TerminationReason TerminationReason
}

type BookLevel struct {
	Price       float64
	TotalVolume float64
	Orders      []OrderSnapshot
}

func snapshotOrder(o *Order, price float64) OrderSnapshot {
	return OrderSnapshot{
		ID:                o.ID,
		UserID:            o.UserID,
		Price:             price,
		Size:              o.Size,
		OriginalSize:      o.OriginalSize,
		FilledSize:        o.FilledSize,
		Timestamp:         o.Timestamp,
		Type:              o.Type,
		QuantityUnit:      o.QuantityUnit,
		TimeInForce:       o.TimeInForce,
		Bid:               o.Bid,
		Status:            o.Status,
		TerminationReason: o.TerminationReason,
	}
}

// Orderbook is the in-memory matching core for one market. The mutex is a
// transitional compatibility boundary for the current HTTP demo; the target
// deployment owns one Orderbook per single-writer sequencer goroutine.
type Orderbook struct {
	mu sync.RWMutex

	asks  priceTree
	bids  priceTree
	rules MarketRules

	orders     map[OrderID]uint32
	trades     []TradeEvent
	keepTrades bool

	askVolume float64
	bidVolume float64

	market         string
	events         *EventQueue
	nextEventIndex uint64
	orderPool      *OrderPool
	orderPoolShard int
	singleWriter   bool
	localOrders    orderArena
	ordersArena    *orderArena
	limits         limitArena
	priceNodes     priceNodePool
	scratchOrder   Order
}

// OrderbookOptions controls trade retention, single-writer lock bypass, and
// arena sizing. Without an OrderPool the book uses a growable chunked arena.
type OrderbookOptions struct {
	KeepTrades              bool
	SingleWriter            bool
	OrderPool               *OrderPool
	OrderPoolShard          int
	OrderPoolCapacity       int
	InitialOrderMapCapacity int
	// LimitPoolCapacity is retained for source compatibility. Limits are always
	// recycled through the chunked limit arena.
	LimitPoolCapacity     int
	PriceNodePoolCapacity int
}

func NewOrderbook() *Orderbook {
	return NewOrderbookWithTradeHistory(true)
}

// NewOrderbookWithTradeHistory configures whether TradesSnapshot retains the
// full execution history. Live deployments that already publish every trade
// event should disable this retention to avoid an unbounded in-memory archive.
func NewOrderbookWithTradeHistory(keepTrades bool) *Orderbook {
	return NewOrderbookWithOptions(OrderbookOptions{KeepTrades: keepTrades})
}

func NewOrderbookWithOptions(options OrderbookOptions) *Orderbook {
	var pool *OrderPool
	if options.OrderPoolCapacity < 0 {
		panic("engine: order pool capacity must not be negative")
	}
	if options.InitialOrderMapCapacity < 0 {
		panic("engine: initial order map capacity must not be negative")
	}
	if options.LimitPoolCapacity < 0 {
		panic("engine: limit pool capacity must not be negative")
	}
	if options.PriceNodePoolCapacity < 0 {
		panic("engine: price node pool capacity must not be negative")
	}
	shard := 0
	if options.OrderPool != nil {
		if options.OrderPoolShard < 0 || options.OrderPoolShard >= len(options.OrderPool.shards) {
			panic("engine: order pool shard out of range")
		}
		pool = options.OrderPool
		shard = options.OrderPoolShard
	} else if options.OrderPoolCapacity > 0 {
		pool = NewOrderPool(options.OrderPoolCapacity, 1)
	}
	mapCap := options.InitialOrderMapCapacity
	if mapCap == 0 && options.OrderPoolCapacity > 0 {
		mapCap = options.OrderPoolCapacity
	}
	ob := &Orderbook{
		asks:           priceTree{bestIdx: invalidIdx},
		bids:           priceTree{bid: true, bestIdx: invalidIdx},
		rules:          DefaultMarketRules(),
		orders:         make(map[OrderID]uint32, mapCap),
		keepTrades:     options.KeepTrades,
		singleWriter:   options.SingleWriter,
		orderPool:      pool,
		orderPoolShard: shard,
		localOrders:    newGrowableOrderArena(),
		limits:         newLimitArena(),
		priceNodes:     priceNodePool{capacity: options.PriceNodePoolCapacity},
	}
	if pool != nil {
		ob.ordersArena = pool.arena(shard)
	} else {
		ob.ordersArena = &ob.localOrders
	}
	ob.scratchOrder.reset()
	return ob
}

func (ob *Orderbook) lockWrite() {
	if !ob.singleWriter {
		ob.mu.Lock()
	}
}

func (ob *Orderbook) unlockWrite() {
	if !ob.singleWriter {
		ob.mu.Unlock()
	}
}

func (ob *Orderbook) lockRead() {
	if !ob.singleWriter {
		ob.mu.RLock()
	}
}

func (ob *Orderbook) unlockRead() {
	if !ob.singleWriter {
		ob.mu.RUnlock()
	}
}

func (ob *Orderbook) orderArena() *orderArena {
	return ob.ordersArena
}

func (ob *Orderbook) acquireOrder(spec OrderSpec) (uint32, *Order, error) {
	arena := ob.orderArena()
	idx, order, ok := arena.acquireSpec(ob.orderPoolShard, spec)
	if !ok {
		capacity := int(arena.capacity)
		if arena.growable {
			capacity = 0
		}
		return invalidIdx, nil, fmt.Errorf("%w: capacity=%d", ErrOrderPoolExhausted, capacity)
	}
	return idx, order, nil
}

func (ob *Orderbook) orderAt(idx uint32) *Order {
	return ob.orderArena().slot(idx)
}

func (ob *Orderbook) releaseOrderIdx(idx uint32) {
	if idx != invalidIdx {
		ob.orderArena().release(idx)
	}
}

func (ob *Orderbook) orderSnapshot(idx uint32) (OrderSnapshot, bool) {
	order := ob.orderAt(idx)
	if order == nil || order.limitIdx == invalidIdx {
		return OrderSnapshot{}, false
	}
	limit := ob.limits.slot(order.limitIdx)
	if limit == nil {
		return OrderSnapshot{}, false
	}
	return snapshotOrder(order, limit.Price), true
}

func (ob *Orderbook) acquireLimit(price float64) uint32 {
	return ob.limits.acquire(price)
}

func (ob *Orderbook) releaseLimit(idx uint32) {
	ob.limits.release(idx)
}

func (ob *Orderbook) SetMarketRules(rules MarketRules) error {
	if err := rules.Validate(); err != nil {
		return err
	}
	ob.lockWrite()
	defer ob.unlockWrite()
	if len(ob.orders) != 0 || ob.asks.root != nil || ob.bids.root != nil {
		return ErrBookNotEmpty
	}
	ob.rules = rules.normalized()
	return nil
}

func (ob *Orderbook) MarketRules() MarketRules {
	ob.lockRead()
	defer ob.unlockRead()
	return ob.rules
}

// NewOrderbookWithEventQueue creates a market orderbook that emits value-only
// events while it still holds the orderbook lock, preserving event order.
func NewOrderbookWithEventQueue(market string, events *EventQueue) *Orderbook {
	if market == "" {
		panic("engine: event market must not be empty")
	}
	if events == nil {
		panic("engine: event queue must not be nil")
	}
	ob := NewOrderbook()
	ob.market = market
	ob.events = events
	return ob
}

// SetEventQueue attaches an event sink to a recovered book. It rejects
// replacing an existing sink so event ownership remains unambiguous.
func (ob *Orderbook) SetEventQueue(market string, events *EventQueue) error {
	if market == "" {
		return fmt.Errorf("engine: event market must not be empty")
	}
	if events == nil {
		return fmt.Errorf("engine: event queue must not be nil")
	}

	ob.lockWrite()
	defer ob.unlockWrite()
	if ob.events != nil {
		return ErrEventQueueAlreadySet
	}
	ob.market = market
	ob.events = events
	return nil
}

func (ob *Orderbook) PlaceLimitOrder(price float64, o *Order) ([]TradeEvent, error) {
	if err := validateOrder(o); err != nil {
		return nil, err
	}
	trades, snapshot, err := ob.placeLimitOrderSpecWithSnapshot(price, o.spec(), true)
	if snapshot.ID != 0 {
		o.copySnapshot(snapshot)
	}
	return trades, err
}

func (ob *Orderbook) placeLimitOrderLocked(
	price float64,
	o *Order,
	orderIdx uint32,
	reusableLimitIdx uint32,
	existing bool,
	prevalidated bool,
	collectTrades bool,
) ([]TradeEvent, error) {
	if !prevalidated {
		rules := ob.rules
		if err := rules.ValidatePrice(price); err != nil {
			return nil, fmt.Errorf("invalid limit price: %w", err)
		}
		if err := rules.ValidateBaseQuantity(o.OriginalSize); err != nil {
			return nil, err
		}
	}

	if !existing {
		if _, exists := ob.orders[o.ID]; exists {
			return nil, fmt.Errorf("order %d already exists", o.ID)
		}
	}

	o.Type = OrderTypeLimit
	o.ProtectionPrice = 0
	o.TerminationReason = TerminationReasonNone
	timestamp := o.Timestamp
	o.Status = OrderStatusNew
	ob.emitOrderState(o, price, OrderStatusAccepted, timestamp)
	if o.TimeInForce == TimeInForceFOK && !ob.canFillLimit(o, price) {
		o.Status = OrderStatusExpired
		o.TerminationReason = TerminationReasonFOKUnfillable
		ob.emitOrderState(o, price, o.Status, timestamp)
		if existing {
			delete(ob.orders, o.ID)
		}
		return nil, nil
	}
	trades, matchCount := ob.match(o, price, timestamp, collectTrades)

	if !o.IsFilled() {
		if o.TimeInForce == TimeInForceIOC {
			o.Status = OrderStatusExpired
			o.TerminationReason = TerminationReasonIOCExpired
			ob.emitOrderState(o, price, o.Status, timestamp)
			if existing {
				delete(ob.orders, o.ID)
			}
			return trades, nil
		}

		limit := ob.limit(o.Bid, price)
		if limit == invalidIdx {
			if reusableLimitIdx != invalidIdx {
				reusable := ob.limits.slot(reusableLimitIdx)
				if reusable != nil {
					reusable.reset(price)
					reusable.inUse = true
				}
				limit = reusableLimitIdx
			} else {
				limit = ob.acquireLimit(price)
			}
			if o.Bid {
				ob.bids.insert(&ob.priceNodes, &ob.limits, limit)
			} else {
				ob.asks.insert(&ob.priceNodes, &ob.limits, limit)
			}
		} else if reusableLimitIdx != invalidIdx {
			ob.releaseLimit(reusableLimitIdx)
		}
		limitRef := ob.limits.slot(limit)
		if limitRef == nil {
			return nil, fmt.Errorf("limit slot %d is invalid", limit)
		}
		limitRef.add(ob.orderArena(), limit, o)
		limitRef.TotalVolume += o.Size
		ob.addVolume(o.Bid, o.Size)
		if !existing {
			ob.orders[o.ID] = orderIdx
		}
		if matchCount > 0 {
			o.Status = OrderStatusPartiallyFilled
		} else {
			o.Status = OrderStatusOpen
		}
	} else {
		o.Status = OrderStatusFilled
		if existing {
			delete(ob.orders, o.ID)
		}
	}

	ob.emitOrderState(o, price, o.Status, timestamp)
	return trades, nil
}

// PlaceLimitOrderSpec uses the orderbook pool for orders that may rest on the
// book and runs terminal IOC/FOK orders on an in-place scratch slot with zero
// heap allocations.
func (ob *Orderbook) PlaceLimitOrderSpec(price float64, spec OrderSpec) ([]TradeEvent, error) {
	trades, _, err := ob.placeLimitOrderSpecWithSnapshot(price, spec, true)
	return trades, err
}

// PlaceLimitOrderSpecNoTrades executes a limit order spec without allocating or
// returning a TradeEvent slice. Published events and KeepTrades remain intact.
func (ob *Orderbook) PlaceLimitOrderSpecNoTrades(price float64, spec OrderSpec) error {
	_, _, err := ob.placeLimitOrderSpecWithSnapshot(price, spec, false)
	return err
}

func (ob *Orderbook) placeLimitOrderSpecWithSnapshot(
	price float64,
	spec OrderSpec,
	collectTrades bool,
) ([]TradeEvent, OrderSnapshot, error) {
	if spec.QuantityUnit != 0 && spec.QuantityUnit != QuantityUnitBase {
		return nil, OrderSnapshot{}, fmt.Errorf("quote quantity limit orders are not implemented")
	}
	if spec.TimeInForce == 0 {
		spec.TimeInForce = TimeInForceGTC
	}
	if spec.TimeInForce != TimeInForceGTC &&
		spec.TimeInForce != TimeInForceIOC &&
		spec.TimeInForce != TimeInForceFOK {
		return nil, OrderSnapshot{}, fmt.Errorf("unsupported limit time in force %s", spec.TimeInForce)
	}
	if spec.ID == 0 {
		return nil, OrderSnapshot{}, fmt.Errorf("order id must be positive")
	}
	if spec.Size <= 0 || math.IsNaN(spec.Size) || math.IsInf(spec.Size, 0) {
		return nil, OrderSnapshot{}, fmt.Errorf("order size must be finite and positive")
	}
	if spec.Timestamp <= 0 {
		return nil, OrderSnapshot{}, fmt.Errorf("order timestamp must be positive")
	}

	ob.lockWrite()
	if spec.TimeInForce == TimeInForceIOC || spec.TimeInForce == TimeInForceFOK {
		o := &ob.scratchOrder
		applyOrderSpec(o, spec)
		trades, err := ob.placeLimitOrderLocked(
			price,
			o,
			invalidIdx,
			invalidIdx,
			false,
			false,
			collectTrades,
		)
		snapshot := OrderSnapshot{}
		if err == nil {
			snapshot = snapshotOrder(o, price)
		}
		o.reset()
		ob.unlockWrite()
		return trades, snapshot, err
	}

	orderIdx, o, err := ob.acquireOrder(spec)
	if err != nil {
		ob.unlockWrite()
		return nil, OrderSnapshot{}, err
	}
	trades, err := ob.placeLimitOrderLocked(
		price,
		o,
		orderIdx,
		invalidIdx,
		false,
		false,
		collectTrades,
	)
	snapshot := OrderSnapshot{}
	if err == nil {
		snapshot = snapshotOrder(o, price)
	}
	if err != nil || o.limitIdx == invalidIdx {
		ob.releaseOrderIdx(orderIdx)
	}
	ob.unlockWrite()
	return trades, snapshot, err
}

// MoveOrderByIDAt atomically keeps an existing GTC order ID while changing its
// price and size. The eligible move behavior is equivalent to canceling and
// reinserting the order: queue priority is lost, original/fill sizes restart,
// and the order receives the new timestamp. Inputs are validated before any
// book mutation, so a rejected move leaves the original order untouched.
func (ob *Orderbook) MoveOrderByIDAt(
	id OrderID,
	price float64,
	size float64,
	timestamp int64,
) ([]TradeEvent, error) {
	ob.lockWrite()
	trades, err := ob.moveOrderLocked(id, price, size, timestamp, true)
	ob.unlockWrite()
	return trades, err
}

// MoveOrderByIDAtNoTrades moves an existing GTC order without allocating or
// returning a TradeEvent slice.
func (ob *Orderbook) MoveOrderByIDAtNoTrades(
	id OrderID,
	price float64,
	size float64,
	timestamp int64,
) error {
	ob.lockWrite()
	_, err := ob.moveOrderLocked(id, price, size, timestamp, false)
	ob.unlockWrite()
	return err
}

func (ob *Orderbook) moveOrderLocked(
	id OrderID,
	price float64,
	size float64,
	timestamp int64,
	collectTrades bool,
) ([]TradeEvent, error) {
	orderIdx, ok := ob.orders[id]
	if !ok {
		return nil, fmt.Errorf("order %d not found", id)
	}
	o := ob.orderAt(orderIdx)
	if o == nil || o.limitIdx == invalidIdx {
		return nil, fmt.Errorf("order %d is not open", id)
	}
	rules := ob.rules
	oldLimitIdx := o.limitIdx
	oldLimit := ob.limits.slot(oldLimitIdx)
	if oldLimit == nil {
		return nil, fmt.Errorf("order %d has invalid limit", id)
	}
	oldPrice := oldLimit.Price
	oldSize := o.Size
	if price != oldPrice {
		if err := rules.ValidatePrice(price); err != nil {
			return nil, fmt.Errorf("invalid limit price: %w", err)
		}
	}
	if size != oldSize {
		if err := rules.ValidateBaseQuantity(size); err != nil {
			return nil, err
		}
	}
	if timestamp <= 0 {
		timestamp = o.Timestamp
	}

	oldBid := o.Bid
	oldUserID := o.UserID
	spec := OrderSpec{
		ID:           id,
		UserID:       oldUserID,
		Size:         size,
		Bid:          oldBid,
		Timestamp:    timestamp,
		Type:         OrderTypeLimit,
		QuantityUnit: QuantityUnitBase,
		TimeInForce:  TimeInForceGTC,
	}

	if price == oldPrice {
		ob.addVolume(oldBid, -oldSize)
		oldLimit.TotalVolume -= oldSize
		oldLimit.unlink(ob.orderArena(), o)

		o.Status = OrderStatusCanceled
		o.TerminationReason = TerminationReasonUserCanceled
		ob.emitOrderState(o, oldPrice, o.Status, timestamp)

		applyOrderSpec(o, spec)
		ob.emitOrderState(o, price, OrderStatusAccepted, timestamp)

		oldLimit.add(ob.orderArena(), oldLimitIdx, o)
		oldLimit.TotalVolume += size
		ob.addVolume(oldBid, size)
		o.Status = OrderStatusOpen
		ob.emitOrderState(o, price, o.Status, timestamp)
		return nil, nil
	}

	ob.addVolume(oldBid, -oldSize)
	oldLimit.TotalVolume -= oldSize
	oldLimit.unlink(ob.orderArena(), o)

	reusableLimitIdx := invalidIdx
	if oldLimit.size == 0 {
		if oldBid {
			ob.bids.remove(&ob.priceNodes, &ob.limits, oldPrice)
		} else {
			ob.asks.remove(&ob.priceNodes, &ob.limits, oldPrice)
		}
		reusableLimitIdx = oldLimitIdx
	}

	o.Status = OrderStatusCanceled
	o.TerminationReason = TerminationReasonUserCanceled
	ob.emitOrderState(o, oldPrice, o.Status, timestamp)
	applyOrderSpec(o, spec)
	trades, err := ob.placeLimitOrderLocked(
		price,
		o,
		orderIdx,
		reusableLimitIdx,
		true,
		true,
		collectTrades,
	)
	if reusableLimitIdx != invalidIdx && o.limitIdx == invalidIdx {
		ob.releaseLimit(reusableLimitIdx)
	}
	if err == nil && o.limitIdx == invalidIdx {
		ob.releaseOrderIdx(orderIdx)
	}
	return trades, err
}

func (ob *Orderbook) canFillLimit(incoming *Order, limitPrice float64) bool {
	remaining := incoming.Size
	fillable := false
	tree := &ob.bids
	if incoming.Bid {
		tree = &ob.asks
	}
	tree.walkUntil(&ob.limits, func(_ uint32, level *Limit) bool {
		if !crosses(incoming.Bid, level.Price, limitPrice) {
			return false
		}
		if level.TotalVolume >= remaining {
			fillable = true
			return false
		}
		remaining -= level.TotalVolume
		return true
	})
	return fillable
}

func (ob *Orderbook) PlaceMarketOrder(o *Order) ([]TradeEvent, error) {
	if err := validateOrder(o); err != nil {
		return nil, err
	}
	quantityUnit := o.QuantityUnit
	if quantityUnit == 0 {
		quantityUnit = QuantityUnitBase
	}
	if quantityUnit != QuantityUnitBase && quantityUnit != QuantityUnitQuote {
		return nil, fmt.Errorf("unsupported market quantity unit %s", quantityUnit)
	}
	if quantityUnit == QuantityUnitQuote && !o.Bid {
		return nil, fmt.Errorf("quote quantity is only supported for market buys")
	}
	if o.ProtectionPrice < 0 ||
		math.IsNaN(o.ProtectionPrice) ||
		math.IsInf(o.ProtectionPrice, 0) {
		return nil, fmt.Errorf("market protection price must be finite and non-negative")
	}

	ob.lockWrite()
	defer ob.unlockWrite()
	rules := ob.rules
	if quantityUnit == QuantityUnitQuote {
		if err := rules.ValidateQuoteQuantity(o.OriginalSize); err != nil {
			return nil, err
		}
	} else if err := rules.ValidateBaseQuantity(o.OriginalSize); err != nil {
		return nil, err
	}
	if o.ProtectionPrice > 0 {
		if err := rules.ValidatePrice(o.ProtectionPrice); err != nil {
			return nil, fmt.Errorf("invalid market protection price: %w", err)
		}
	}
	return ob.placeMarketOrderLocked(o)
}

func (ob *Orderbook) placeMarketOrderLocked(o *Order) ([]TradeEvent, error) {
	if _, exists := ob.orders[o.ID]; exists {
		return nil, fmt.Errorf("order %d already exists", o.ID)
	}
	quantityUnit := o.QuantityUnit
	if quantityUnit == 0 {
		quantityUnit = QuantityUnitBase
	}

	o.Type = OrderTypeMarket
	o.QuantityUnit = quantityUnit
	o.TimeInForce = TimeInForceIOC
	o.TerminationReason = TerminationReasonNone
	timestamp := o.Timestamp
	o.Status = OrderStatusNew
	ob.emitOrderState(o, 0, OrderStatusAccepted, timestamp)
	limitPrice := math.Inf(-1)
	if o.Bid {
		limitPrice = math.Inf(1)
	}
	if o.ProtectionPrice > 0 {
		limitPrice = o.ProtectionPrice
	}
	var trades []TradeEvent
	if quantityUnit == QuantityUnitQuote {
		trades = ob.matchQuote(o, limitPrice, timestamp)
	} else {
		trades, _ = ob.match(o, limitPrice, timestamp, true)
	}
	if o.IsFilled() {
		o.Status = OrderStatusFilled
	} else {
		o.Status = OrderStatusExpired
		o.TerminationReason = ob.marketTerminationReason(o, limitPrice)
	}
	ob.emitOrderState(o, 0, o.Status, timestamp)
	return trades, nil
}

func (ob *Orderbook) PlaceMarketOrderSpec(spec OrderSpec) ([]TradeEvent, error) {
	if spec.ID == 0 {
		return nil, fmt.Errorf("order id must be positive")
	}
	if spec.Size <= 0 || math.IsNaN(spec.Size) || math.IsInf(spec.Size, 0) {
		return nil, fmt.Errorf("order size must be finite and positive")
	}
	if spec.Timestamp <= 0 {
		return nil, fmt.Errorf("order timestamp must be positive")
	}
	quantityUnit := spec.QuantityUnit
	if quantityUnit == 0 {
		quantityUnit = QuantityUnitBase
	}
	if quantityUnit != QuantityUnitBase && quantityUnit != QuantityUnitQuote {
		return nil, fmt.Errorf("unsupported market quantity unit %s", quantityUnit)
	}
	if quantityUnit == QuantityUnitQuote && !spec.Bid {
		return nil, fmt.Errorf("quote quantity is only supported for market buys")
	}
	if spec.ProtectionPrice < 0 ||
		math.IsNaN(spec.ProtectionPrice) ||
		math.IsInf(spec.ProtectionPrice, 0) {
		return nil, fmt.Errorf("market protection price must be finite and non-negative")
	}

	ob.lockWrite()
	o := &ob.scratchOrder
	applyOrderSpec(o, spec)
	rules := ob.rules
	if quantityUnit == QuantityUnitQuote {
		if err := rules.ValidateQuoteQuantity(o.OriginalSize); err != nil {
			o.reset()
			ob.unlockWrite()
			return nil, err
		}
	} else if err := rules.ValidateBaseQuantity(o.OriginalSize); err != nil {
		o.reset()
		ob.unlockWrite()
		return nil, err
	}
	if o.ProtectionPrice > 0 {
		if err := rules.ValidatePrice(o.ProtectionPrice); err != nil {
			o.reset()
			ob.unlockWrite()
			return nil, fmt.Errorf("invalid market protection price: %w", err)
		}
	}
	trades, err := ob.placeMarketOrderLocked(o)
	o.reset()
	ob.unlockWrite()
	return trades, err
}

func (ob *Orderbook) marketTerminationReason(incoming *Order, limitPrice float64) TerminationReason {
	bestIdx := ob.bestOpposite(incoming.Bid)
	best := ob.limits.slot(bestIdx)
	if best == nil {
		return TerminationReasonDepthExhausted
	}
	if !crosses(incoming.Bid, best.Price, limitPrice) {
		return TerminationReasonProtectionTriggered
	}
	if incoming.QuantityUnit == QuantityUnitQuote && incoming.Size > 0 {
		affordable := floorToStepInverse(
			incoming.Size/best.Price,
			ob.rules.BaseLotSize,
			ob.rules.baseLotSizeInv,
		)
		if affordable <= 0 {
			return TerminationReasonLotSizeRemainder
		}
	}
	return TerminationReasonDepthExhausted
}

func (ob *Orderbook) bestOpposite(incomingBid bool) uint32 {
	if incomingBid {
		return ob.asks.best()
	}
	return ob.bids.best()
}

func (ob *Orderbook) match(incoming *Order, limitPrice float64, timestamp int64, collectTrades bool) ([]TradeEvent, int) {
	var trades []TradeEvent
	matches := 0
	needTrade := collectTrades || ob.keepTrades || ob.events != nil

	for !incoming.IsFilled() {
		tree := &ob.asks
		if !incoming.Bid {
			tree = &ob.bids
		}

		bestIdx := tree.best()
		best := ob.limits.slot(bestIdx)
		if best == nil || !crosses(incoming.Bid, best.Price, limitPrice) {
			break
		}

		makerIdx := best.headIdx
		maker := ob.orderAt(makerIdx)
		if maker == nil {
			break
		}
		size := math.Min(incoming.Size, maker.Size)
		if size <= quantityEpsilon {
			break
		}
		matchPrice := best.Price

		trade := ob.applyMatch(incoming, maker, size, size, matchPrice, timestamp, needTrade)
		matches++
		if collectTrades {
			trades = append(trades, trade)
		}

		if maker.IsFilled() {
			ob.removeFilledMaker(makerIdx, bestIdx)
			continue
		}
	}

	return trades, matches
}

func (ob *Orderbook) matchQuote(incoming *Order, limitPrice float64, timestamp int64) []TradeEvent {
	var trades []TradeEvent

	for !incoming.IsFilled() {
		best := &ob.asks
		bestLevelIdx := best.best()
		bestLevel := ob.limits.slot(bestLevelIdx)
		if bestLevel == nil || !crosses(true, bestLevel.Price, limitPrice) {
			break
		}

		makerIdx := bestLevel.headIdx
		maker := ob.orderAt(makerIdx)
		if maker == nil {
			break
		}
		matchPrice := bestLevel.Price
		tradeSize := floorToStepInverse(
			math.Min(maker.Size, incoming.Size/matchPrice),
			ob.rules.BaseLotSize,
			ob.rules.baseLotSizeInv,
		)
		if tradeSize <= quantityEpsilon {
			break
		}
		tradeQuote := tradeSize * matchPrice
		for tradeSize > 0 && tradeQuote > incoming.Size+1e-9 {
			tradeSize = floorToStepInverse(
				tradeSize-ob.rules.BaseLotSize,
				ob.rules.BaseLotSize,
				ob.rules.baseLotSizeInv,
			)
			tradeQuote = tradeSize * matchPrice
		}
		if tradeSize <= 0 {
			break
		}

		trade := ob.applyMatch(incoming, maker, tradeSize, tradeQuote, matchPrice, timestamp, true)
		trades = append(trades, trade)

		if maker.IsFilled() {
			ob.removeFilledMaker(makerIdx, bestLevelIdx)
			continue
		}
	}

	return trades
}

func (ob *Orderbook) applyMatch(
	incoming *Order,
	maker *Order,
	tradeSize float64,
	incomingDelta float64,
	matchPrice float64,
	timestamp int64,
	needTrade bool,
) TradeEvent {
	incoming.Size -= incomingDelta
	incoming.FilledSize += incomingDelta
	maker.Size -= tradeSize
	maker.FilledSize += tradeSize
	if incoming.Size <= quantityEpsilon {
		incoming.Size = 0
	}
	if maker.Size <= quantityEpsilon {
		maker.Size = 0
	}
	makerLimit := ob.limits.slot(maker.limitIdx)
	if makerLimit != nil {
		makerLimit.TotalVolume -= tradeSize
	}
	ob.addVolume(maker.Bid, -tradeSize)

	if incoming.IsFilled() {
		incoming.Status = OrderStatusFilled
	} else {
		incoming.Status = OrderStatusPartiallyFilled
	}
	if maker.IsFilled() {
		maker.Status = OrderStatusFilled
	} else {
		maker.Status = OrderStatusPartiallyFilled
	}

	var trade TradeEvent
	if needTrade {
		trade = TradeEvent{
			Size:         tradeSize,
			Price:        matchPrice,
			AggressorBid: incoming.Bid,
			Timestamp:    timestamp,
		}
		if incoming.Bid {
			trade.BidOrder = snapshotOrder(incoming, matchPrice)
			trade.AskOrder = snapshotOrder(maker, matchPrice)
		} else {
			trade.AskOrder = snapshotOrder(incoming, matchPrice)
			trade.BidOrder = snapshotOrder(maker, matchPrice)
		}
		if ob.keepTrades {
			ob.trades = append(ob.trades, trade)
		}
		ob.publishTrade(trade)
	}
	ob.emitOrderState(maker, matchPrice, maker.Status, timestamp)
	return trade
}

func crosses(incomingBid bool, makerPrice, limitPrice float64) bool {
	if incomingBid {
		return makerPrice <= limitPrice
	}
	return makerPrice >= limitPrice
}

func (ob *Orderbook) removeFilledMaker(orderIdx, limitIdx uint32) {
	o := ob.orderAt(orderIdx)
	limit := ob.limits.slot(limitIdx)
	if o == nil || limit == nil {
		return
	}
	bid := o.Bid
	limit.unlink(ob.orderArena(), o)
	delete(ob.orders, o.ID)

	if limit.size == 0 {
		if bid {
			ob.bids.remove(&ob.priceNodes, &ob.limits, limit.Price)
		} else {
			ob.asks.remove(&ob.priceNodes, &ob.limits, limit.Price)
		}
		ob.releaseLimit(limitIdx)
	}
	ob.releaseOrderIdx(orderIdx)
}

func (ob *Orderbook) CancelOrder(o *Order) error {
	if o == nil {
		return fmt.Errorf("order is nil")
	}

	ob.lockWrite()
	snapshot, err := ob.cancelOrderByIDLocked(o.ID, o.Timestamp)
	ob.unlockWrite()
	if err == nil {
		o.copySnapshot(snapshot)
	}
	return err
}

// Deprecated: sequencer-owned callers must provide the authoritative event
// timestamp through CancelOrderByIDAt.
func (ob *Orderbook) CancelOrderByID(id OrderID) error {
	return ob.CancelOrderByIDAt(id, 0)
}

func (ob *Orderbook) CancelOrderByIDAt(id OrderID, timestamp int64) error {
	ob.lockWrite()
	_, err := ob.cancelOrderByIDLocked(id, timestamp)
	ob.unlockWrite()
	return err
}

func (ob *Orderbook) cancelOrderByIDLocked(id OrderID, timestamp int64) (OrderSnapshot, error) {
	orderIdx, ok := ob.orders[id]
	if !ok {
		return OrderSnapshot{}, fmt.Errorf("order %d not found", id)
	}
	o := ob.orderAt(orderIdx)
	if o == nil {
		return OrderSnapshot{}, fmt.Errorf("order %d has invalid arena slot", id)
	}
	snapshot, err := ob.cancelLocked(orderIdx, o, timestamp)
	if err == nil {
		ob.releaseOrderIdx(orderIdx)
	}
	return snapshot, err
}

func (ob *Orderbook) cancelLocked(orderIdx uint32, o *Order, timestamp int64) (OrderSnapshot, error) {
	limitIdx := o.limitIdx
	limit := ob.limits.slot(limitIdx)
	if limit == nil {
		return OrderSnapshot{}, fmt.Errorf("order %d is not open", o.ID)
	}
	price := limit.Price

	ob.addVolume(o.Bid, -o.Size)
	limit.TotalVolume -= o.Size
	limit.unlink(ob.orderArena(), o)
	delete(ob.orders, o.ID)
	o.Status = OrderStatusCanceled
	o.TerminationReason = TerminationReasonUserCanceled

	if limit.size == 0 {
		if o.Bid {
			ob.bids.remove(&ob.priceNodes, &ob.limits, limit.Price)
		} else {
			ob.asks.remove(&ob.priceNodes, &ob.limits, limit.Price)
		}
		ob.releaseLimit(limitIdx)
	}
	if timestamp <= 0 {
		timestamp = o.Timestamp
	}
	snapshot := snapshotOrder(o, price)
	ob.emitOrderState(o, price, o.Status, timestamp)
	return snapshot, nil
}

func (ob *Orderbook) addVolume(bid bool, delta float64) {
	if bid {
		ob.bidVolume += delta
	} else {
		ob.askVolume += delta
	}
}

func (ob *Orderbook) limit(bid bool, price float64) uint32 {
	if bid {
		return ob.bids.find(price)
	}
	return ob.asks.find(price)
}

func snapshotOrderWithStatus(o *Order, price float64, status OrderStatus) OrderSnapshot {
	snapshot := snapshotOrder(o, price)
	snapshot.Price = price
	snapshot.Status = status
	return snapshot
}

func (ob *Orderbook) publishTrade(trade TradeEvent) {
	ob.publish(Event{
		Kind:  EventKindTrade,
		Trade: trade,
	})
}

func (ob *Orderbook) emitOrderState(o *Order, price float64, status OrderStatus, timestamp int64) {
	if ob.events == nil {
		return
	}
	ob.publish(Event{
		Kind: EventKindOrderState,
		Order: OrderStateEvent{
			Order:     snapshotOrderWithStatus(o, price, status),
			Timestamp: timestamp,
		},
	})
}

func (ob *Orderbook) publish(event Event) {
	if ob.events == nil {
		return
	}
	ob.nextEventIndex++
	event.Sequence = ob.nextEventIndex
	event.Market = ob.market
	ob.events.Publish(event)
}

func validateOrder(o *Order) error {
	if o == nil {
		return fmt.Errorf("order is nil")
	}
	if o.ID == 0 {
		return fmt.Errorf("order id must be positive")
	}
	if o.Size <= 0 || math.IsNaN(o.Size) || math.IsInf(o.Size, 0) {
		return fmt.Errorf("order size must be finite and positive")
	}
	if o.OriginalSize <= 0 || math.IsNaN(o.OriginalSize) || math.IsInf(o.OriginalSize, 0) {
		return fmt.Errorf("original order size must be finite and positive")
	}
	if o.FilledSize < 0 || math.IsNaN(o.FilledSize) || math.IsInf(o.FilledSize, 0) {
		return fmt.Errorf("filled order size must be finite and non-negative")
	}
	if math.Abs(o.OriginalSize-o.FilledSize-o.Size) > 1e-9 {
		return fmt.Errorf(
			"original size %.8f does not equal filled %.8f plus remaining %.8f",
			o.OriginalSize,
			o.FilledSize,
			o.Size,
		)
	}
	if o.Timestamp <= 0 {
		return fmt.Errorf("order timestamp must be positive")
	}
	return nil
}

func (ob *Orderbook) BidTotalVolume() float64 {
	ob.lockRead()
	defer ob.unlockRead()
	return ob.bidVolume
}

func (ob *Orderbook) AskTotalVolume() float64 {
	ob.lockRead()
	defer ob.unlockRead()
	return ob.askVolume
}

// BestBidPrice returns the highest resting bid without materializing the book.
func (ob *Orderbook) BestBidPrice() (float64, bool) {
	ob.lockRead()
	limit := ob.limits.slot(ob.bids.best())
	if limit == nil {
		ob.unlockRead()
		return 0, false
	}
	price := limit.Price
	ob.unlockRead()
	return price, true
}

// BestAskPrice returns the lowest resting ask without materializing the book.
func (ob *Orderbook) BestAskPrice() (float64, bool) {
	ob.lockRead()
	limit := ob.limits.slot(ob.asks.best())
	if limit == nil {
		ob.unlockRead()
		return 0, false
	}
	price := limit.Price
	ob.unlockRead()
	return price, true
}

// DepthAtPrice returns the aggregated resting quantity at one price level.
func (ob *Orderbook) DepthAtPrice(price float64, bid bool) float64 {
	ob.lockRead()
	limit := ob.limits.slot(ob.limit(bid, price))
	if limit == nil {
		ob.unlockRead()
		return 0
	}
	vol := limit.TotalVolume
	ob.unlockRead()
	return vol
}

func (ob *Orderbook) Asks() []BookLevel {
	ob.lockRead()
	defer ob.unlockRead()
	return ob.asks.levels(&ob.limits, ob.orderArena())
}

func (ob *Orderbook) Bids() []BookLevel {
	ob.lockRead()
	defer ob.unlockRead()
	return ob.bids.levels(&ob.limits, ob.orderArena())
}

func (ob *Orderbook) TradesSnapshot() []TradeEvent {
	ob.lockRead()
	defer ob.unlockRead()

	trades := make([]TradeEvent, len(ob.trades))
	copy(trades, ob.trades)
	return trades
}

func (ob *Orderbook) OpenOrder(id OrderID) (OrderSnapshot, bool) {
	ob.lockRead()
	defer ob.unlockRead()

	orderIdx, ok := ob.orders[id]
	if !ok {
		return OrderSnapshot{}, false
	}
	return ob.orderSnapshot(orderIdx)
}

func (ob *Orderbook) ActiveOrderCount() int {
	ob.lockRead()
	defer ob.unlockRead()
	return len(ob.orders)
}

func (ob *Orderbook) AskLevelCount() int {
	ob.lockRead()
	defer ob.unlockRead()
	return ob.asks.levelCount()
}

func (ob *Orderbook) BidLevelCount() int {
	ob.lockRead()
	defer ob.unlockRead()
	return ob.bids.levelCount()
}
