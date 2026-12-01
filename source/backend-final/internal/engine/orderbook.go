package engine

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

var ErrEventQueueAlreadySet = errors.New("engine: event queue already set")

type OrderStatus uint8

const (
	OrderStatusNew OrderStatus = iota
	OrderStatusOpen
	OrderStatusPartiallyFilled
	OrderStatusFilled
	OrderStatusCanceled
	OrderStatusAccepted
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
	default:
		return "UNKNOWN"
	}
}

type Order struct {
	ID        OrderID
	UserID    int64
	Size      float64
	Bid       bool
	Limit     *Limit
	Timestamp int64
	Status    OrderStatus

	prev *Order
	next *Order

	poolShard uint32
	poolSlot  uint32
	pooled    bool
}

// NewOrderWithID is the deterministic constructor used by replay and tests.
// External ingress must obtain the ID from OrderIDSequencer.
func NewOrderWithID(id OrderID, userID int64, size float64, bid bool, timestamp int64) *Order {
	o := &Order{}
	o.prepare(id, userID, size, bid, timestamp)
	return o
}

func (o *Order) prepare(id OrderID, userID int64, size float64, bid bool, timestamp int64) {
	o.ID = id
	o.UserID = userID
	o.Size = size
	o.Bid = bid
	o.Limit = nil
	o.Timestamp = timestamp
	o.Status = OrderStatusNew
	o.prev = nil
	o.next = nil
	o.pooled = false
}

func (o *Order) reset() {
	*o = Order{}
}

func (o *Order) String() string {
	return fmt.Sprintf("[size: %.2f] | [id: %d]", o.Size, o.ID)
}

func (o *Order) Type() string {
	if o.Bid {
		return "BID"
	}
	return "ASK"
}

func (o *Order) IsFilled() bool {
	return o.Size == 0.0
}

// Limit is one price level. Orders are linked in FIFO order and the level is
// also embedded in a price treap, so moving between levels allocates nothing.
type Limit struct {
	Price       float64
	TotalVolume float64

	head *Order
	tail *Order
	size int

	left     *Limit
	right    *Limit
	priority uint64
}

func NewLimit(price float64) *Limit {
	return &Limit{Price: price, priority: levelPriority(price)}
}

func (l *Limit) Len() int {
	return l.size
}

func (l *Limit) Peek() *Order {
	return l.head
}

func (l *Limit) Orders() []OrderSnapshot {
	orders := make([]OrderSnapshot, 0, l.size)
	for order := l.head; order != nil; order = order.next {
		orders = append(orders, snapshotOrder(order))
	}
	return orders
}

func (l *Limit) add(o *Order) {
	o.Limit = l
	o.prev = l.tail
	o.next = nil
	if l.tail == nil {
		l.head = o
	} else {
		l.tail.next = o
	}
	l.tail = o
	l.size++
}

func (l *Limit) unlink(o *Order) {
	if o.prev == nil {
		l.head = o.next
	} else {
		o.prev.next = o.next
	}
	if o.next == nil {
		l.tail = o.prev
	} else {
		o.next.prev = o.prev
	}
	o.prev = nil
	o.next = nil
	l.size--
}

type OrderSnapshot struct {
	ID        OrderID
	UserID    int64
	Price     float64
	Size      float64
	Bid       bool
	Timestamp int64
	Status    OrderStatus
}

type BookLevel struct {
	Price       float64
	TotalVolume float64
	Orders      []OrderSnapshot
}

func snapshotOrder(o *Order) OrderSnapshot {
	var price float64
	if o.Limit != nil {
		price = o.Limit.Price
	}
	return OrderSnapshot{
		ID:        o.ID,
		UserID:    o.UserID,
		Price:     price,
		Size:      o.Size,
		Bid:       o.Bid,
		Timestamp: o.Timestamp,
		Status:    o.Status,
	}
}

type priceTree struct {
	root *Limit
	bid  bool
}

func (t *priceTree) insert(l *Limit) {
	l.left = nil
	l.right = nil
	t.root = insertLevel(t.root, l, t.bid)
}

func insertLevel(root, node *Limit, bid bool) *Limit {
	if root == nil {
		return node
	}
	if priceBefore(node.Price, root.Price, bid) {
		root.left = insertLevel(root.left, node, bid)
		if root.left.priority > root.priority {
			return rotateRight(root)
		}
		return root
	}

	root.right = insertLevel(root.right, node, bid)
	if root.right.priority > root.priority {
		return rotateLeft(root)
	}
	return root
}

func (t *priceTree) remove(price float64) bool {
	var removed bool
	t.root, removed = removeLevel(t.root, price, t.bid)
	return removed
}

func removeLevel(root *Limit, price float64, bid bool) (*Limit, bool) {
	if root == nil {
		return nil, false
	}
	if price == root.Price {
		return mergeLevels(root.left, root.right, bid), true
	}

	var removed bool
	if priceBefore(price, root.Price, bid) {
		root.left, removed = removeLevel(root.left, price, bid)
	} else {
		root.right, removed = removeLevel(root.right, price, bid)
	}
	return root, removed
}

func mergeLevels(left, right *Limit, bid bool) *Limit {
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}
	if left.priority > right.priority {
		left.right = mergeLevels(left.right, right, bid)
		return left
	}
	right.left = mergeLevels(left, right.left, bid)
	return right
}

func (t *priceTree) best() *Limit {
	node := t.root
	if node == nil {
		return nil
	}
	for node.left != nil {
		node = node.left
	}
	return node
}

func (t *priceTree) levels() []BookLevel {
	levels := make([]BookLevel, 0)
	var walk func(*Limit)
	walk = func(node *Limit) {
		if node == nil {
			return
		}
		walk(node.left)
		levels = append(levels, BookLevel{
			Price:       node.Price,
			TotalVolume: node.TotalVolume,
			Orders:      node.Orders(),
		})
		walk(node.right)
	}
	walk(t.root)
	return levels
}

func priceBefore(a, b float64, bid bool) bool {
	if bid {
		return a > b
	}
	return a < b
}

func rotateLeft(root *Limit) *Limit {
	next := root.right
	root.right = next.left
	next.left = root
	return next
}

func rotateRight(root *Limit) *Limit {
	next := root.left
	root.left = next.right
	next.right = root
	return next
}

func levelPriority(price float64) uint64 {
	x := math.Float64bits(price)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// Orderbook is the in-memory matching core for one market. The mutex is a
// transitional compatibility boundary for the current HTTP demo; the target
// deployment owns one Orderbook per single-writer sequencer goroutine.
type Orderbook struct {
	mu sync.RWMutex

	asks priceTree
	bids priceTree

	askLimits map[float64]*Limit
	bidLimits map[float64]*Limit
	orders    map[OrderID]*Order
	trades    []TradeEvent

	askVolume float64
	bidVolume float64

	market         string
	events         *EventQueue
	nextEventIndex uint64
}

func NewOrderbook() *Orderbook {
	return &Orderbook{
		asks:      priceTree{},
		bids:      priceTree{bid: true},
		askLimits: make(map[float64]*Limit),
		bidLimits: make(map[float64]*Limit),
		orders:    make(map[OrderID]*Order),
	}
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

	ob.mu.Lock()
	defer ob.mu.Unlock()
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
	if math.IsNaN(price) || math.IsInf(price, 0) || price <= 0 {
		return nil, fmt.Errorf("limit price must be finite and positive")
	}

	ob.mu.Lock()
	defer ob.mu.Unlock()

	if _, exists := ob.orders[o.ID]; exists {
		return nil, fmt.Errorf("order %d already exists", o.ID)
	}

	timestamp := time.Now().UnixNano()
	o.Status = OrderStatusNew
	ob.emitOrderState(o, price, OrderStatusAccepted, timestamp)
	trades := ob.match(o, price, timestamp)

	if !o.IsFilled() {
		limit := ob.limit(o.Bid, price)
		if limit == nil {
			limit = NewLimit(price)
			if o.Bid {
				ob.bidLimits[price] = limit
				ob.bids.insert(limit)
			} else {
				ob.askLimits[price] = limit
				ob.asks.insert(limit)
			}
		}
		limit.add(o)
		limit.TotalVolume += o.Size
		ob.addVolume(o.Bid, o.Size)
		ob.orders[o.ID] = o
		if len(trades) > 0 {
			o.Status = OrderStatusPartiallyFilled
		} else {
			o.Status = OrderStatusOpen
		}
	} else {
		o.Status = OrderStatusFilled
	}

	ob.emitOrderState(o, price, o.Status, timestamp)
	return trades, nil
}

func (ob *Orderbook) PlaceMarketOrder(o *Order) ([]TradeEvent, error) {
	if err := validateOrder(o); err != nil {
		return nil, err
	}

	ob.mu.Lock()
	defer ob.mu.Unlock()

	if _, exists := ob.orders[o.ID]; exists {
		return nil, fmt.Errorf("order %d already exists", o.ID)
	}
	if o.Bid && o.Size > ob.askVolume {
		return nil, fmt.Errorf("not enough volume [size: %.2f] for market order [size: %.2f]", ob.askVolume, o.Size)
	}
	if !o.Bid && o.Size > ob.bidVolume {
		return nil, fmt.Errorf("not enough volume [size: %.2f] for market order [size: %.2f]", ob.bidVolume, o.Size)
	}

	timestamp := time.Now().UnixNano()
	o.Status = OrderStatusNew
	ob.emitOrderState(o, 0, OrderStatusAccepted, timestamp)
	limitPrice := math.Inf(-1)
	if o.Bid {
		limitPrice = math.Inf(1)
	}
	trades := ob.match(o, limitPrice, timestamp)
	o.Status = OrderStatusFilled
	ob.emitOrderState(o, 0, o.Status, timestamp)
	return trades, nil
}

func (ob *Orderbook) match(incoming *Order, limitPrice float64, timestamp int64) []TradeEvent {
	var trades []TradeEvent

	for !incoming.IsFilled() {
		tree := &ob.asks
		if !incoming.Bid {
			tree = &ob.bids
		}

		best := tree.best()
		if best == nil || !crosses(incoming.Bid, best.Price, limitPrice) {
			break
		}

		maker := best.head
		size := math.Min(incoming.Size, maker.Size)
		matchPrice := best.Price

		incoming.Size -= size
		maker.Size -= size
		best.TotalVolume -= size
		ob.addVolume(maker.Bid, -size)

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

		trade := TradeEvent{
			Size:         size,
			Price:        matchPrice,
			AggressorBid: incoming.Bid,
			Timestamp:    timestamp,
		}
		if incoming.Bid {
			trade.BidOrder = snapshotOrder(incoming)
			trade.AskOrder = snapshotOrder(maker)
		} else {
			trade.AskOrder = snapshotOrder(incoming)
			trade.BidOrder = snapshotOrder(maker)
		}
		trades = append(trades, trade)
		ob.trades = append(ob.trades, trade)
		ob.publishTrade(trade)
		ob.emitOrderState(maker, matchPrice, maker.Status, timestamp)

		if maker.IsFilled() {
			ob.removeFilledMaker(maker)
			continue
		}
	}

	return trades
}

func crosses(incomingBid bool, makerPrice, limitPrice float64) bool {
	if incomingBid {
		return makerPrice <= limitPrice
	}
	return makerPrice >= limitPrice
}

func (ob *Orderbook) removeFilledMaker(o *Order) {
	limit := o.Limit
	limit.unlink(o)
	o.Limit = nil
	delete(ob.orders, o.ID)

	if limit.size == 0 {
		if o.Bid {
			delete(ob.bidLimits, limit.Price)
			ob.bids.remove(limit.Price)
		} else {
			delete(ob.askLimits, limit.Price)
			ob.asks.remove(limit.Price)
		}
	}
}

func (ob *Orderbook) CancelOrder(o *Order) error {
	if o == nil {
		return fmt.Errorf("order is nil")
	}

	ob.mu.Lock()
	defer ob.mu.Unlock()
	return ob.cancelLocked(o)
}

func (ob *Orderbook) CancelOrderByID(id OrderID) error {
	ob.mu.Lock()
	defer ob.mu.Unlock()

	o, ok := ob.orders[id]
	if !ok {
		return fmt.Errorf("order %d not found", id)
	}
	return ob.cancelLocked(o)
}

func (ob *Orderbook) cancelLocked(o *Order) error {
	limit := o.Limit
	if limit == nil {
		return fmt.Errorf("order %d is not open", o.ID)
	}
	price := limit.Price

	ob.addVolume(o.Bid, -o.Size)
	limit.TotalVolume -= o.Size
	limit.unlink(o)
	delete(ob.orders, o.ID)
	o.Limit = nil
	o.Status = OrderStatusCanceled

	if limit.size == 0 {
		if o.Bid {
			delete(ob.bidLimits, limit.Price)
			ob.bids.remove(limit.Price)
		} else {
			delete(ob.askLimits, limit.Price)
			ob.asks.remove(limit.Price)
		}
	}
	ob.emitOrderState(o, price, o.Status, time.Now().UnixNano())
	return nil
}

func (ob *Orderbook) addVolume(bid bool, delta float64) {
	if bid {
		ob.bidVolume += delta
	} else {
		ob.askVolume += delta
	}
}

func (ob *Orderbook) limit(bid bool, price float64) *Limit {
	if bid {
		return ob.bidLimits[price]
	}
	return ob.askLimits[price]
}

func snapshotOrderWithStatus(o *Order, price float64, status OrderStatus) OrderSnapshot {
	snapshot := snapshotOrder(o)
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
	return nil
}

func (ob *Orderbook) BidTotalVolume() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.bidVolume
}

func (ob *Orderbook) AskTotalVolume() float64 {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.askVolume
}

func (ob *Orderbook) Asks() []BookLevel {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.asks.levels()
}

func (ob *Orderbook) Bids() []BookLevel {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.bids.levels()
}

func (ob *Orderbook) TradesSnapshot() []TradeEvent {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	trades := make([]TradeEvent, len(ob.trades))
	copy(trades, ob.trades)
	return trades
}

func (ob *Orderbook) OpenOrder(id OrderID) (OrderSnapshot, bool) {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	o, ok := ob.orders[id]
	if !ok {
		return OrderSnapshot{}, false
	}
	return snapshotOrder(o), true
}

func (ob *Orderbook) ActiveOrderCount() int {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return len(ob.orders)
}

func (ob *Orderbook) AskLevelCount() int {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.asks.levelCount()
}

func (ob *Orderbook) BidLevelCount() int {
	ob.mu.RLock()
	defer ob.mu.RUnlock()
	return ob.bids.levelCount()
}

func (t *priceTree) levelCount() int {
	var count int
	var walk func(*Limit)
	walk = func(node *Limit) {
		if node == nil {
			return
		}
		count++
		walk(node.left)
		walk(node.right)
	}
	walk(t.root)
	return count
}
