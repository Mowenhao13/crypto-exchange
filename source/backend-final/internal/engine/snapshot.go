package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
)

var (
	ErrBookNotEmpty    = errors.New("engine: orderbook is not empty")
	ErrInvalidSnapshot = errors.New("engine: invalid orderbook snapshot")
)

// BookSnapshot is an atomic, value-only view of both sides of one orderbook.
type BookSnapshot struct {
	Asks []BookLevel
	Bids []BookLevel
}

// BookMeta is the O(1) size information captured under the same ownership
// boundary as a streamed book traversal.
type BookMeta struct {
	AskLevels    int
	BidLevels    int
	ActiveOrders int
}

// Snapshot returns asks and bids under one read lock.
func (ob *Orderbook) Snapshot() BookSnapshot {
	ob.lockRead()
	defer ob.unlockRead()

	orders := ob.orderArena()
	return BookSnapshot{
		Asks: ob.asks.levels(&ob.limits, orders),
		Bids: ob.bids.levels(&ob.limits, orders),
	}
}

// VisitSide streams levels and orders on one side of the book in price-time
// priority without allocating intermediate level or order slices.
func (ob *Orderbook) VisitSide(
	bid bool,
	onStart func(levelCount int),
	onLevel func(price, totalVolume float64, orderCount int),
	onOrder func(OrderSnapshot),
) {
	ob.lockRead()
	defer ob.unlockRead()

	tree := &ob.asks
	if bid {
		tree = &ob.bids
	}
	if onStart != nil {
		onStart(tree.count)
	}
	orders := ob.orderArena()
	tree.walkUntil(&ob.limits, func(_ uint32, limit *Limit) bool {
		if onLevel != nil {
			onLevel(limit.Price, limit.TotalVolume, limit.size)
		}
		if onOrder != nil {
			for orderIdx := limit.headIdx; orderIdx != invalidIdx; {
				order := orders.slot(orderIdx)
				if order == nil {
					break
				}
				onOrder(snapshotOrder(order, limit.Price))
				orderIdx = order.nextIdx
			}
		}
		return true
	})
}

// VisitBook streams both sides in one ownership boundary. Callback errors stop
// traversal immediately. In SingleWriter mode the caller must own or quiesce
// the orderbook for the full call.
func (ob *Orderbook) VisitBook(
	ctx context.Context,
	onStart func(BookMeta) error,
	onLevel func(bid bool, price, totalVolume float64, orderCount int) error,
	onOrder func(OrderSnapshot) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	ob.lockRead()
	defer ob.unlockRead()

	meta := BookMeta{
		AskLevels:    ob.asks.levelCount(),
		BidLevels:    ob.bids.levelCount(),
		ActiveOrders: len(ob.orders),
	}
	if onStart != nil {
		if err := onStart(meta); err != nil {
			return err
		}
	}

	orders := ob.orderArena()
	visitSide := func(bid bool, tree *priceTree) error {
		var callbackErr error
		tree.walkUntil(&ob.limits, func(_ uint32, limit *Limit) bool {
			if err := ctx.Err(); err != nil {
				callbackErr = err
				return false
			}
			if onLevel != nil {
				if err := onLevel(bid, limit.Price, limit.TotalVolume, limit.size); err != nil {
					callbackErr = err
					return false
				}
			}
			if onOrder == nil {
				return true
			}
			visited := 0
			for orderIdx := limit.headIdx; orderIdx != invalidIdx; {
				if visited&1023 == 0 {
					if err := ctx.Err(); err != nil {
						callbackErr = err
						return false
					}
				}
				order := orders.slot(orderIdx)
				if order == nil {
					callbackErr = fmt.Errorf(
						"%w: level %v contains an invalid order index",
						ErrInvalidSnapshot,
						limit.Price,
					)
					return false
				}
				if err := onOrder(snapshotOrder(order, limit.Price)); err != nil {
					callbackErr = err
					return false
				}
				visited++
				orderIdx = order.nextIdx
			}
			if visited != limit.size {
				callbackErr = fmt.Errorf(
					"%w: level %v order count index=%d chain=%d",
					ErrInvalidSnapshot,
					limit.Price,
					limit.size,
					visited,
				)
				return false
			}
			return true
		})
		return callbackErr
	}

	if err := visitSide(false, &ob.asks); err != nil {
		return err
	}
	return visitSide(true, &ob.bids)
}

// Restore replaces an empty orderbook with a detached snapshot.
func (ob *Orderbook) Restore(snapshot BookSnapshot) error {
	return ob.restore(snapshot, true)
}

// RestoreValidated restores a snapshot whose order-level invariants were
// already checked by the snapshot decoder. Structural index checks still run.
func (ob *Orderbook) RestoreValidated(snapshot BookSnapshot) error {
	return ob.restore(snapshot, false)
}

func (ob *Orderbook) restore(snapshot BookSnapshot, validate bool) error {
	ob.lockWrite()
	defer ob.unlockWrite()

	if len(ob.orders) != 0 || ob.asks.root != nil || ob.bids.root != nil {
		return ErrBookNotEmpty
	}

	totalOrders := 0
	for _, level := range snapshot.Asks {
		totalOrders += len(level.Orders)
	}
	for _, level := range snapshot.Bids {
		totalOrders += len(level.Orders)
	}

	asks := priceTree{bestIdx: invalidIdx}
	bids := priceTree{bid: true, bestIdx: invalidIdx}
	limits := newLimitArena()
	orders := make(map[OrderID]uint32, totalOrders)
	orderArena := ob.orderArena()
	restored := false
	defer func() {
		if restored {
			return
		}
		for _, orderIdx := range orders {
			orderArena.release(orderIdx)
		}
		asks.releaseAll(&ob.priceNodes)
		bids.releaseAll(&ob.priceNodes)
	}()

	restoreSide := restoreLevels
	if !validate {
		restoreSide = restoreLevelsValidated
	}
	askVolume, err := restoreSide(
		snapshot.Asks,
		false,
		&asks,
		&ob.priceNodes,
		&limits,
		orderArena,
		orders,
		ob.orderPoolShard,
	)
	if err != nil {
		return err
	}
	bidVolume, err := restoreSide(
		snapshot.Bids,
		true,
		&bids,
		&ob.priceNodes,
		&limits,
		orderArena,
		orders,
		ob.orderPoolShard,
	)
	if err != nil {
		return err
	}

	bestAsk := limits.slot(asks.best())
	bestBid := limits.slot(bids.best())
	if bestAsk != nil && bestBid != nil && bestBid.Price >= bestAsk.Price {
		return fmt.Errorf("%w: crossed book bid=%v ask=%v", ErrInvalidSnapshot, bestBid.Price, bestAsk.Price)
	}

	ob.asks = asks
	ob.bids = bids
	ob.orders = orders
	ob.limits = limits
	ob.askVolume = askVolume
	ob.bidVolume = bidVolume
	restored = true
	return nil
}

func restoreLevelsValidated(
	levels []BookLevel,
	bid bool,
	tree *priceTree,
	pricePool *priceNodePool,
	limits *limitArena,
	orderArena *orderArena,
	orders map[OrderID]uint32,
	poolShard int,
) (float64, error) {
	var totalVolume float64
	var previous float64
	for i, level := range levels {
		if level.Price <= 0 || math.IsNaN(level.Price) || math.IsInf(level.Price, 0) {
			return 0, fmt.Errorf("%w: invalid price %v", ErrInvalidSnapshot, level.Price)
		}
		if i > 0 {
			if bid && previous <= level.Price {
				return 0, fmt.Errorf("%w: bids are not descending", ErrInvalidSnapshot)
			}
			if !bid && previous >= level.Price {
				return 0, fmt.Errorf("%w: asks are not ascending", ErrInvalidSnapshot)
			}
		}
		previous = level.Price
		if len(level.Orders) == 0 {
			return 0, fmt.Errorf("%w: empty level at %v", ErrInvalidSnapshot, level.Price)
		}
		if tree.find(level.Price) != invalidIdx {
			return 0, fmt.Errorf("%w: duplicate level at %v", ErrInvalidSnapshot, level.Price)
		}

		limitIdx := limits.acquire(level.Price)
		limit := limits.slot(limitIdx)
		tree.insert(pricePool, limits, limitIdx)

		var levelVolume float64
		for _, snapshot := range level.Orders {
			if _, exists := orders[snapshot.ID]; exists {
				return 0, fmt.Errorf("%w: duplicate order ID %d", ErrInvalidSnapshot, snapshot.ID)
			}
			orderIdx, order, err := restoreOrder(snapshot, orderArena, poolShard)
			if err != nil {
				return 0, err
			}
			limit.add(orderArena, limitIdx, order)
			orders[order.ID] = orderIdx
			levelVolume += order.Size
		}
		if level.TotalVolume != levelVolume {
			return 0, fmt.Errorf(
				"%w: level %v volume=%v orders=%v",
				ErrInvalidSnapshot,
				level.Price,
				level.TotalVolume,
				levelVolume,
			)
		}
		limit.TotalVolume = levelVolume
		totalVolume += levelVolume
	}
	return totalVolume, nil
}

func restoreLevels(
	levels []BookLevel,
	bid bool,
	tree *priceTree,
	pricePool *priceNodePool,
	limits *limitArena,
	orderArena *orderArena,
	orders map[OrderID]uint32,
	poolShard int,
) (float64, error) {
	var (
		totalVolume float64
		previous    float64
	)
	for i, level := range levels {
		if level.Price <= 0 || math.IsNaN(level.Price) || math.IsInf(level.Price, 0) {
			return 0, fmt.Errorf("%w: invalid price %v", ErrInvalidSnapshot, level.Price)
		}
		if i > 0 {
			if bid && previous <= level.Price {
				return 0, fmt.Errorf("%w: bids are not descending", ErrInvalidSnapshot)
			}
			if !bid && previous >= level.Price {
				return 0, fmt.Errorf("%w: asks are not ascending", ErrInvalidSnapshot)
			}
		}
		previous = level.Price
		if len(level.Orders) == 0 {
			return 0, fmt.Errorf("%w: empty level at %v", ErrInvalidSnapshot, level.Price)
		}
		if tree.find(level.Price) != invalidIdx {
			return 0, fmt.Errorf("%w: duplicate level at %v", ErrInvalidSnapshot, level.Price)
		}

		limitIdx := limits.acquire(level.Price)
		limit := limits.slot(limitIdx)
		tree.insert(pricePool, limits, limitIdx)

		var levelVolume float64
		for _, snapshot := range level.Orders {
			if snapshot.ID == 0 {
				return 0, fmt.Errorf("%w: order ID is zero", ErrInvalidSnapshot)
			}
			if _, exists := orders[snapshot.ID]; exists {
				return 0, fmt.Errorf("%w: duplicate order ID %d", ErrInvalidSnapshot, snapshot.ID)
			}
			if snapshot.Bid != bid {
				return 0, fmt.Errorf("%w: order %d side mismatch", ErrInvalidSnapshot, snapshot.ID)
			}
			if snapshot.Price != level.Price {
				return 0, fmt.Errorf("%w: order %d price mismatch", ErrInvalidSnapshot, snapshot.ID)
			}
			if snapshot.Size <= 0 || math.IsNaN(snapshot.Size) || math.IsInf(snapshot.Size, 0) {
				return 0, fmt.Errorf("%w: order %d has invalid size %v", ErrInvalidSnapshot, snapshot.ID, snapshot.Size)
			}
			if snapshot.OriginalSize <= 0 || math.IsNaN(snapshot.OriginalSize) || math.IsInf(snapshot.OriginalSize, 0) {
				return 0, fmt.Errorf(
					"%w: order %d has invalid original size %v",
					ErrInvalidSnapshot,
					snapshot.ID,
					snapshot.OriginalSize,
				)
			}
			if snapshot.FilledSize < 0 || math.IsNaN(snapshot.FilledSize) || math.IsInf(snapshot.FilledSize, 0) {
				return 0, fmt.Errorf(
					"%w: order %d has invalid filled size %v",
					ErrInvalidSnapshot,
					snapshot.ID,
					snapshot.FilledSize,
				)
			}
			if math.Abs(snapshot.OriginalSize-snapshot.FilledSize-snapshot.Size) > 1e-9 {
				return 0, fmt.Errorf(
					"%w: order %d quantity invariant original=%v filled=%v remaining=%v",
					ErrInvalidSnapshot,
					snapshot.ID,
					snapshot.OriginalSize,
					snapshot.FilledSize,
					snapshot.Size,
				)
			}
			if snapshot.Type != 0 && snapshot.Type != OrderTypeLimit {
				return 0, fmt.Errorf("%w: order %d has non-limit type %s", ErrInvalidSnapshot, snapshot.ID, snapshot.Type)
			}
			if snapshot.QuantityUnit != 0 && snapshot.QuantityUnit != QuantityUnitBase {
				return 0, fmt.Errorf(
					"%w: order %d has invalid quantity unit %s",
					ErrInvalidSnapshot,
					snapshot.ID,
					snapshot.QuantityUnit,
				)
			}
			if snapshot.TimeInForce != 0 && snapshot.TimeInForce != TimeInForceGTC {
				return 0, fmt.Errorf(
					"%w: order %d has invalid resting time in force %s",
					ErrInvalidSnapshot,
					snapshot.ID,
					snapshot.TimeInForce,
				)
			}
			if snapshot.TerminationReason != TerminationReasonNone {
				return 0, fmt.Errorf(
					"%w: order %d has termination reason %s",
					ErrInvalidSnapshot,
					snapshot.ID,
					snapshot.TerminationReason,
				)
			}
			if !restorableStatus(snapshot.Status) {
				return 0, fmt.Errorf("%w: order %d has status %s", ErrInvalidSnapshot, snapshot.ID, snapshot.Status)
			}

			orderIdx, order, err := restoreOrder(snapshot, orderArena, poolShard)
			if err != nil {
				return 0, err
			}
			limit.add(orderArena, limitIdx, order)
			orders[order.ID] = orderIdx
			levelVolume += order.Size
		}
		if level.TotalVolume != levelVolume {
			return 0, fmt.Errorf(
				"%w: level %v volume=%v orders=%v",
				ErrInvalidSnapshot,
				level.Price,
				level.TotalVolume,
				levelVolume,
			)
		}
		limit.TotalVolume = levelVolume
		totalVolume += levelVolume
	}
	return totalVolume, nil
}

func restoreOrder(
	snapshot OrderSnapshot,
	arena *orderArena,
	poolShard int,
) (uint32, *Order, error) {
	spec := OrderSpec{
		ID:           snapshot.ID,
		UserID:       snapshot.UserID,
		Size:         snapshot.Size,
		Bid:          snapshot.Bid,
		Timestamp:    snapshot.Timestamp,
		Type:         OrderTypeLimit,
		QuantityUnit: snapshot.QuantityUnit,
		TimeInForce:  snapshot.TimeInForce,
	}
	orderIdx, order, ok := arena.acquireSpec(poolShard, spec)
	if !ok {
		return invalidIdx, nil, fmt.Errorf("%w: capacity=%d", ErrOrderPoolExhausted, arena.capacity)
	}
	order.OriginalSize = snapshot.OriginalSize
	order.FilledSize = snapshot.FilledSize
	if order.QuantityUnit == 0 {
		order.QuantityUnit = QuantityUnitBase
	}
	if order.TimeInForce == 0 {
		order.TimeInForce = TimeInForceGTC
	}
	order.Status = snapshot.Status
	return orderIdx, order, nil
}

func restorableStatus(status OrderStatus) bool {
	return status == OrderStatusOpen || status == OrderStatusPartiallyFilled
}

// BookRestoreBuilder builds a detached orderbook graph and publishes it only
// after every stream and checksum check succeeds. Abort returns every acquired
// order slot and price node to the owning pools.
type BookRestoreBuilder struct {
	ob       *Orderbook
	validate bool
	closed   bool

	asks   priceTree
	bids   priceTree
	limits limitArena
	orders map[OrderID]uint32

	orderArena *orderArena
	poolShard  int

	currentLimitIdx  uint32
	currentLimit     *Limit
	currentBid       bool
	currentPrice     float64
	currentVolume    float64
	expectedOrders   int
	actualOrders     int
	havePreviousAsk  bool
	havePreviousBid  bool
	previousAskPrice float64
	previousBidPrice float64

	askVolume float64
	bidVolume float64
}

// BeginRestore reserves the target orderbook for a transactional stream. The
// caller must call Commit or Abort exactly once.
func (ob *Orderbook) BeginRestore(orderCountHint int, validate bool) (*BookRestoreBuilder, error) {
	ob.lockWrite()

	if len(ob.orders) != 0 || ob.asks.root != nil || ob.bids.root != nil {
		ob.unlockWrite()
		return nil, ErrBookNotEmpty
	}
	mapCapacity := orderCountHint
	if mapCapacity < 0 {
		mapCapacity = 0
	}
	if mapCapacity > 1<<20 {
		mapCapacity = 1 << 20
	}
	return &BookRestoreBuilder{
		ob:              ob,
		validate:        validate,
		asks:            priceTree{bestIdx: invalidIdx},
		bids:            priceTree{bid: true, bestIdx: invalidIdx},
		limits:          newLimitArena(),
		orders:          make(map[OrderID]uint32, mapCapacity),
		orderArena:      ob.orderArena(),
		poolShard:       ob.orderPoolShard,
		currentLimitIdx: invalidIdx,
	}, nil
}

// BeginLevel starts one price level. Levels must be ordered best-to-worst on
// each side, matching the persisted snapshot format.
func (b *BookRestoreBuilder) BeginLevel(
	bid bool,
	price float64,
	totalVolume float64,
	orderCount int,
) error {
	if b == nil || b.closed {
		return fmt.Errorf("%w: restore builder is closed", ErrInvalidSnapshot)
	}
	if b.currentLimit != nil {
		return fmt.Errorf("%w: previous level has not ended", ErrInvalidSnapshot)
	}
	if price <= 0 || math.IsNaN(price) || math.IsInf(price, 0) {
		return fmt.Errorf("%w: invalid price %v", ErrInvalidSnapshot, price)
	}
	if totalVolume <= 0 || math.IsNaN(totalVolume) || math.IsInf(totalVolume, 0) {
		return fmt.Errorf("%w: invalid level volume %v", ErrInvalidSnapshot, totalVolume)
	}
	if orderCount < 1 {
		return fmt.Errorf("%w: invalid level order count %d", ErrInvalidSnapshot, orderCount)
	}
	if bid {
		if b.havePreviousBid && b.previousBidPrice <= price {
			return fmt.Errorf("%w: bids are not descending", ErrInvalidSnapshot)
		}
		if b.asks.find(price) != invalidIdx {
			return fmt.Errorf("%w: price appears on both sides", ErrInvalidSnapshot)
		}
	} else {
		if b.havePreviousAsk && b.previousAskPrice >= price {
			return fmt.Errorf("%w: asks are not ascending", ErrInvalidSnapshot)
		}
		if b.bids.find(price) != invalidIdx {
			return fmt.Errorf("%w: price appears on both sides", ErrInvalidSnapshot)
		}
	}

	tree := &b.asks
	if bid {
		tree = &b.bids
	}
	if tree.find(price) != invalidIdx {
		return fmt.Errorf("%w: duplicate level at %v", ErrInvalidSnapshot, price)
	}
	limitIdx := b.limits.acquire(price)
	limit := b.limits.slot(limitIdx)
	tree.insert(&b.ob.priceNodes, &b.limits, limitIdx)

	b.currentLimitIdx = limitIdx
	b.currentLimit = limit
	b.currentBid = bid
	b.currentPrice = price
	b.currentVolume = totalVolume
	b.expectedOrders = orderCount
	b.actualOrders = 0
	return nil
}

// AddOrder appends one FIFO order to the current level.
func (b *BookRestoreBuilder) AddOrder(snapshot OrderSnapshot) error {
	if b == nil || b.closed || b.currentLimit == nil {
		return fmt.Errorf("%w: no active restore level", ErrInvalidSnapshot)
	}
	if b.actualOrders >= b.expectedOrders {
		return fmt.Errorf("%w: level %v has too many orders", ErrInvalidSnapshot, b.currentPrice)
	}
	if b.validate {
		if err := validateRestoreOrder(snapshot, b.currentBid, b.currentPrice); err != nil {
			return err
		}
	}
	if snapshot.ID == 0 {
		return fmt.Errorf("%w: order ID is zero", ErrInvalidSnapshot)
	}
	if _, exists := b.orders[snapshot.ID]; exists {
		return fmt.Errorf("%w: duplicate order ID %d", ErrInvalidSnapshot, snapshot.ID)
	}
	if snapshot.Bid != b.currentBid {
		return fmt.Errorf("%w: order %d side mismatch", ErrInvalidSnapshot, snapshot.ID)
	}
	if snapshot.Price != b.currentPrice {
		return fmt.Errorf("%w: order %d price mismatch", ErrInvalidSnapshot, snapshot.ID)
	}

	orderIdx, order, err := restoreOrder(snapshot, b.orderArena, b.poolShard)
	if err != nil {
		return err
	}
	b.currentLimit.add(b.orderArena, b.currentLimitIdx, order)
	b.orders[order.ID] = orderIdx
	b.currentLimit.TotalVolume += order.Size
	b.actualOrders++
	return nil
}

// EndLevel validates the order count and aggregate volume for the level.
func (b *BookRestoreBuilder) EndLevel() error {
	if b == nil || b.closed || b.currentLimit == nil {
		return fmt.Errorf("%w: no active restore level", ErrInvalidSnapshot)
	}
	if b.actualOrders != b.expectedOrders {
		return fmt.Errorf(
			"%w: level %v expected %d orders, got %d",
			ErrInvalidSnapshot,
			b.currentPrice,
			b.expectedOrders,
			b.actualOrders,
		)
	}
	actualVolume := b.currentLimit.TotalVolume
	if math.Abs(actualVolume-b.currentVolume) > 1e-9 {
		return fmt.Errorf(
			"%w: level %v volume=%v orders=%v",
			ErrInvalidSnapshot,
			b.currentPrice,
			b.currentVolume,
			actualVolume,
		)
	}
	if b.currentBid {
		b.bidVolume += actualVolume
		b.havePreviousBid = true
		b.previousBidPrice = b.currentPrice
	} else {
		b.askVolume += actualVolume
		b.havePreviousAsk = true
		b.previousAskPrice = b.currentPrice
	}
	b.currentLimitIdx = invalidIdx
	b.currentLimit = nil
	b.expectedOrders = 0
	b.actualOrders = 0
	return nil
}

// Commit atomically publishes the restored graph into the target orderbook.
func (b *BookRestoreBuilder) Commit() error {
	if b == nil || b.closed {
		return fmt.Errorf("%w: restore builder is closed", ErrInvalidSnapshot)
	}
	if b.currentLimit != nil {
		return fmt.Errorf("%w: active level has not ended", ErrInvalidSnapshot)
	}

	bestAsk := b.limits.slot(b.asks.best())
	bestBid := b.limits.slot(b.bids.best())
	if bestAsk != nil && bestBid != nil && bestBid.Price >= bestAsk.Price {
		return fmt.Errorf(
			"%w: crossed book bid=%v ask=%v",
			ErrInvalidSnapshot,
			bestBid.Price,
			bestAsk.Price,
		)
	}

	b.ob.asks = b.asks
	b.ob.bids = b.bids
	b.ob.orders = b.orders
	b.ob.limits = b.limits
	b.ob.askVolume = b.askVolume
	b.ob.bidVolume = b.bidVolume
	b.closed = true
	b.ob.unlockWrite()
	return nil
}

// Abort releases every temporary structure. It is idempotent after Commit.
func (b *BookRestoreBuilder) Abort() {
	if b == nil || b.closed {
		return
	}
	for _, orderIdx := range b.orders {
		b.orderArena.release(orderIdx)
	}
	b.asks.releaseAll(&b.ob.priceNodes)
	b.bids.releaseAll(&b.ob.priceNodes)
	b.orders = nil
	b.currentLimit = nil
	b.closed = true
	b.ob.unlockWrite()
}

func validateRestoreOrder(snapshot OrderSnapshot, bid bool, price float64) error {
	if snapshot.ID == 0 {
		return fmt.Errorf("%w: order ID is zero", ErrInvalidSnapshot)
	}
	if snapshot.Bid != bid {
		return fmt.Errorf("%w: order %d side mismatch", ErrInvalidSnapshot, snapshot.ID)
	}
	if snapshot.Price != price {
		return fmt.Errorf("%w: order %d price mismatch", ErrInvalidSnapshot, snapshot.ID)
	}
	if snapshot.Size <= 0 || math.IsNaN(snapshot.Size) || math.IsInf(snapshot.Size, 0) {
		return fmt.Errorf("%w: order %d has invalid size %v", ErrInvalidSnapshot, snapshot.ID, snapshot.Size)
	}
	if snapshot.OriginalSize <= 0 || math.IsNaN(snapshot.OriginalSize) || math.IsInf(snapshot.OriginalSize, 0) {
		return fmt.Errorf(
			"%w: order %d has invalid original size %v",
			ErrInvalidSnapshot,
			snapshot.ID,
			snapshot.OriginalSize,
		)
	}
	if snapshot.FilledSize < 0 || math.IsNaN(snapshot.FilledSize) || math.IsInf(snapshot.FilledSize, 0) {
		return fmt.Errorf(
			"%w: order %d has invalid filled size %v",
			ErrInvalidSnapshot,
			snapshot.ID,
			snapshot.FilledSize,
		)
	}
	if math.Abs(snapshot.OriginalSize-snapshot.FilledSize-snapshot.Size) > 1e-9 {
		return fmt.Errorf(
			"%w: order %d quantity invariant original=%v filled=%v remaining=%v",
			ErrInvalidSnapshot,
			snapshot.ID,
			snapshot.OriginalSize,
			snapshot.FilledSize,
			snapshot.Size,
		)
	}
	if snapshot.Type != 0 && snapshot.Type != OrderTypeLimit {
		return fmt.Errorf("%w: order %d has non-limit type %s", ErrInvalidSnapshot, snapshot.ID, snapshot.Type)
	}
	if snapshot.QuantityUnit != 0 && snapshot.QuantityUnit != QuantityUnitBase {
		return fmt.Errorf(
			"%w: order %d has invalid quantity unit %s",
			ErrInvalidSnapshot,
			snapshot.ID,
			snapshot.QuantityUnit,
		)
	}
	if snapshot.TimeInForce != 0 && snapshot.TimeInForce != TimeInForceGTC {
		return fmt.Errorf(
			"%w: order %d has invalid resting time in force %s",
			ErrInvalidSnapshot,
			snapshot.ID,
			snapshot.TimeInForce,
		)
	}
	if snapshot.TerminationReason != TerminationReasonNone {
		return fmt.Errorf(
			"%w: order %d has termination reason %s",
			ErrInvalidSnapshot,
			snapshot.ID,
			snapshot.TerminationReason,
		)
	}
	if !restorableStatus(snapshot.Status) {
		return fmt.Errorf("%w: order %d has status %s", ErrInvalidSnapshot, snapshot.ID, snapshot.Status)
	}
	return nil
}
