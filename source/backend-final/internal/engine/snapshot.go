package engine

import (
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

// Snapshot returns asks and bids under one read lock.
func (ob *Orderbook) Snapshot() BookSnapshot {
	ob.mu.RLock()
	defer ob.mu.RUnlock()

	return BookSnapshot{
		Asks: ob.asks.levels(),
		Bids: ob.bids.levels(),
	}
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
	ob.mu.Lock()
	defer ob.mu.Unlock()

	if len(ob.orders) != 0 || ob.asks.root != nil || ob.bids.root != nil {
		return ErrBookNotEmpty
	}

	asks := priceTree{}
	bids := priceTree{bid: true}
	askLimits := make(map[float64]*Limit)
	bidLimits := make(map[float64]*Limit)
	orders := make(map[OrderID]*Order)
	restored := false
	defer func() {
		if restored {
			return
		}
		for _, order := range orders {
			ob.releaseOrder(order)
		}
	}()

	restoreSide := restoreLevels
	if !validate {
		restoreSide = restoreLevelsValidated
	}
	askVolume, err := restoreSide(snapshot.Asks, false, &asks, askLimits, orders, ob.orderPool)
	if err != nil {
		return err
	}
	bidVolume, err := restoreSide(snapshot.Bids, true, &bids, bidLimits, orders, ob.orderPool)
	if err != nil {
		return err
	}

	bestAsk := asks.best()
	bestBid := bids.best()
	if bestAsk != nil && bestBid != nil && bestBid.Price >= bestAsk.Price {
		return fmt.Errorf("%w: crossed book bid=%v ask=%v", ErrInvalidSnapshot, bestBid.Price, bestAsk.Price)
	}

	ob.asks = asks
	ob.bids = bids
	ob.askLimits = askLimits
	ob.bidLimits = bidLimits
	ob.orders = orders
	ob.askVolume = askVolume
	ob.bidVolume = bidVolume
	restored = true
	return nil
}

func restoreLevelsValidated(
	levels []BookLevel,
	bid bool,
	tree *priceTree,
	limits map[float64]*Limit,
	orders map[OrderID]*Order,
	pool *OrderPool,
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
		if _, exists := limits[level.Price]; exists {
			return 0, fmt.Errorf("%w: duplicate level at %v", ErrInvalidSnapshot, level.Price)
		}

		limit := NewLimit(level.Price)
		limits[level.Price] = limit
		tree.insert(limit)

		var levelVolume float64
		for _, snapshot := range level.Orders {
			if _, exists := orders[snapshot.ID]; exists {
				return 0, fmt.Errorf("%w: duplicate order ID %d", ErrInvalidSnapshot, snapshot.ID)
			}
			order, err := restoreOrder(snapshot, pool)
			if err != nil {
				return 0, err
			}
			limit.add(order)
			orders[order.ID] = order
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
	limits map[float64]*Limit,
	orders map[OrderID]*Order,
	pool *OrderPool,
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
		if _, exists := limits[level.Price]; exists {
			return 0, fmt.Errorf("%w: duplicate level at %v", ErrInvalidSnapshot, level.Price)
		}

		limit := NewLimit(level.Price)
		limits[level.Price] = limit
		tree.insert(limit)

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

			order, err := restoreOrder(snapshot, pool)
			if err != nil {
				return 0, err
			}
			limit.add(order)
			orders[order.ID] = order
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

func restoreOrder(snapshot OrderSnapshot, pool *OrderPool) (*Order, error) {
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
	var (
		order *Order
		err   error
	)
	if pool == nil {
		order = NewOrderWithSpec(spec)
	} else {
		order, err = pool.acquireSpec(0, spec)
		if err != nil {
			return nil, err
		}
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
	return order, nil
}

func restorableStatus(status OrderStatus) bool {
	return status == OrderStatusOpen || status == OrderStatusPartiallyFilled
}
