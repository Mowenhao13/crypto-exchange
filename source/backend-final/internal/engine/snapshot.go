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

	askVolume, err := restoreLevels(snapshot.Asks, false, &asks, askLimits, orders)
	if err != nil {
		return err
	}
	bidVolume, err := restoreLevels(snapshot.Bids, true, &bids, bidLimits, orders)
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
	return nil
}

func restoreLevels(
	levels []BookLevel,
	bid bool,
	tree *priceTree,
	limits map[float64]*Limit,
	orders map[OrderID]*Order,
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
			if !restorableStatus(snapshot.Status) {
				return 0, fmt.Errorf("%w: order %d has status %s", ErrInvalidSnapshot, snapshot.ID, snapshot.Status)
			}

			order := &Order{}
			order.prepare(snapshot.ID, snapshot.UserID, snapshot.Size, snapshot.Bid, snapshot.Timestamp)
			order.Status = snapshot.Status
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

func restorableStatus(status OrderStatus) bool {
	return status == OrderStatusOpen || status == OrderStatusPartiallyFilled
}
