// Package matching implements the pure deterministic, single-writer, lock-free
// orderbook core. It has zero dependencies on sync, atomic, context, time, fmt,
// or I/O packages. Concurrency, memory lifecycle, and persistence belong
// exclusively to the architecture runtime shell.
package matching

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"

const (
	invalidIdx uint32 = ^uint32(0)

	orderFlagBid    uint8 = 1 << 0
	orderFlagPooled uint8 = 1 << 1

	growOrderChunkShift = 8
	growOrderChunkSize  = 1 << growOrderChunkShift

	limitChunkShift = 6
	limitChunkSize  = 1 << limitChunkShift
)

// Order is a compact, recursively pointer-free (GC noscan) resting order.
// All fields touched inside the FIFO matching inner loop reside in the first
// 64-byte cache line.
type Order struct {
	ID           contract.OrderID           // 8B (offset 0)
	UserID       contract.UserID            // 8B (offset 8)
	Size         contract.QtyLots           // 8B (offset 16)
	OriginalSize contract.QtyLots           // 8B (offset 24)
	FilledSize   contract.QtyLots           // 8B (offset 32)
	Timestamp    int64                      // 8B (offset 40)
	limitIdx     uint32                     // 4B (offset 48)
	prevIdx      uint32                     // 4B (offset 52)
	nextIdx      uint32                     // 4B (offset 56)
	poolSlot     uint32                     // 4B (offset 60)
	Status       contract.OrderStatus       // 1B (offset 64)
	Type         contract.OrderType         // 1B (offset 65)
	QuantityUnit contract.QuantityUnit      // 1B (offset 66)
	TimeInForce  contract.TimeInForce       // 1B (offset 67)
	TermReason   contract.TerminationReason // 1B (offset 68)
	Flags        uint8                      // 1B (offset 69)
	_            uint16                     // 2B (offset 70..71)
}

func (o *Order) isBid() bool    { return o.Flags&orderFlagBid != 0 }
func (o *Order) isPooled() bool { return o.Flags&orderFlagPooled != 0 }
func (o *Order) isFilled() bool { return o.Size <= 0 }

func (o *Order) fill(qty contract.QtyLots) {
	o.Size -= qty
	o.FilledSize += qty
}

func (o *Order) reset() {
	slot := o.poolSlot
	*o = Order{
		limitIdx: invalidIdx,
		prevIdx:  invalidIdx,
		nextIdx:  invalidIdx,
		poolSlot: slot,
	}
}

func (o *Order) initFromCommand(cmd *contract.Command) {
	var flags uint8
	if cmd.Bid {
		flags |= orderFlagBid
	}
	qtyUnit := cmd.QuantityUnit
	if qtyUnit == contract.QuantityUnitNone {
		qtyUnit = contract.QuantityUnitBase
	}
	tif := cmd.TimeInForce
	if tif == contract.TimeInForceNone {
		tif = contract.TimeInForceGTC
	}
	o.ID = cmd.OrderID
	o.UserID = cmd.UserID
	o.Size = cmd.Size
	o.OriginalSize = cmd.Size
	o.FilledSize = 0
	o.Timestamp = cmd.Timestamp
	o.Status = contract.OrderStatusNew
	o.Type = contract.OrderTypeLimit
	o.QuantityUnit = qtyUnit
	o.TimeInForce = tif
	o.TermReason = contract.TerminationReasonNone
	o.Flags = flags
	o.limitIdx = invalidIdx
	o.prevIdx = invalidIdx
	o.nextIdx = invalidIdx
}

func (o *Order) snapshot(price contract.PriceTicks) contract.OrderSnapshot {
	return contract.OrderSnapshot{
		ID:                o.ID,
		UserID:            o.UserID,
		Price:             price,
		Size:              o.Size,
		OriginalSize:      o.OriginalSize,
		FilledSize:        o.FilledSize,
		Timestamp:         o.Timestamp,
		Status:            o.Status,
		Type:              o.Type,
		QuantityUnit:      o.QuantityUnit,
		TimeInForce:       o.TimeInForce,
		TerminationReason: o.TermReason,
		Bid:               o.isBid(),
	}
}

// Limit is a pointer-free price level linking resting Order slots by uint32
// arena indices in FIFO time priority order.
type Limit struct {
	Price       contract.PriceTicks
	TotalVolume contract.QtyLots
	headIdx     uint32
	tailIdx     uint32
	size        int32
	freeNextIdx uint32
	inUse       bool
	_           [3]byte
}

func (l *Limit) reset(price contract.PriceTicks) {
	l.Price = price
	l.TotalVolume = 0
	l.headIdx = invalidIdx
	l.tailIdx = invalidIdx
	l.size = 0
	l.freeNextIdx = invalidIdx
}

func (l *Limit) add(orders *orderArena, limitIdx uint32, o *Order) {
	idx := o.poolSlot
	o.limitIdx = limitIdx
	o.prevIdx = l.tailIdx
	o.nextIdx = invalidIdx
	if l.tailIdx == invalidIdx {
		l.headIdx = idx
	} else if tail := orders.slot(l.tailIdx); tail != nil {
		tail.nextIdx = idx
	}
	l.tailIdx = idx
	l.size++
}

func (l *Limit) unlink(orders *orderArena, o *Order) {
	if o.prevIdx == invalidIdx {
		l.headIdx = o.nextIdx
	} else if prev := orders.slot(o.prevIdx); prev != nil {
		prev.nextIdx = o.nextIdx
	}
	if o.nextIdx == invalidIdx {
		l.tailIdx = o.prevIdx
	} else if next := orders.slot(o.nextIdx); next != nil {
		next.prevIdx = o.prevIdx
	}
	o.limitIdx = invalidIdx
	o.prevIdx = invalidIdx
	o.nextIdx = invalidIdx
	l.size--
}

type orderArena struct {
	fixed     []Order
	chunks    [][]Order
	capacity  uint32
	allocated uint32
	freeHead  uint32
	freeCount int
	growable  bool
}

func newGrowableOrderArena() orderArena {
	return orderArena{
		capacity: invalidIdx,
		freeHead: invalidIdx,
		growable: true,
	}
}

func newFixedOrderArena(capacity uint32) orderArena {
	a := orderArena{
		capacity: capacity,
		freeHead: invalidIdx,
	}
	if capacity == 0 {
		return a
	}
	a.fixed = make([]Order, int(capacity))
	for i := range a.fixed {
		idx := uint32(i)
		o := &a.fixed[i]
		o.limitIdx = invalidIdx
		o.prevIdx = invalidIdx
		o.nextIdx = idx + 1
		o.poolSlot = idx
		o.Flags = orderFlagPooled
	}
	a.fixed[len(a.fixed)-1].nextIdx = invalidIdx
	a.freeHead = 0
	a.allocated = capacity
	a.freeCount = len(a.fixed)
	return a
}

func (a *orderArena) slot(idx uint32) *Order {
	if idx >= a.allocated {
		return nil
	}
	if a.fixed != nil {
		return &a.fixed[idx]
	}
	chunk := int(idx >> growOrderChunkShift)
	offset := int(idx & (growOrderChunkSize - 1))
	if chunk >= len(a.chunks) || offset >= len(a.chunks[chunk]) {
		return nil
	}
	return &a.chunks[chunk][offset]
}

func (a *orderArena) acquire() (uint32, *Order, bool) {
	if a.freeHead == invalidIdx && !a.grow() {
		return invalidIdx, nil, false
	}
	idx := a.freeHead
	o := a.slot(idx)
	if o == nil {
		return invalidIdx, nil, false
	}
	a.freeHead = o.nextIdx
	a.freeCount--
	o.nextIdx = invalidIdx
	o.poolSlot = idx
	o.Flags &^= orderFlagPooled
	return idx, o, true
}

func (a *orderArena) release(idx uint32) {
	o := a.slot(idx)
	if o == nil || o.isPooled() {
		return
	}
	*o = Order{
		limitIdx: invalidIdx,
		prevIdx:  invalidIdx,
		nextIdx:  a.freeHead,
		poolSlot: idx,
		Flags:    orderFlagPooled,
	}
	a.freeHead = idx
	a.freeCount++
}

func (a *orderArena) grow() bool {
	if a.fixed != nil || !a.growable {
		return false
	}
	size := uint32(growOrderChunkSize)
	if uint64(a.allocated)+uint64(size) >= uint64(invalidIdx) {
		return false
	}
	chunk := make([]Order, int(size))
	start := a.allocated
	for i := range chunk {
		idx := start + uint32(i)
		o := &chunk[i]
		o.limitIdx = invalidIdx
		o.prevIdx = invalidIdx
		o.nextIdx = idx + 1
		o.poolSlot = idx
		o.Flags = orderFlagPooled
	}
	chunk[len(chunk)-1].nextIdx = a.freeHead
	a.freeHead = start
	a.freeCount += len(chunk)
	a.allocated += size
	a.chunks = append(a.chunks, chunk)
	return true
}

type limitArena struct {
	chunks    [][]Limit
	allocated uint32
	freeHead  uint32
	freeCount int
}

func newLimitArena() limitArena {
	return limitArena{
		freeHead: invalidIdx,
	}
}

func (a *limitArena) slot(idx uint32) *Limit {
	if idx >= a.allocated {
		return nil
	}
	chunk := int(idx >> limitChunkShift)
	offset := int(idx & (limitChunkSize - 1))
	if chunk >= len(a.chunks) || offset >= len(a.chunks[chunk]) {
		return nil
	}
	return &a.chunks[chunk][offset]
}

func (a *limitArena) acquire(price contract.PriceTicks) (uint32, bool) {
	if a.freeHead == invalidIdx && !a.grow() {
		return invalidIdx, false
	}
	idx := a.freeHead
	limit := a.slot(idx)
	if limit == nil {
		return invalidIdx, false
	}
	a.freeHead = limit.freeNextIdx
	a.freeCount--
	limit.reset(price)
	limit.inUse = true
	return idx, true
}

func (a *limitArena) release(idx uint32) {
	limit := a.slot(idx)
	if limit == nil || !limit.inUse {
		return
	}
	limit.reset(0)
	limit.inUse = false
	limit.freeNextIdx = a.freeHead
	a.freeHead = idx
	a.freeCount++
}

func (a *limitArena) grow() bool {
	if uint64(a.allocated)+uint64(limitChunkSize) >= uint64(invalidIdx) {
		return false
	}
	chunk := make([]Limit, limitChunkSize)
	start := a.allocated
	for i := range chunk {
		idx := start + uint32(i)
		limit := &chunk[i]
		limit.headIdx = invalidIdx
		limit.tailIdx = invalidIdx
		limit.freeNextIdx = idx + 1
	}
	chunk[len(chunk)-1].freeNextIdx = a.freeHead
	a.freeHead = start
	a.freeCount += len(chunk)
	a.allocated += limitChunkSize
	a.chunks = append(a.chunks, chunk)
	return true
}
