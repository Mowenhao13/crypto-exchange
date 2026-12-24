package matching

import (
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
)

// Options configures a pure single-writer Book instance.
type Options struct {
	MarketID          contract.MarketID
	MarketSlot        contract.MarketSlot
	Rules             contract.MarketRules
	OrderCapacity     uint32 // 0 uses a growable chunked arena
	InitialOrderMap   int
}

// Book is a pure deterministic, single-writer, lock-free orderbook.
// It owns its resting Order/Limit arenas and price trees, and emits immutable
// value events exclusively into the borrowed *contract.EventBuffer.
type Book struct {
	marketID       contract.MarketID
	marketSlot     contract.MarketSlot
	rules          contract.MarketRules
	asks           priceTree
	bids           priceTree
	orders         map[contract.OrderID]uint32
	orderArena     orderArena
	limitArena     limitArena
	priceNodes     priceNodePool
	askVolume      contract.QtyLots
	bidVolume      contract.QtyLots
	nextEventSeq   uint64
	nextTradeID    uint64
	currentEpoch   uint64
	scratchOrder   Order
}

// NewBook constructs a lock-free orderbook configured by opts.
func NewBook(opts Options) *Book {
	rules := opts.Rules
	if rules.ScaleVersion == 0 {
		rules = contract.DefaultMarketRules()
	}
	var arena orderArena
	if opts.OrderCapacity > 0 {
		arena = newFixedOrderArena(opts.OrderCapacity)
	} else {
		arena = newGrowableOrderArena()
	}
	mapCap := opts.InitialOrderMap
	if mapCap == 0 && opts.OrderCapacity > 0 {
		mapCap = int(opts.OrderCapacity)
	}
	b := &Book{
		marketID:   opts.MarketID,
		marketSlot: opts.MarketSlot,
		rules:      rules,
		asks:       newPriceTree(false),
		bids:       newPriceTree(true),
		orders:     make(map[contract.OrderID]uint32, mapCap),
		orderArena: arena,
		limitArena: newLimitArena(),
	}
	b.scratchOrder.reset()
	return b
}

// Rules returns the book's fixed-point MarketRules.
func (b *Book) Rules() contract.MarketRules { return b.rules }

// AskVolume returns total resting ask base quantity.
func (b *Book) AskVolume() contract.QtyLots { return b.askVolume }

// BidVolume returns total resting bid base quantity.
func (b *Book) BidVolume() contract.QtyLots { return b.bidVolume }

// OpenOrderCount returns the number of currently resting GTC orders.
func (b *Book) OpenOrderCount() int { return len(b.orders) }

// OpenOrder returns a detached snapshot for an open order, if present.
func (b *Book) OpenOrder(id contract.OrderID) (contract.OrderSnapshot, bool) {
	idx, ok := b.orders[id]
	if !ok {
		return contract.OrderSnapshot{}, false
	}
	o := b.orderArena.slot(idx)
	if o == nil || o.limitIdx == invalidIdx {
		return contract.OrderSnapshot{}, false
	}
	lim := b.limitArena.slot(o.limitIdx)
	if lim == nil {
		return contract.OrderSnapshot{}, false
	}
	return o.snapshot(lim.Price), true
}

// BestBid returns the best resting bid price and volume.
func (b *Book) BestBid() (contract.PriceTicks, contract.QtyLots, bool) {
	_, lim := b.bids.best(&b.limitArena)
	if lim == nil {
		return 0, 0, false
	}
	return lim.Price, lim.TotalVolume, true
}

// BestAsk returns the best resting ask price and volume.
func (b *Book) BestAsk() (contract.PriceTicks, contract.QtyLots, bool) {
	_, lim := b.asks.best(&b.limitArena)
	if lim == nil {
		return 0, 0, false
	}
	return lim.Price, lim.TotalVolume, true
}

func (b *Book) addVolume(bid bool, delta contract.QtyLots) {
	if bid {
		b.bidVolume += delta
		return
	}
	b.askVolume += delta
}

func (b *Book) emitOrderState(buf *contract.EventBuffer, o *Order, price contract.PriceTicks, status contract.OrderStatus, ts int64) {
	if buf == nil {
		return
	}
	b.nextEventSeq++
	snap := o.snapshot(price)
	snap.Status = status
	buf.Emit(contract.Event{
		Epoch:        b.currentEpoch,
		Sequence:     b.nextEventSeq,
		ScaleVersion: b.rules.ScaleVersion,
		MarketID:     b.marketID,
		MarketSlot:   b.marketSlot,
		PriceScale:   b.rules.PriceScale,
		QtyScale:     b.rules.QtyScale,
		QuoteScale:   b.rules.QuoteScale,
		Kind:         contract.EventKindOrderState,
		Order: contract.OrderStateEvent{
			Order:     snap,
			Timestamp: ts,
		},
	})
}

func (b *Book) emitTrade(
	buf *contract.EventBuffer,
	maker *Order,
	taker *Order,
	price contract.PriceTicks,
	size contract.QtyLots,
	quoteUnits contract.QuoteUnits,
	ts int64,
) {
	if buf == nil {
		return
	}
	b.nextEventSeq++
	b.nextTradeID++
	makerSnap := maker.snapshot(price)
	takerSnap := taker.snapshot(price)
	askSnap, bidSnap := makerSnap, takerSnap
	if taker.isBid() == false {
		askSnap, bidSnap = takerSnap, makerSnap
	}
	buf.Emit(contract.Event{
		Epoch:        b.currentEpoch,
		Sequence:     b.nextEventSeq,
		ScaleVersion: b.rules.ScaleVersion,
		MarketID:     b.marketID,
		MarketSlot:   b.marketSlot,
		PriceScale:   b.rules.PriceScale,
		QtyScale:     b.rules.QtyScale,
		QuoteScale:   b.rules.QuoteScale,
		Kind:         contract.EventKindTrade,
		Trade: contract.TradeEvent{
			TradeID:      b.nextTradeID,
			AskOrder:     askSnap,
			BidOrder:     bidSnap,
			Size:         size,
			Price:        price,
			QuoteUnits:   quoteUnits,
			Timestamp:    ts,
			AggressorBid: taker.isBid(),
		},
	})
}

func (b *Book) computeQuote(price contract.PriceTicks, qty contract.QtyLots) (contract.QuoteUnits, bool) {
	v, err := fixedpoint.MulDivRound(int64(price), int64(qty), b.rules.PriceScale, b.rules.QtyScale, b.rules.QuoteScale)
	if err != nil {
		return 0, false
	}
	return contract.QuoteUnits(v), true
}

func (b *Book) applyOne(cmd *contract.Command, eventBuf *contract.EventBuffer) contract.CommandOutcome {
	startLen := 0
	if eventBuf != nil {
		startLen = len(eventBuf.Items)
	}
	b.currentEpoch = cmd.Epoch

	var out contract.CommandOutcome
	out.EventOffset = uint32(startLen)

	switch cmd.Kind {
	case contract.CommandPlaceLimit:
		out = b.applyPlaceLimit(cmd, eventBuf)
	case contract.CommandPlaceMarket:
		out = b.applyPlaceMarket(cmd, eventBuf)
	case contract.CommandCancel:
		out = b.applyCancel(cmd, eventBuf)
	case contract.CommandMove:
		out = b.applyMove(cmd, eventBuf)
	default:
		out.Reject = contract.RejectInvalidCommandKind
	}

	out.EventOffset = uint32(startLen)
	if eventBuf != nil {
		out.EventCount = uint16(len(eventBuf.Items) - startLen)
	}
	return out
}

func (b *Book) applyPlaceLimit(cmd *contract.Command, buf *contract.EventBuffer) contract.CommandOutcome {
	if cmd.QuantityUnit != contract.QuantityUnitNone && cmd.QuantityUnit != contract.QuantityUnitBase {
		return contract.CommandOutcome{Reject: contract.RejectQuoteLimitNotSupported}
	}
	tif := cmd.TimeInForce
	if tif == contract.TimeInForceNone {
		tif = contract.TimeInForceGTC
	}
	if tif != contract.TimeInForceGTC && tif != contract.TimeInForceIOC && tif != contract.TimeInForceFOK {
		return contract.CommandOutcome{Reject: contract.RejectUnsupportedTimeInForce}
	}
	if cmd.OrderID == 0 {
		return contract.CommandOutcome{Reject: contract.RejectInvalidOrderID}
	}
	if cmd.Size <= 0 {
		return contract.CommandOutcome{Reject: contract.RejectQtyNotPositive}
	}
	if cmd.Timestamp <= 0 {
		return contract.CommandOutcome{Reject: contract.RejectInvalidTimestamp}
	}
	if rej := b.rules.ValidateScaleMetadata(cmd.PriceScale, cmd.QtyScale, cmd.QuoteScale, cmd.ScaleVersion); rej != contract.RejectNone {
		return contract.CommandOutcome{Reject: rej}
	}
	if rej := b.rules.ValidatePrice(cmd.Price); rej != contract.RejectNone {
		return contract.CommandOutcome{Reject: rej}
	}
	if rej := b.rules.ValidateBaseQuantity(cmd.Size); rej != contract.RejectNone {
		return contract.CommandOutcome{Reject: rej}
	}
	if _, exists := b.orders[cmd.OrderID]; exists {
		return contract.CommandOutcome{Reject: contract.RejectDuplicateOrderID}
	}

	if tif == contract.TimeInForceIOC || tif == contract.TimeInForceFOK {
		o := &b.scratchOrder
		o.initFromCommand(cmd)
		out := b.placeLimitCore(cmd.Price, o, invalidIdx, invalidIdx, false, buf)
		o.reset()
		return out
	}

	orderIdx, o, ok := b.orderArena.acquire()
	if !ok {
		return contract.CommandOutcome{Reject: contract.RejectOrderArenaExhausted}
	}
	o.initFromCommand(cmd)
	out := b.placeLimitCore(cmd.Price, o, orderIdx, invalidIdx, false, buf)
	if out.Reject != contract.RejectNone || o.limitIdx == invalidIdx {
		b.orderArena.release(orderIdx)
	}
	return out
}

func (b *Book) placeLimitCore(
	price contract.PriceTicks,
	o *Order,
	orderIdx uint32,
	reusableLimitIdx uint32,
	existing bool,
	buf *contract.EventBuffer,
) contract.CommandOutcome {
	o.Type = contract.OrderTypeLimit
	o.TermReason = contract.TerminationReasonNone
	ts := o.Timestamp
	o.Status = contract.OrderStatusNew
	b.emitOrderState(buf, o, price, contract.OrderStatusAccepted, ts)

	if o.TimeInForce == contract.TimeInForceFOK && !b.canFillLimit(o, price) {
		o.Status = contract.OrderStatusExpired
		o.TermReason = contract.TerminationReasonFOKUnfillable
		b.emitOrderState(buf, o, price, o.Status, ts)
		if existing {
			delete(b.orders, o.ID)
		}
		return contract.CommandOutcome{FinalStatus: o.Status}
	}

	matchCount := b.matchBase(o, price, ts, buf)

	if !o.isFilled() {
		if o.TimeInForce == contract.TimeInForceIOC {
			o.Status = contract.OrderStatusExpired
			o.TermReason = contract.TerminationReasonIOCExpired
			b.emitOrderState(buf, o, price, o.Status, ts)
			if existing {
				delete(b.orders, o.ID)
			}
			return contract.CommandOutcome{
				MatchCount:  matchCount,
				FinalStatus: o.Status,
			}
		}

		tree := &b.asks
		if o.isBid() {
			tree = &b.bids
		}
		limIdx := tree.find(price)
		if limIdx == invalidIdx {
			if reusableLimitIdx != invalidIdx {
				reusable := b.limitArena.slot(reusableLimitIdx)
				reusable.reset(price)
				reusable.inUse = true
				limIdx = reusableLimitIdx
			} else {
				var ok bool
				limIdx, ok = b.limitArena.acquire(price)
				if !ok {
					if existing {
						delete(b.orders, o.ID)
					}
					return contract.CommandOutcome{
						MatchCount: matchCount,
						Reject:     contract.RejectLimitArenaExhausted,
					}
				}
			}
			tree.insert(&b.priceNodes, &b.limitArena, limIdx)
		} else if reusableLimitIdx != invalidIdx {
			b.limitArena.release(reusableLimitIdx)
		}
		lim := b.limitArena.slot(limIdx)
		lim.add(&b.orderArena, limIdx, o)
		lim.TotalVolume += o.Size
		b.addVolume(o.isBid(), o.Size)
		if !existing {
			b.orders[o.ID] = orderIdx
		}
		if matchCount > 0 {
			o.Status = contract.OrderStatusPartiallyFilled
		} else {
			o.Status = contract.OrderStatusOpen
		}
		b.emitOrderState(buf, o, price, o.Status, ts)
		return contract.CommandOutcome{
			MatchCount:  matchCount,
			FinalStatus: o.Status,
			OrderOpen:   true,
		}
	}

	o.Status = contract.OrderStatusFilled
	if existing {
		delete(b.orders, o.ID)
	}
	b.emitOrderState(buf, o, price, o.Status, ts)
	return contract.CommandOutcome{
		MatchCount:  matchCount,
		FinalStatus: o.Status,
	}
}

func (b *Book) applyPlaceMarket(cmd *contract.Command, buf *contract.EventBuffer) contract.CommandOutcome {
	if cmd.OrderID == 0 {
		return contract.CommandOutcome{Reject: contract.RejectInvalidOrderID}
	}
	if cmd.Size <= 0 {
		return contract.CommandOutcome{Reject: contract.RejectQtyNotPositive}
	}
	if cmd.Timestamp <= 0 {
		return contract.CommandOutcome{Reject: contract.RejectInvalidTimestamp}
	}
	qtyUnit := cmd.QuantityUnit
	if qtyUnit == contract.QuantityUnitNone {
		qtyUnit = contract.QuantityUnitBase
	}
	if qtyUnit != contract.QuantityUnitBase && qtyUnit != contract.QuantityUnitQuote {
		return contract.CommandOutcome{Reject: contract.RejectUnsupportedQuantityUnit}
	}
	if qtyUnit == contract.QuantityUnitQuote && !cmd.Bid {
		return contract.CommandOutcome{Reject: contract.RejectQuoteSellNotSupported}
	}
	if cmd.ProtectionPrice < 0 {
		return contract.CommandOutcome{Reject: contract.RejectNegativeProtectionPrice}
	}
	if rej := b.rules.ValidateScaleMetadata(cmd.PriceScale, cmd.QtyScale, cmd.QuoteScale, cmd.ScaleVersion); rej != contract.RejectNone {
		return contract.CommandOutcome{Reject: rej}
	}
	if qtyUnit == contract.QuantityUnitQuote {
		if rej := b.rules.ValidateQuoteQuantity(contract.QuoteUnits(cmd.Size)); rej != contract.RejectNone {
			return contract.CommandOutcome{Reject: rej}
		}
	} else {
		if rej := b.rules.ValidateBaseQuantity(cmd.Size); rej != contract.RejectNone {
			return contract.CommandOutcome{Reject: rej}
		}
	}
	if cmd.ProtectionPrice > 0 {
		if rej := b.rules.ValidatePrice(cmd.ProtectionPrice); rej != contract.RejectNone {
			return contract.CommandOutcome{Reject: rej}
		}
	}
	if _, exists := b.orders[cmd.OrderID]; exists {
		return contract.CommandOutcome{Reject: contract.RejectDuplicateOrderID}
	}

	o := &b.scratchOrder
	o.initFromCommand(cmd)
	o.Type = contract.OrderTypeMarket
	o.QuantityUnit = qtyUnit
	o.TimeInForce = contract.TimeInForceIOC
	o.TermReason = contract.TerminationReasonNone
	ts := o.Timestamp
	b.emitOrderState(buf, o, 0, contract.OrderStatusAccepted, ts)

	var matchCount uint16
	if qtyUnit == contract.QuantityUnitQuote {
		matchCount = b.matchQuote(o, cmd.ProtectionPrice, ts, buf)
	} else {
		matchCount = b.matchBase(o, cmd.ProtectionPrice, ts, buf)
	}

	if o.isFilled() {
		o.Status = contract.OrderStatusFilled
	} else {
		o.Status = contract.OrderStatusExpired
		o.TermReason = b.marketTerminationReason(o, cmd.ProtectionPrice)
	}
	b.emitOrderState(buf, o, 0, o.Status, ts)
	out := contract.CommandOutcome{
		MatchCount:  matchCount,
		FinalStatus: o.Status,
	}
	o.reset()
	return out
}

func (b *Book) applyCancel(cmd *contract.Command, buf *contract.EventBuffer) contract.CommandOutcome {
	orderIdx, ok := b.orders[cmd.OrderID]
	if !ok {
		return contract.CommandOutcome{Reject: contract.RejectOrderNotFound}
	}
	o := b.orderArena.slot(orderIdx)
	if o == nil || o.limitIdx == invalidIdx {
		return contract.CommandOutcome{Reject: contract.RejectOrderNotFound}
	}
	limIdx := o.limitIdx
	lim := b.limitArena.slot(limIdx)
	if lim == nil {
		return contract.CommandOutcome{Reject: contract.RejectOrderNotFound}
	}
	price := lim.Price
	ts := cmd.Timestamp
	if ts <= 0 {
		ts = o.Timestamp
	}

	b.addVolume(o.isBid(), -o.Size)
	lim.TotalVolume -= o.Size
	lim.unlink(&b.orderArena, o)
	if lim.size == 0 {
		if o.isBid() {
			b.bids.remove(&b.priceNodes, &b.limitArena, price)
		} else {
			b.asks.remove(&b.priceNodes, &b.limitArena, price)
		}
		b.limitArena.release(limIdx)
	}
	delete(b.orders, cmd.OrderID)
	o.Status = contract.OrderStatusCanceled
	o.TermReason = contract.TerminationReasonUserCanceled
	b.emitOrderState(buf, o, price, o.Status, ts)
	b.orderArena.release(orderIdx)
	return contract.CommandOutcome{FinalStatus: contract.OrderStatusCanceled}
}

func (b *Book) applyMove(cmd *contract.Command, buf *contract.EventBuffer) contract.CommandOutcome {
	orderIdx, ok := b.orders[cmd.OrderID]
	if !ok {
		return contract.CommandOutcome{Reject: contract.RejectOrderNotFound}
	}
	o := b.orderArena.slot(orderIdx)
	if o == nil || o.limitIdx == invalidIdx {
		return contract.CommandOutcome{Reject: contract.RejectOrderNotFound}
	}
	oldLimIdx := o.limitIdx
	oldLim := b.limitArena.slot(oldLimIdx)
	if oldLim == nil {
		return contract.CommandOutcome{Reject: contract.RejectOrderNotFound}
	}
	oldPrice := oldLim.Price
	oldSize := o.Size
	if cmd.Price != oldPrice {
		if rej := b.rules.ValidatePrice(cmd.Price); rej != contract.RejectNone {
			return contract.CommandOutcome{Reject: rej}
		}
	}
	if cmd.Size != oldSize {
		if rej := b.rules.ValidateBaseQuantity(cmd.Size); rej != contract.RejectNone {
			return contract.CommandOutcome{Reject: rej}
		}
	}
	ts := cmd.Timestamp
	if ts <= 0 {
		ts = o.Timestamp
	}
	oldBid := o.isBid()
	oldUserID := o.UserID

	if cmd.Price == oldPrice {
		b.addVolume(oldBid, -oldSize)
		oldLim.TotalVolume -= oldSize
		oldLim.unlink(&b.orderArena, o)

		o.Status = contract.OrderStatusCanceled
		o.TermReason = contract.TerminationReasonUserCanceled
		b.emitOrderState(buf, o, oldPrice, o.Status, ts)

		moveCmd := contract.Command{
			OrderID:      cmd.OrderID,
			UserID:       oldUserID,
			Price:        cmd.Price,
			Size:         cmd.Size,
			Bid:          oldBid,
			Timestamp:    ts,
			QuantityUnit: contract.QuantityUnitBase,
			TimeInForce:  contract.TimeInForceGTC,
		}
		o.initFromCommand(&moveCmd)
		b.emitOrderState(buf, o, cmd.Price, contract.OrderStatusAccepted, ts)

		oldLim.add(&b.orderArena, oldLimIdx, o)
		oldLim.TotalVolume += cmd.Size
		b.addVolume(oldBid, cmd.Size)
		o.Status = contract.OrderStatusOpen
		b.emitOrderState(buf, o, cmd.Price, o.Status, ts)
		return contract.CommandOutcome{
			FinalStatus: contract.OrderStatusOpen,
			OrderOpen:   true,
		}
	}

	b.addVolume(oldBid, -oldSize)
	oldLim.TotalVolume -= oldSize
	oldLim.unlink(&b.orderArena, o)
	reusableLimitIdx := invalidIdx
	if oldLim.size == 0 {
		if oldBid {
			b.bids.remove(&b.priceNodes, &b.limitArena, oldPrice)
		} else {
			b.asks.remove(&b.priceNodes, &b.limitArena, oldPrice)
		}
		reusableLimitIdx = oldLimIdx
	}

	o.Status = contract.OrderStatusCanceled
	o.TermReason = contract.TerminationReasonUserCanceled
	b.emitOrderState(buf, o, oldPrice, o.Status, ts)

	moveCmd := contract.Command{
		OrderID:      cmd.OrderID,
		UserID:       oldUserID,
		Price:        cmd.Price,
		Size:         cmd.Size,
		Bid:          oldBid,
		Timestamp:    ts,
		QuantityUnit: contract.QuantityUnitBase,
		TimeInForce:  contract.TimeInForceGTC,
	}
	o.initFromCommand(&moveCmd)
	out := b.placeLimitCore(cmd.Price, o, orderIdx, reusableLimitIdx, true, buf)
	if reusableLimitIdx != invalidIdx && o.limitIdx == invalidIdx {
		b.limitArena.release(reusableLimitIdx)
	}
	if out.Reject == contract.RejectNone && o.limitIdx == invalidIdx {
		b.orderArena.release(orderIdx)
	}
	return out
}

func (b *Book) canFillLimit(incoming *Order, limitPrice contract.PriceTicks) bool {
	remaining := incoming.Size
	fillable := false
	tree := &b.bids
	if incoming.isBid() {
		tree = &b.asks
	}
	tree.walkUntil(&b.limitArena, func(_ uint32, lim *Limit) bool {
		if !crosses(incoming.isBid(), lim.Price, limitPrice) {
			return false
		}
		if lim.TotalVolume >= remaining {
			fillable = true
			return false
		}
		remaining -= lim.TotalVolume
		return true
	})
	return fillable
}

func (b *Book) matchBase(incoming *Order, limitPrice contract.PriceTicks, ts int64, buf *contract.EventBuffer) uint16 {
	var matches uint16
	opp := &b.bids
	if incoming.isBid() {
		opp = &b.asks
	}
	for !incoming.isFilled() {
		limIdx, lim := opp.best(&b.limitArena)
		if lim == nil {
			break
		}
		if limitPrice > 0 && !crosses(incoming.isBid(), lim.Price, limitPrice) {
			break
		}
		for !incoming.isFilled() && lim.headIdx != invalidIdx {
			makerIdx := lim.headIdx
			maker := b.orderArena.slot(makerIdx)
			if maker == nil {
				break
			}
			fillQty := incoming.Size
			if maker.Size < fillQty {
				fillQty = maker.Size
			}
			quoteUnits, ok := b.computeQuote(lim.Price, fillQty)
			if !ok {
				break
			}
			maker.fill(fillQty)
			incoming.fill(fillQty)
			lim.TotalVolume -= fillQty
			b.addVolume(!incoming.isBid(), -fillQty)
			matches++

			b.emitTrade(buf, maker, incoming, lim.Price, fillQty, quoteUnits, ts)

			if maker.isFilled() {
				maker.Status = contract.OrderStatusFilled
				lim.unlink(&b.orderArena, maker)
				delete(b.orders, maker.ID)
				b.emitOrderState(buf, maker, lim.Price, maker.Status, ts)
				b.orderArena.release(makerIdx)
			} else {
				maker.Status = contract.OrderStatusPartiallyFilled
				b.emitOrderState(buf, maker, lim.Price, maker.Status, ts)
			}
		}
		if lim.size == 0 {
			opp.remove(&b.priceNodes, &b.limitArena, lim.Price)
			b.limitArena.release(limIdx)
		}
	}
	return matches
}

func (b *Book) matchQuote(incoming *Order, limitPrice contract.PriceTicks, ts int64, buf *contract.EventBuffer) uint16 {
	var matches uint16
	remainingQuote := contract.QuoteUnits(incoming.Size)
	opp := &b.asks
	for remainingQuote > 0 {
		limIdx, lim := opp.best(&b.limitArena)
		if lim == nil {
			break
		}
		if limitPrice > 0 && !crosses(true, lim.Price, limitPrice) {
			break
		}
		progressed := false
		for remainingQuote > 0 && lim.headIdx != invalidIdx {
			makerIdx := lim.headIdx
			maker := b.orderArena.slot(makerIdx)
			if maker == nil {
				break
			}
			rawLots, err := fixedpoint.BaseLotsForQuote(
				int64(remainingQuote),
				int64(lim.Price),
				b.rules.PriceScale,
				b.rules.QtyScale,
				b.rules.QuoteScale,
			)
			if err != nil {
				incoming.Size = contract.QtyLots(remainingQuote)
				return matches
			}
			maxLots := contract.QtyLots(rawLots)
			if b.rules.BaseLotSize > 1 {
				maxLots = (maxLots / b.rules.BaseLotSize) * b.rules.BaseLotSize
			}
			if maxLots <= 0 {
				incoming.Size = contract.QtyLots(remainingQuote)
				return matches
			}
			fillQty := maxLots
			if maker.Size < fillQty {
				fillQty = maker.Size
			}
			quoteUnits, ok := b.computeQuote(lim.Price, fillQty)
			if !ok || quoteUnits > remainingQuote {
				incoming.Size = contract.QtyLots(remainingQuote)
				return matches
			}
			maker.fill(fillQty)
			remainingQuote -= quoteUnits
			incoming.Size = contract.QtyLots(remainingQuote)
			incoming.FilledSize += contract.QtyLots(quoteUnits)
			lim.TotalVolume -= fillQty
			b.addVolume(false, -fillQty)
			matches++
			progressed = true

			b.emitTrade(buf, maker, incoming, lim.Price, fillQty, quoteUnits, ts)

			if maker.isFilled() {
				maker.Status = contract.OrderStatusFilled
				lim.unlink(&b.orderArena, maker)
				delete(b.orders, maker.ID)
				b.emitOrderState(buf, maker, lim.Price, maker.Status, ts)
				b.orderArena.release(makerIdx)
			} else {
				maker.Status = contract.OrderStatusPartiallyFilled
				b.emitOrderState(buf, maker, lim.Price, maker.Status, ts)
			}
		}
		if lim.size == 0 {
			opp.remove(&b.priceNodes, &b.limitArena, lim.Price)
			b.limitArena.release(limIdx)
		}
		if !progressed {
			break
		}
	}
	incoming.Size = contract.QtyLots(remainingQuote)
	return matches
}

func (b *Book) marketTerminationReason(incoming *Order, limitPrice contract.PriceTicks) contract.TerminationReason {
	opp := &b.bids
	if incoming.isBid() {
		opp = &b.asks
	}
	_, best := opp.best(&b.limitArena)
	if best == nil {
		return contract.TerminationReasonDepthExhausted
	}
	if limitPrice > 0 && !crosses(incoming.isBid(), best.Price, limitPrice) {
		return contract.TerminationReasonProtectionTriggered
	}
	if incoming.QuantityUnit == contract.QuantityUnitQuote {
		return contract.TerminationReasonLotSizeRemainder
	}
	return contract.TerminationReasonDepthExhausted
}

func crosses(bid bool, restingPrice, limitPrice contract.PriceTicks) bool {
	if bid {
		return restingPrice <= limitPrice
	}
	return restingPrice >= limitPrice
}
