package engine

import (
	"errors"
	"math/rand"
	"reflect"
	"testing"
)

func assert(t *testing.T, got, want any) {
	t.Helper()
	if !numericEqual(got, want) && !reflect.DeepEqual(got, want) {
		t.Fatalf("%+v != %+v", got, want)
	}
}

func numericEqual(got, want any) bool {
	left := reflect.ValueOf(got)
	right := reflect.ValueOf(want)
	if !left.IsValid() || !right.IsValid() {
		return false
	}
	switch left.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if right.CanFloat() {
			value := right.Float()
			return value == float64(left.Int())
		}
	case reflect.Float32, reflect.Float64:
		if right.CanInt() {
			return left.Float() == float64(right.Int())
		}
	}
	return false
}

func placeLimit(t *testing.T, ob *Orderbook, price PriceTicks, o *Order) []TradeEvent {
	t.Helper()
	matches, err := ob.PlaceLimitOrder(price, o)
	if err != nil {
		t.Fatalf("place limit order: %v", err)
	}
	return matches
}

func TestLastMarketTrade(t *testing.T) {
	ob := NewOrderbook()
	sellOrder := NewOrderWithID(1, 10, 10, false, 1)
	placeLimit(t, ob, 10_000, sellOrder)

	marketOrder := NewOrderWithID(2, 20, 10, true, 2)
	matches, err := ob.PlaceMarketOrder(marketOrder)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(matches), 1)

	trades := ob.TradesSnapshot()
	assert(t, len(trades), 1)
	assert(t, trades[0].Price, 10_000.0)
	assert(t, trades[0].AggressorBid, true)
	assert(t, trades[0].Size, matches[0].Size)
	assert(t, marketOrder.Status, OrderStatusFilled)
	assert(t, trades[0].AskOrder.Status, OrderStatusFilled)
}

func TestMarketAskTradeRecordsAggressorSide(t *testing.T) {
	ob := NewOrderbook()
	buyOrder := NewOrderWithID(1, 10, 10, true, 1)
	placeLimit(t, ob, 10_000, buyOrder)

	marketOrder := NewOrderWithID(2, 20, 10, false, 2)
	if _, err := ob.PlaceMarketOrder(marketOrder); err != nil {
		t.Fatal(err)
	}

	trades := ob.TradesSnapshot()
	assert(t, len(trades), 1)
	assert(t, trades[0].AggressorBid, false)
}

func TestLimitAddsOrdersInFIFOOrder(t *testing.T) {
	var (
		arena  orderArena
		limits limitArena
	)
	arena = newGrowableOrderArena()
	limits = newLimitArena()
	limitIdx := limits.acquire(10_000)
	l := limits.slot(limitIdx)

	orderAIdx, orderA, _ := arena.acquireSpec(0, OrderSpec{ID: 1, UserID: 1, Size: 5, Bid: true, Timestamp: 1})
	orderBIdx, orderB, _ := arena.acquireSpec(0, OrderSpec{ID: 2, UserID: 1, Size: 8, Bid: true, Timestamp: 2})
	orderCIdx, orderC, _ := arena.acquireSpec(0, OrderSpec{ID: 3, UserID: 1, Size: 10, Bid: true, Timestamp: 3})

	l.add(&arena, limitIdx, orderA)
	l.add(&arena, limitIdx, orderB)
	l.add(&arena, limitIdx, orderC)
	l.unlink(&arena, orderB)

	assert(t, l.Len(), 2)
	assert(t, l.peekIdx(), orderAIdx)
	assert(t, arena.slot(l.tailIdx), arena.slot(orderCIdx))
	assert(t, l.Orders(&arena)[1].ID, OrderID(3))
	assert(t, arena.slot(orderBIdx).pooled, false)
}

func TestPlaceLimitOrderIndexesWithoutSorting(t *testing.T) {
	ob := NewOrderbook()

	sellOrderA := NewOrderWithID(1, 1, 10, false, 1)
	sellOrderB := NewOrderWithID(2, 1, 5, false, 2)
	buyOrder := NewOrderWithID(3, 1, 4, true, 3)
	placeLimit(t, ob, 10_000, sellOrderA)
	placeLimit(t, ob, 9_000, sellOrderB)
	placeLimit(t, ob, 8_000, buyOrder)

	assert(t, ob.ActiveOrderCount(), 3)
	assert(t, ob.AskLevelCount(), 2)
	assert(t, ob.BidLevelCount(), 1)

	asks := ob.Asks()
	assert(t, len(asks), 2)
	assert(t, asks[0].Price, 9_000.0)
	assert(t, asks[1].Price, 10_000.0)
}

func TestPlaceMarketOrderMultiFillUsesPriceThenTimePriority(t *testing.T) {
	ob := NewOrderbook()

	buyOrderA := NewOrderWithID(1, 1, 5, true, 1)
	buyOrderB := NewOrderWithID(2, 1, 8, true, 2)
	buyOrderC := NewOrderWithID(3, 1, 1, true, 3)
	buyOrderD := NewOrderWithID(4, 1, 1, true, 4)

	placeLimit(t, ob, 5_000, buyOrderC)
	placeLimit(t, ob, 5_000, buyOrderD)
	placeLimit(t, ob, 9_000, buyOrderB)
	placeLimit(t, ob, 10_000, buyOrderA)

	assert(t, ob.BidTotalVolume(), 15.0)

	sellOrder := NewOrderWithID(5, 2, 10, false, 5)
	matches, err := ob.PlaceMarketOrder(sellOrder)
	if err != nil {
		t.Fatal(err)
	}

	assert(t, ob.BidTotalVolume(), 5.0)
	assert(t, ob.BidLevelCount(), 2)
	assert(t, len(matches), 2)
	assert(t, matches[0].Price, 10_000.0)
	assert(t, matches[1].Price, 9_000.0)
	assert(t, matches[0].BidOrder.ID, buyOrderA.ID)
	assert(t, matches[0].Size, 5.0)
	assert(t, matches[1].Size, 5.0)
}

func TestCrossingLimitOrderRestsResidual(t *testing.T) {
	ob := NewOrderbook()

	askA := NewOrderWithID(1, 1, 4, false, 1)
	askB := NewOrderWithID(2, 1, 6, false, 2)
	placeLimit(t, ob, 10_000, askA)
	placeLimit(t, ob, 11_000, askB)

	bid := NewOrderWithID(3, 2, 8, true, 3)
	matches := placeLimit(t, ob, 10_500, bid)

	assert(t, len(matches), 1)
	assert(t, matches[0].Price, 10_000.0)
	assert(t, matches[0].Size, 4.0)
	assert(t, bid.Size, 4.0)
	assert(t, bid.Status, OrderStatusPartiallyFilled)
	assert(t, ob.BidTotalVolume(), 4.0)
	assert(t, ob.AskTotalVolume(), 6.0)

	bids := ob.Bids()
	assert(t, len(bids), 1)
	assert(t, bids[0].Price, 10_500.0)
}

func TestLimitIOCExpiresResidualWithoutResting(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 10_000, NewOrderWithID(1, 1, 4, false, 1))

	order := NewOrderWithSpec(OrderSpec{
		ID:          2,
		UserID:      2,
		Size:        8,
		Bid:         true,
		Timestamp:   2,
		TimeInForce: TimeInForceIOC,
	})
	matches, err := ob.PlaceLimitOrder(10_500, order)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(matches), 1)
	assert(t, order.OriginalSize, 8.0)
	assert(t, order.FilledSize, 4.0)
	assert(t, order.Size, 4.0)
	assert(t, order.Status, OrderStatusExpired)
	assert(t, order.TerminationReason, TerminationReasonIOCExpired)
	assert(t, ob.ActiveOrderCount(), 0)
	assert(t, ob.BidTotalVolume(), 0.0)
}

func TestLimitFOKFillsAtomicallyAcrossLevels(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 100, NewOrderWithID(1, 1, 1, false, 1))
	placeLimit(t, ob, 101, NewOrderWithID(2, 2, 1, false, 2))

	order := NewOrderWithSpec(OrderSpec{
		ID:          3,
		UserID:      3,
		Size:        2,
		Bid:         true,
		Timestamp:   3,
		TimeInForce: TimeInForceFOK,
	})
	matches, err := ob.PlaceLimitOrder(101, order)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(matches), 2)
	assert(t, matches[0].Size, 1.0)
	assert(t, matches[1].Size, 1.0)
	assert(t, order.Status, OrderStatusFilled)
	assert(t, order.FilledSize, 2.0)
	assert(t, ob.ActiveOrderCount(), 0)
}

func TestLimitFOKUnfillableLeavesBookUnchanged(t *testing.T) {
	ob := NewOrderbook()
	ask := NewOrderWithID(1, 1, 1, false, 1)
	placeLimit(t, ob, 100, ask)

	order := NewOrderWithSpec(OrderSpec{
		ID:          2,
		UserID:      2,
		Size:        2,
		Bid:         true,
		Timestamp:   2,
		TimeInForce: TimeInForceFOK,
	})
	matches, err := ob.PlaceLimitOrder(101, order)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, matches, []TradeEvent(nil))
	assert(t, order.FilledSize, 0.0)
	assert(t, order.Size, 2.0)
	assert(t, order.Status, OrderStatusExpired)
	assert(t, order.TerminationReason, TerminationReasonFOKUnfillable)
	assert(t, ob.ActiveOrderCount(), 1)
	assert(t, ob.AskTotalVolume(), 1.0)
	assert(t, ask.FilledSize, 0.0)
}

func TestQuoteMarketBuyRespectsBudgetAndLotSize(t *testing.T) {
	ob := NewOrderbook()
	if err := ob.SetMarketRules(MarketRules{
		PriceTick:   1_000_000,
		BaseLotSize: 1_000_000,
		QuoteStep:   10_000,
	}); err != nil {
		t.Fatal(err)
	}
	placeLimit(t, ob, 10_000_000_000, NewOrderWithID(1, 1, 30_000_000, false, 1))
	placeLimit(t, ob, 12_000_000_000, NewOrderWithID(2, 2, 200_000_000, false, 2))

	order := NewOrderWithSpec(OrderSpec{
		ID:           3,
		UserID:       3,
		Size:         50_000_000,
		Bid:          true,
		Timestamp:    3,
		QuantityUnit: QuantityUnitQuote,
	})
	matches, err := ob.PlaceMarketOrder(order)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(matches), 2)
	assert(t, matches[0].Size, QtyLots(30_000_000))
	assert(t, matches[0].Price, PriceTicks(10_000_000_000))
	assert(t, matches[1].Size, QtyLots(16_000_000))
	assert(t, matches[1].Price, PriceTicks(12_000_000_000))
	assert(t, order.FilledSize, QtyLots(49_200_000))
	assert(t, order.Size, QtyLots(800_000))
	assert(t, order.Status, OrderStatusExpired)
	assert(t, order.TerminationReason, TerminationReasonLotSizeRemainder)
	assert(t, ob.AskTotalVolume(), QtyLots(184_000_000))
}

func TestFixedPointResidualDoesNotEmitZeroSizedTrade(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{KeepTrades: false})
	_, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:           1,
		UserID:       1,
		Size:         30_000_000,
		Bid:          false,
		Timestamp:    1,
		Type:         OrderTypeLimit,
		QuantityUnit: QuantityUnitBase,
		TimeInForce:  TimeInForceGTC,
	})
	if err != nil {
		t.Fatal(err)
	}
	trades, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:           2,
		UserID:       2,
		Size:         30_000_000,
		Bid:          true,
		Timestamp:    2,
		Type:         OrderTypeLimit,
		QuantityUnit: QuantityUnitBase,
		TimeInForce:  TimeInForceIOC,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, trade := range trades {
		if trade.Size <= 0 {
			t.Fatalf("non-positive trade size: %+v", trade)
		}
	}
}

func TestMarketRulesRejectMisalignedPriceAndQuantity(t *testing.T) {
	ob := NewOrderbook()
	if err := ob.SetMarketRules(MarketRules{
		PriceTick:   1_000_000,
		BaseLotSize: 1_000_000,
		QuoteStep:   10_000,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ob.PlaceLimitOrder(10_000_100_000, NewOrderWithID(1, 1, 100_000_000, false, 1)); err == nil {
		t.Fatal("expected misaligned price rejection")
	}
	if _, err := ob.PlaceLimitOrder(10_000_000_000, NewOrderWithID(2, 1, 100_100_000, false, 2)); err == nil {
		t.Fatal("expected misaligned base quantity rejection")
	}
	if _, err := ob.PlaceMarketOrder(NewOrderWithSpec(OrderSpec{
		ID:           3,
		UserID:       1,
		Size:         10_001_000,
		Bid:          true,
		Timestamp:    3,
		QuantityUnit: QuantityUnitQuote,
	})); err == nil {
		t.Fatal("expected misaligned quote quantity rejection")
	}
}

func TestMarketTradeUsesOrderTimestamp(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 10_000, NewOrderWithID(1, 1, 4, false, 10))

	order := NewOrderWithID(2, 2, 4, true, 123)
	matches, err := ob.PlaceMarketOrder(order)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(matches), 1)
	assert(t, matches[0].Timestamp, int64(123))
}

func TestFIFOWithinPriceLevel(t *testing.T) {
	ob := NewOrderbook()
	askA := NewOrderWithID(1, 1, 2, false, 1)
	askB := NewOrderWithID(2, 2, 2, false, 2)
	placeLimit(t, ob, 10_000, askA)
	placeLimit(t, ob, 10_000, askB)

	bid := NewOrderWithID(3, 3, 3, true, 3)
	matches, err := ob.PlaceMarketOrder(bid)
	if err != nil {
		t.Fatal(err)
	}

	assert(t, len(matches), 2)
	assert(t, matches[0].AskOrder.ID, askA.ID)
	assert(t, matches[1].AskOrder.ID, askB.ID)
	assert(t, matches[0].AskOrder.Status, OrderStatusFilled)
	assert(t, matches[1].AskOrder.Status, OrderStatusPartiallyFilled)
	remaining, ok := ob.OpenOrder(askB.ID)
	if !ok {
		t.Fatal("partially filled maker disappeared")
	}
	assert(t, remaining.Size, 1.0)
}

func TestPlaceMarketOrderPartialFillExpiresResidual(t *testing.T) {
	ob := NewOrderbook()
	sellOrder := NewOrderWithID(1, 1, 1, false, 1)
	placeLimit(t, ob, 10_000, sellOrder)

	buyOrder := NewOrderWithID(2, 1, 2, true, 2)
	matches, err := ob.PlaceMarketOrder(buyOrder)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(matches), 1)
	assert(t, matches[0].Size, 1.0)
	assert(t, ob.AskTotalVolume(), 0.0)
	assert(t, buyOrder.OriginalSize, 2.0)
	assert(t, buyOrder.FilledSize, 1.0)
	assert(t, buyOrder.Size, 1.0)
	assert(t, buyOrder.Status, OrderStatusExpired)
	assert(t, buyOrder.TerminationReason, TerminationReasonDepthExhausted)
	assert(t, matches[0].AskOrder.FilledSize, 1.0)
}

func TestPlaceMarketOrderOnEmptyBookExpiresWithoutMutation(t *testing.T) {
	ob := NewOrderbook()
	buyOrder := NewOrderWithID(1, 1, 2, true, 1)

	matches, err := ob.PlaceMarketOrder(buyOrder)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, matches, []TradeEvent(nil))
	assert(t, buyOrder.OriginalSize, 2.0)
	assert(t, buyOrder.FilledSize, 0.0)
	assert(t, buyOrder.Size, 2.0)
	assert(t, buyOrder.Status, OrderStatusExpired)
	assert(t, buyOrder.TerminationReason, TerminationReasonDepthExhausted)
	assert(t, ob.ActiveOrderCount(), 0)
}

func TestMarketBuyStopsAtProtectionPrice(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 100, NewOrderWithID(1, 1, 5, false, 1))
	placeLimit(t, ob, 110, NewOrderWithID(2, 2, 5, false, 2))

	buyOrder := NewOrderWithSpec(OrderSpec{
		ID:              3,
		UserID:          3,
		Size:            10,
		Bid:             true,
		Timestamp:       3,
		ProtectionPrice: 105,
	})
	matches, err := ob.PlaceMarketOrder(buyOrder)
	if err != nil {
		t.Fatal(err)
	}

	assert(t, len(matches), 1)
	assert(t, matches[0].Price, 100.0)
	assert(t, matches[0].Size, 5.0)
	assert(t, buyOrder.FilledSize, 5.0)
	assert(t, buyOrder.Size, 5.0)
	assert(t, buyOrder.Status, OrderStatusExpired)
	assert(t, buyOrder.TerminationReason, TerminationReasonProtectionTriggered)
	assert(t, ob.AskTotalVolume(), 5.0)
}

func TestMarketSellStopsAtProtectionPrice(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 110, NewOrderWithID(1, 1, 4, true, 1))
	placeLimit(t, ob, 100, NewOrderWithID(2, 2, 4, true, 2))

	sellOrder := NewOrderWithSpec(OrderSpec{
		ID:              3,
		UserID:          3,
		Size:            8,
		Bid:             false,
		Timestamp:       3,
		ProtectionPrice: 105,
	})
	matches, err := ob.PlaceMarketOrder(sellOrder)
	if err != nil {
		t.Fatal(err)
	}

	assert(t, len(matches), 1)
	assert(t, matches[0].Price, 110.0)
	assert(t, matches[0].Size, 4.0)
	assert(t, sellOrder.FilledSize, 4.0)
	assert(t, sellOrder.Size, 4.0)
	assert(t, sellOrder.Status, OrderStatusExpired)
	assert(t, sellOrder.TerminationReason, TerminationReasonProtectionTriggered)
	assert(t, ob.BidTotalVolume(), 4.0)
}

func TestMarketOrderExpiresWhenFirstPriceExceedsProtection(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 110, NewOrderWithID(1, 1, 4, false, 1))

	buyOrder := NewOrderWithSpec(OrderSpec{
		ID:              2,
		UserID:          2,
		Size:            4,
		Bid:             true,
		Timestamp:       2,
		ProtectionPrice: 105,
	})
	matches, err := ob.PlaceMarketOrder(buyOrder)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, matches, []TradeEvent(nil))
	assert(t, buyOrder.FilledSize, 0.0)
	assert(t, buyOrder.Size, 4.0)
	assert(t, buyOrder.Status, OrderStatusExpired)
	assert(t, buyOrder.TerminationReason, TerminationReasonProtectionTriggered)
}

func TestCancelOrderAsk(t *testing.T) {
	ob := NewOrderbook()
	sellOrder := NewOrderWithID(1, 1, 4, false, 1)
	placeLimit(t, ob, 10_000, sellOrder)

	if err := ob.CancelOrder(sellOrder); err != nil {
		t.Fatal(err)
	}

	assert(t, ob.AskTotalVolume(), 0.0)
	assert(t, ob.ActiveOrderCount(), 0)
	assert(t, ob.AskLevelCount(), 0)
	assert(t, sellOrder.Status, OrderStatusCanceled)
}

func TestCancelOrderBidByID(t *testing.T) {
	ob := NewOrderbook()
	buyOrder := NewOrderWithID(1, 1, 4, true, 1)
	placeLimit(t, ob, 10_000, buyOrder)

	if err := ob.CancelOrderByID(1); err != nil {
		t.Fatal(err)
	}

	assert(t, ob.BidTotalVolume(), 0.0)
	assert(t, ob.ActiveOrderCount(), 0)
	assert(t, ob.BidLevelCount(), 0)
}

func TestDuplicateOrderIDRejected(t *testing.T) {
	ob := NewOrderbook()
	orderA := NewOrderWithID(1, 1, 1, true, 1)
	orderB := NewOrderWithID(1, 2, 1, false, 2)
	placeLimit(t, ob, 10_000, orderA)

	if _, err := ob.PlaceLimitOrder(9_000, orderB); err == nil {
		t.Fatal("expected duplicate order id error")
	}
	assert(t, ob.ActiveOrderCount(), 1)
}

func TestOrderbookRandomizedInvariants(t *testing.T) {
	ob := NewOrderbook()
	rng := rand.New(rand.NewSource(42))
	var nextID OrderID

	for step := 0; step < 10_000; step++ {
		switch rng.Intn(10) {
		case 0, 1, 2, 3, 4, 5:
			nextID++
			price := PriceTicks(9_000 + rng.Intn(2_001))
			size := QtyLots(1 + rng.Intn(20))
			order := NewOrderWithID(nextID, int64(rng.Intn(4)), size, rng.Intn(2) == 0, int64(step+1))
			if _, err := ob.PlaceLimitOrder(price, order); err != nil {
				t.Fatal(err)
			}
		case 6, 7:
			for _, orderIdx := range ob.orders {
				order := ob.orderAt(orderIdx)
				if err := ob.CancelOrder(order); err != nil {
					t.Fatal(err)
				}
				break
			}
		case 8:
			nextID++
			bid := rng.Intn(2) == 0
			size := QtyLots(1 + rng.Intn(10))
			order := NewOrderWithID(nextID, int64(rng.Intn(4)), size, bid, int64(step+1))
			_, _ = ob.PlaceMarketOrder(order)
		case 9:
			nextID++
			price := PriceTicks(9_000 + rng.Intn(2_001))
			size := QtyLots(1 + rng.Intn(20))
			order := NewOrderWithID(nextID, int64(rng.Intn(4)), size, rng.Intn(2) == 0, int64(step+1))
			if _, err := ob.PlaceLimitOrder(price, order); err != nil {
				t.Fatal(err)
			}
		}
		verifyOrderbookInvariants(t, ob)
	}
}

func TestMoveOrderByIDAtLosesPriorityAndMovesLevels(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 100, NewOrderWithID(1, 1, 5, false, 1))
	placeLimit(t, ob, 100, NewOrderWithID(2, 2, 7, false, 2))

	if _, err := ob.MoveOrderByIDAt(1, 100, 5, 10); err != nil {
		t.Fatal(err)
	}
	asks := ob.Asks()
	if len(asks) != 1 {
		t.Fatalf("same-price move levels=%d, want 1", len(asks))
	}
	assert(t, asks[0].Orders[0].ID, OrderID(2))
	assert(t, asks[0].Orders[1].ID, OrderID(1))
	assert(t, asks[0].TotalVolume, 12.0)

	if _, err := ob.MoveOrderByIDAt(2, 101, 7, 11); err != nil {
		t.Fatal(err)
	}
	asks = ob.Asks()
	if len(asks) != 2 {
		t.Fatalf("cross-price move levels=%d, want 2", len(asks))
	}
	assert(t, asks[0].Price, 100.0)
	assert(t, asks[0].TotalVolume, 5.0)
	assert(t, asks[1].Price, 101.0)
	assert(t, asks[1].TotalVolume, 7.0)
	assert(t, ob.AskTotalVolume(), 12.0)
	verifyOrderbookInvariants(t, ob)
}

func TestMoveOrderByIDAtRejectedInputLeavesOrderUntouched(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 100, NewOrderWithID(1, 1, 3, true, 10))

	if _, err := ob.MoveOrderByIDAt(1, 0, 2, 20); err == nil {
		t.Fatal("expected invalid price rejection")
	}
	if _, err := ob.MoveOrderByIDAt(1, 101, 0, 20); err == nil {
		t.Fatal("expected invalid size rejection")
	}

	order, ok := ob.OpenOrder(1)
	if !ok {
		t.Fatal("original order was removed after rejected move")
	}
	assert(t, order.Price, 100.0)
	assert(t, order.Size, 3.0)
	assert(t, order.Timestamp, int64(10))
	assert(t, ob.BidTotalVolume(), 3.0)
	verifyOrderbookInvariants(t, ob)
}

func TestMoveOrderByIDAtMatchesCancelReinsertEquivalentState(t *testing.T) {
	build := func() (*Orderbook, *EventQueue) {
		queue := NewEventQueue(16)
		book := NewOrderbookWithEventQueue("ETH-USDT", queue)
		placeLimit(t, book, 9_000, NewOrderWithID(1, 7, 3, true, 100))
		mustNextEvent(t, queue)
		mustNextEvent(t, queue)
		return book, queue
	}

	cancelReinsert, cancelQueue := build()
	if err := cancelReinsert.CancelOrderByIDAt(1, 200); err != nil {
		t.Fatal(err)
	}
	_, err := cancelReinsert.PlaceLimitOrderSpec(9_100, OrderSpec{
		ID:           1,
		UserID:       7,
		Size:         3,
		Bid:          true,
		Timestamp:    200,
		Type:         OrderTypeLimit,
		QuantityUnit: QuantityUnitBase,
		TimeInForce:  TimeInForceGTC,
	})
	if err != nil {
		t.Fatal(err)
	}

	nativeMove, moveQueue := build()
	if _, err := nativeMove.MoveOrderByIDAt(1, 9_100, 3, 200); err != nil {
		t.Fatal(err)
	}

	assert(t, nativeMove.Snapshot(), cancelReinsert.Snapshot())
	for i := 0; i < 3; i++ {
		assert(t, mustNextEvent(t, moveQueue), mustNextEvent(t, cancelQueue))
	}
	verifyOrderbookInvariants(t, nativeMove)
}

func TestMoveOrderByIDAtCrossingMatchesAndRestsResidual(t *testing.T) {
	ob := NewOrderbook()
	placeLimit(t, ob, 105, NewOrderWithID(1, 1, 3, false, 1))
	placeLimit(t, ob, 100, NewOrderWithID(2, 2, 4, true, 2))

	trades, err := ob.MoveOrderByIDAt(2, 105, 8, 20)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(trades), 1)
	assert(t, trades[0].Size, 3.0)
	assert(t, trades[0].Price, 105.0)
	assert(t, trades[0].BidOrder.ID, OrderID(2))
	assert(t, trades[0].AskOrder.ID, OrderID(1))

	moved, ok := ob.OpenOrder(2)
	if !ok {
		t.Fatal("moved order did not rest its residual")
	}
	assert(t, moved.Price, 105.0)
	assert(t, moved.Size, 5.0)
	assert(t, moved.OriginalSize, 8.0)
	assert(t, moved.FilledSize, 3.0)
	assert(t, moved.Status, OrderStatusPartiallyFilled)
	assert(t, ob.ActiveOrderCount(), 1)
	assert(t, ob.BidTotalVolume(), 5.0)
	assert(t, ob.AskTotalVolume(), 0.0)
	verifyOrderbookInvariants(t, ob)
}

func TestMoveOrderByIDAtSteadyStateDoesNotAllocate(t *testing.T) {
	for _, test := range []struct {
		name  string
		price func(int) PriceTicks
	}{
		{name: "different-price", price: func(i int) PriceTicks { return PriceTicks(9_000 + i%2) }},
		{name: "same-price", price: func(int) PriceTicks { return 9_000 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			ob := NewOrderbookWithOptions(OrderbookOptions{PriceNodePoolCapacity: 8})
			placeLimit(t, ob, 9_000, NewOrderWithID(1, 1, 3, true, 1))
			for i := 0; i < 10; i++ {
				if _, err := ob.MoveOrderByIDAt(1, test.price(i), 3, int64(i+2)); err != nil {
					t.Fatal(err)
				}
			}

			iteration := 0
			allocs := testing.AllocsPerRun(1_000, func() {
				if _, err := ob.MoveOrderByIDAt(1, test.price(iteration), 3, 20); err != nil {
					panic(err)
				}
				iteration++
			})
			if allocs != 0 {
				t.Fatalf("steady-state move allocations = %v, want 0", allocs)
			}
		})
	}
}

func TestLimitArenaIsReusable(t *testing.T) {
	ob := NewOrderbookWithOptions(OrderbookOptions{LimitPoolCapacity: 2})
	for price := PriceTicks(100); price < 103; price++ {
		placeLimit(t, ob, price, NewOrderWithID(OrderID(price+1), 1, 1, true, int64(price)))
	}
	for id := OrderID(101); id <= 103; id++ {
		if err := ob.CancelOrderByID(id); err != nil {
			t.Fatal(err)
		}
	}
	allocatedAfterCancel := ob.limits.allocated
	assert(t, ob.bids.levelCount(), 0)

	for price := PriceTicks(200); price < 203; price++ {
		placeLimit(t, ob, price, NewOrderWithID(OrderID(price+1), 1, 1, true, int64(price)))
	}
	assert(t, ob.limits.allocated, allocatedAfterCancel)
	assert(t, ob.bids.levelCount(), 3)
	verifyOrderbookInvariants(t, ob)
}

func verifyOrderbookInvariants(t *testing.T, ob *Orderbook) {
	t.Helper()

	askVolume, askCount, askOrders := verifyPriceTree(t, ob, &ob.asks)
	bidVolume, bidCount, bidOrders := verifyPriceTree(t, ob, &ob.bids)

	if askVolume != ob.askVolume {
		t.Fatalf("ask volume invariant: tree=%v cached=%v", askVolume, ob.askVolume)
	}
	if bidVolume != ob.bidVolume {
		t.Fatalf("bid volume invariant: tree=%v cached=%v", bidVolume, ob.bidVolume)
	}
	if ob.asks.levelCount() != askCount || ob.bids.levelCount() != bidCount {
		t.Fatalf(
			"level count mismatch: ask=%d/%d bid=%d/%d",
			ob.asks.levelCount(),
			askCount,
			ob.bids.levelCount(),
			bidCount,
		)
	}

	activeOrders := 0
	for id, orderIdx := range ob.orders {
		activeOrders++
		order := ob.orderAt(orderIdx)
		if order == nil || order.limitIdx == invalidIdx || order.Size <= 0 {
			t.Fatalf("invalid active order %d: %+v", id, order)
		}
	}
	if activeOrders != askOrders+bidOrders {
		t.Fatalf("active order count mismatch")
	}

	bestAsk := ob.limits.slot(ob.asks.best())
	bestBid := ob.limits.slot(ob.bids.best())
	if bestAsk != nil && bestBid != nil && bestBid.Price >= bestAsk.Price {
		t.Fatalf("crossed book: bid=%v ask=%v", bestBid.Price, bestAsk.Price)
	}
}

func verifyPriceTree(t *testing.T, ob *Orderbook, tree *priceTree) (QtyLots, int, int) {
	t.Helper()

	var (
		previous PriceTicks
		volume   QtyLots
		count    int
		orders   int
		bestIdx  uint32 = invalidIdx
	)
	arena := ob.orderArena()
	tree.walkUntil(&ob.limits, func(limitIdx uint32, limit *Limit) bool {
		if bestIdx == invalidIdx {
			bestIdx = limitIdx
		}
		if count > 0 && !priceBefore(previous, limit.Price, tree.bid) {
			t.Fatalf(
				"price tree order invalid: previous=%v current=%v bid=%v",
				previous,
				limit.Price,
				tree.bid,
			)
		}
		if tree.find(limit.Price) != limitIdx {
			t.Fatalf("price tree lookup failed for %v", limit.Price)
		}
		previous = limit.Price
		count++
		volume += verifyLimit(t, arena, limitIdx, limit)
		for orderIdx := limit.headIdx; orderIdx != invalidIdx; {
			order := arena.slot(orderIdx)
			if order == nil {
				t.Fatalf("invalid order index %d", orderIdx)
			}
			orders++
			orderIdx = order.nextIdx
		}
		return true
	})
	if tree.best() != bestIdx {
		t.Fatalf("best price cache mismatch: got=%v want=%v", tree.best(), bestIdx)
	}

	var leafDepth int
	nodes := 0
	keys := verifyPriceNode(t, tree.root, tree.bid, true, 0, &leafDepth, &nodes)
	if keys != count {
		t.Fatalf("price node key count=%d traversal count=%d", keys, count)
	}
	if nodes == 0 && count != 0 {
		t.Fatal("non-empty traversal has no price nodes")
	}
	return volume, count, orders
}

func verifyPriceNode(
	t *testing.T,
	node *priceNode,
	bid bool,
	root bool,
	depth int,
	leafDepth *int,
	nodes *int,
) int {
	t.Helper()
	if node == nil {
		return 0
	}
	(*nodes)++
	if node.count > priceBTreeMaxKeys {
		t.Fatalf("price node count=%d exceeds max=%d", node.count, priceBTreeMaxKeys)
	}
	minCount := priceBTreeDegree - 1
	if root {
		minCount = 1
	}
	if node.count < minCount {
		t.Fatalf("price node count=%d below min=%d", node.count, minCount)
	}
	for i := 1; i < node.count; i++ {
		if !priceBefore(node.prices[i-1], node.prices[i], bid) {
			t.Fatalf("price node keys are not ordered: %v then %v", node.prices[i-1], node.prices[i])
		}
	}

	if node.leaf() {
		if *leafDepth == 0 {
			*leafDepth = depth
		} else if *leafDepth != depth {
			t.Fatalf("price tree leaves have different depths: %d and %d", *leafDepth, depth)
		}
		for i := 0; i <= node.count; i++ {
			if node.children[i] != nil {
				t.Fatal("leaf price node has a child")
			}
		}
		return node.count
	}

	keys := node.count
	for i := 0; i <= node.count; i++ {
		if node.children[i] == nil {
			t.Fatalf("internal price node missing child %d", i)
		}
		keys += verifyPriceNode(t, node.children[i], bid, false, depth+1, leafDepth, nodes)
	}
	return keys
}

func verifyLimit(t *testing.T, arena *orderArena, limitIdx uint32, limit *Limit) QtyLots {
	t.Helper()
	var volume QtyLots
	count := 0
	for orderIdx := limit.headIdx; orderIdx != invalidIdx; {
		order := arena.slot(orderIdx)
		if order == nil {
			t.Fatalf("limit %d has invalid order index %d", limitIdx, orderIdx)
		}
		if order.limitIdx != limitIdx {
			t.Fatalf("order %d points to wrong limit", order.ID)
		}
		if order.Size <= 0 {
			t.Fatalf("resting order %d has size %v", order.ID, order.Size)
		}
		volume += order.Size
		count++
		orderIdx = order.nextIdx
	}
	if count != limit.size || limit.size == 0 {
		t.Fatalf("limit count invariant: linked=%d size=%d", count, limit.size)
	}
	if volume != limit.TotalVolume {
		t.Fatalf("limit volume invariant: orders=%v cached=%v", volume, limit.TotalVolume)
	}
	head := arena.slot(limit.headIdx)
	tail := arena.slot(limit.tailIdx)
	if head == nil || tail == nil || head.prevIdx != invalidIdx || tail.nextIdx != invalidIdx {
		t.Fatal("FIFO list boundary is invalid")
	}
	return volume
}

func TestMissingOrderIsClassifiedAsOrderNotFound(t *testing.T) {
	book := NewOrderbook()
	err := book.CancelOrderByIDAt(OrderID(404), 1)
	if !errors.Is(err, ErrOrderNotFound) {
		t.Fatalf("cancel missing order error=%v want errors.Is(ErrOrderNotFound)", err)
	}
}
