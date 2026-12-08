package engine

import (
	"errors"
	"testing"
)

func TestOrderbookPoolReusesTerminalIncomingOrders(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 2})
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      1,
		Bid:       false,
		Timestamp: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        2,
		UserID:    2,
		Size:      1,
		Bid:       true,
		Timestamp: 2,
	}); err != nil {
		t.Fatalf("fully filled orders were not returned to the pool: %v", err)
	}
	for id := OrderID(3); id <= 4; id++ {
		if _, err := book.PlaceLimitOrderSpec(PriceTicks(100+id), OrderSpec{
			ID:        id,
			UserID:    1,
			Size:      1,
			Bid:       false,
			Timestamp: int64(id),
		}); err != nil {
			t.Fatalf("terminal incoming order was not returned to the pool: %v", err)
		}
	}
}

func TestOrderbookPoolReleasesFilledMakers(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 2})
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      1,
		Bid:       false,
		Timestamp: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceMarketOrderSpec(OrderSpec{
		ID:        2,
		UserID:    2,
		Size:      1,
		Bid:       true,
		Timestamp: 2,
	}); err != nil {
		t.Fatal(err)
	}

	for id := OrderID(3); id <= 4; id++ {
		if _, err := book.PlaceLimitOrderSpec(PriceTicks(100+id), OrderSpec{
			ID:        id,
			UserID:    1,
			Size:      1,
			Bid:       true,
			Timestamp: int64(id),
		}); err != nil {
			t.Fatalf("filled maker slot was not released: %v", err)
		}
	}
}

func TestOrderbookPoolReleasesCanceledOrders(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 1})
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      1,
		Bid:       true,
		Timestamp: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := book.CancelOrderByIDAt(1, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        2,
		UserID:    1,
		Size:      1,
		Bid:       true,
		Timestamp: 3,
	}); err != nil {
		t.Fatalf("canceled order was not returned to the pool: %v", err)
	}
}

func TestOrderbookPoolExhaustionDoesNotMutateBook(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 1})
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      1,
		Bid:       true,
		Timestamp: 1,
	}); err != nil {
		t.Fatal(err)
	}

	_, err := book.PlaceLimitOrderSpec(101, OrderSpec{
		ID:        2,
		UserID:    1,
		Size:      1,
		Bid:       true,
		Timestamp: 2,
	})
	if !errors.Is(err, ErrOrderPoolExhausted) {
		t.Fatalf("error = %v, want %v", err, ErrOrderPoolExhausted)
	}
	if got := book.ActiveOrderCount(); got != 1 {
		t.Fatalf("active orders = %d, want 1", got)
	}
}

func TestOrderbookPoolBypassesTerminalOrders(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 1})
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      1,
		Bid:       true,
		Timestamp: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:          2,
		UserID:      1,
		Size:        1,
		Bid:         true,
		Timestamp:   2,
		TimeInForce: TimeInForceIOC,
	}); err != nil {
		t.Fatalf("terminal IOC order should bypass pool exhaustion: %v", err)
	}
	if _, err := book.PlaceMarketOrderSpec(OrderSpec{
		ID:        3,
		UserID:    1,
		Size:      1,
		Bid:       true,
		Timestamp: 3,
	}); err != nil {
		t.Fatalf("terminal market order should bypass pool exhaustion: %v", err)
	}
}

func TestOrderbookPoolReleasesFailedOrders(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 1})
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      -1,
		Bid:       false,
		Timestamp: 1,
	}); err == nil {
		t.Fatal("expected invalid order rejection")
	}
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        2,
		UserID:    1,
		Size:      1,
		Bid:       false,
		Timestamp: 2,
	}); err != nil {
		t.Fatalf("failed order was not returned to the pool: %v", err)
	}
}

func TestOrderbookPoolRestingRoundTripZeroAllocations(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 2})
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      1,
		Bid:       false,
		Timestamp: 1,
	}); err != nil {
		t.Fatal(err)
	}
	nextID := OrderID(1)
	allocs := testing.AllocsPerRun(10_000, func() {
		nextID++
		id := nextID
		if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
			ID:        id,
			UserID:    2,
			Size:      1,
			Bid:       false,
			Timestamp: int64(id),
		}); err != nil {
			panic(err)
		}
		if err := book.CancelOrderByIDAt(id, int64(nextID+1)); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("managed resting round-trip allocations = %v, want 0", allocs)
	}
}

func TestOrderbookIOCSweepNoTradesZeroAllocations(t *testing.T) {
	pool := NewOrderPool(8, 1)
	book := NewOrderbookWithOptions(OrderbookOptions{
		KeepTrades:              false,
		SingleWriter:            true,
		OrderPool:               pool,
		InitialOrderMapCapacity: 8,
		LimitPoolCapacity:       8,
		PriceNodePoolCapacity:   8,
	})
	if err := book.PlaceLimitOrderSpecNoTrades(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      10,
		Bid:       false,
		Timestamp: 1,
	}); err != nil {
		t.Fatal(err)
	}

	nextID := OrderID(1)
	allocs := testing.AllocsPerRun(5_000, func() {
		nextID++
		if err := book.PlaceLimitOrderSpecNoTrades(99, OrderSpec{
			ID:        nextID,
			UserID:    1,
			Size:      1,
			Bid:       false,
			Timestamp: int64(nextID),
		}); err != nil {
			panic(err)
		}
		nextID++
		if err := book.PlaceLimitOrderSpecNoTrades(100, OrderSpec{
			ID:          nextID,
			UserID:      2,
			Size:        1,
			Bid:         true,
			Timestamp:   int64(nextID),
			TimeInForce: TimeInForceIOC,
		}); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("IOC sweep NoTrades allocations = %v, want 0", allocs)
	}
}

func TestOrderbookSharedPoolAcrossBooksZeroAllocations(t *testing.T) {
	pool := NewOrderPool(8, 1)
	bookA := NewOrderbookWithOptions(OrderbookOptions{
		SingleWriter:            true,
		OrderPool:               pool,
		InitialOrderMapCapacity: 4,
		LimitPoolCapacity:       4,
		PriceNodePoolCapacity:   4,
	})
	bookB := NewOrderbookWithOptions(OrderbookOptions{
		SingleWriter:            true,
		OrderPool:               pool,
		InitialOrderMapCapacity: 4,
		LimitPoolCapacity:       4,
		PriceNodePoolCapacity:   4,
	})
	// Warm map/limit/node slots once before measuring steady-state allocs.
	for _, b := range []*Orderbook{bookA, bookB} {
		if err := b.PlaceLimitOrderSpecNoTrades(100, OrderSpec{ID: 1, UserID: 1, Size: 1, Bid: true, Timestamp: 1}); err != nil {
			t.Fatal(err)
		}
		if err := b.CancelOrderByIDAt(1, 2); err != nil {
			t.Fatal(err)
		}
	}

	nextID := OrderID(10)
	allocs := testing.AllocsPerRun(5_000, func() {
		nextID++
		idA := nextID
		if err := bookA.PlaceLimitOrderSpecNoTrades(100, OrderSpec{ID: idA, UserID: 1, Size: 1, Bid: true, Timestamp: int64(idA)}); err != nil {
			panic(err)
		}
		if err := bookA.MoveOrderByIDAtNoTrades(idA, 100, 2, int64(idA+1)); err != nil {
			panic(err)
		}
		if err := bookA.CancelOrderByIDAt(idA, int64(idA+2)); err != nil {
			panic(err)
		}

		nextID++
		idB := nextID
		if err := bookB.PlaceLimitOrderSpecNoTrades(200, OrderSpec{ID: idB, UserID: 2, Size: 1, Bid: false, Timestamp: int64(idB)}); err != nil {
			panic(err)
		}
		if err := bookB.MoveOrderByIDAtNoTrades(idB, 200, 2, int64(idB+1)); err != nil {
			panic(err)
		}
		if err := bookB.CancelOrderByIDAt(idB, int64(idB+2)); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("shared pool single-writer round-trip allocations = %v, want 0", allocs)
	}
}

func TestOrderbookPoolRestoreReleasesRestoredOrdersOnCancel(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 1})
	if err := book.Restore(BookSnapshot{
		Asks: []BookLevel{{
			Price:       100,
			TotalVolume: 1,
			Orders: []OrderSnapshot{{
				ID:           1,
				UserID:       1,
				Price:        100,
				Size:         1,
				OriginalSize: 1,
				Timestamp:    1,
				Type:         OrderTypeLimit,
				QuantityUnit: QuantityUnitBase,
				TimeInForce:  TimeInForceGTC,
				Bid:          false,
				Status:       OrderStatusOpen,
			}},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := book.CancelOrderByIDAt(1, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        2,
		UserID:    1,
		Size:      1,
		Bid:       true,
		Timestamp: 3,
	}); err != nil {
		t.Fatalf("restored order was not returned to the pool: %v", err)
	}
}

func TestOrderbookPoolRestoreFailureReturnsAcquiredOrders(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 1})
	err := book.Restore(BookSnapshot{
		Asks: []BookLevel{{
			Price:       100,
			TotalVolume: 1,
			Orders: []OrderSnapshot{{
				ID:           1,
				UserID:       1,
				Price:        100,
				Size:         1,
				OriginalSize: 1,
				Timestamp:    1,
				Type:         OrderTypeLimit,
				QuantityUnit: QuantityUnitBase,
				TimeInForce:  TimeInForceGTC,
				Bid:          false,
				Status:       OrderStatusOpen,
			}},
		}},
		Bids: []BookLevel{{
			Price:       99,
			TotalVolume: 1,
			Orders: []OrderSnapshot{{
				ID:           1,
				UserID:       2,
				Price:        99,
				Size:         1,
				OriginalSize: 1,
				Timestamp:    2,
				Type:         OrderTypeLimit,
				QuantityUnit: QuantityUnitBase,
				TimeInForce:  TimeInForceGTC,
				Bid:          true,
				Status:       OrderStatusOpen,
			}},
		}},
	})
	if err == nil {
		t.Fatal("expected duplicate order ID rejection")
	}
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        2,
		UserID:    1,
		Size:      1,
		Bid:       false,
		Timestamp: 3,
	}); err != nil {
		t.Fatalf("failed restore leaked an order pool slot: %v", err)
	}
}

func TestManagedPoolReleasesDoNotMutatePublishedEvents(t *testing.T) {
	queue := NewEventQueue(8)
	book := NewOrderbookWithOptions(OrderbookOptions{OrderPoolCapacity: 2})
	if err := book.SetEventQueue("ETH-USDT", queue); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    10,
		Size:      1,
		Bid:       false,
		Timestamp: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        2,
		UserID:    20,
		Size:      1,
		Bid:       true,
		Timestamp: 2,
	}); err != nil {
		t.Fatal(err)
	}

	var publishedTrade TradeEvent
	for i := 0; i < 5; i++ {
		event := mustNextEvent(t, queue)
		if event.Kind == EventKindTrade {
			publishedTrade = event.Trade
		}
	}
	if publishedTrade.AskOrder.ID != 1 || publishedTrade.BidOrder.ID != 2 {
		t.Fatalf("unexpected published trade: %+v", publishedTrade)
	}

	for id := OrderID(3); id <= 4; id++ {
		if _, err := book.PlaceLimitOrderSpec(PriceTicks(100+id), OrderSpec{
			ID:        id,
			UserID:    1,
			Size:      1,
			Bid:       false,
			Timestamp: int64(id),
		}); err != nil {
			t.Fatalf("terminal orders were not returned to the pool: %v", err)
		}
	}
	if publishedTrade.AskOrder.ID != 1 ||
		publishedTrade.AskOrder.Status != OrderStatusFilled ||
		publishedTrade.BidOrder.ID != 2 ||
		publishedTrade.BidOrder.Status != OrderStatusFilled {
		t.Fatalf("published trade changed after pool reuse: %+v", publishedTrade)
	}
}

func BenchmarkOrderbookMarketMatchRaw(b *testing.B) {
	benchmarkOrderbookMarketMatch(b, false)
}

func BenchmarkOrderbookMarketMatchPool(b *testing.B) {
	benchmarkOrderbookMarketMatch(b, true)
}

func BenchmarkOrderbookTerminalIncomingRaw(b *testing.B) {
	benchmarkOrderbookTerminalIncoming(b, false)
}

func BenchmarkOrderbookTerminalIncomingPool(b *testing.B) {
	benchmarkOrderbookTerminalIncoming(b, true)
}

func BenchmarkOrderbookRestingRoundTripRaw(b *testing.B) {
	benchmarkOrderbookRestingRoundTrip(b, false)
}

func BenchmarkOrderbookRestingRoundTripPool(b *testing.B) {
	benchmarkOrderbookRestingRoundTrip(b, true)
}

func benchmarkOrderbookMarketMatch(b *testing.B, pooled bool) {
	options := OrderbookOptions{KeepTrades: false}
	if pooled {
		options.OrderPoolCapacity = 2
	}
	book := NewOrderbookWithOptions(options)
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      QtyLots(b.N),
		Bid:       false,
		Timestamp: 1,
	}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		spec := OrderSpec{
			ID:        OrderID(i + 2),
			UserID:    2,
			Size:      1,
			Bid:       true,
			Timestamp: int64(i + 2),
		}
		var err error
		if pooled {
			_, err = book.PlaceMarketOrderSpec(spec)
		} else {
			_, err = book.PlaceMarketOrder(NewOrderWithSpec(spec))
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkOrderbookTerminalIncoming(b *testing.B, pooled bool) {
	options := OrderbookOptions{KeepTrades: false}
	if pooled {
		options.OrderPoolCapacity = 1
	}
	book := NewOrderbookWithOptions(options)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		spec := OrderSpec{
			ID:        OrderID(i + 1),
			UserID:    1,
			Size:      1,
			Bid:       true,
			Timestamp: int64(i + 1),
		}
		var err error
		if pooled {
			_, err = book.PlaceMarketOrderSpec(spec)
		} else {
			_, err = book.PlaceMarketOrder(NewOrderWithSpec(spec))
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkOrderbookRestingRoundTrip(b *testing.B, pooled bool) {
	options := OrderbookOptions{KeepTrades: false}
	if pooled {
		options.OrderPoolCapacity = 2
	}
	book := NewOrderbookWithOptions(options)
	if _, err := book.PlaceLimitOrderSpec(100, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      1,
		Bid:       false,
		Timestamp: 1,
	}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := OrderID(i + 2)
		spec := OrderSpec{
			ID:        id,
			UserID:    2,
			Size:      1,
			Bid:       false,
			Timestamp: int64(i + 2),
		}
		var err error
		if pooled {
			_, err = book.PlaceLimitOrderSpec(100, spec)
		} else {
			_, err = book.PlaceLimitOrder(100, NewOrderWithSpec(spec))
		}
		if err == nil {
			err = book.CancelOrderByIDAt(id, int64(i+2))
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}
