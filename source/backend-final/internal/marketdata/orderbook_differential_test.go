package marketdata

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

const (
	differentialMarket = "ETH-USDT"
	differentialSteps  = 2_000
)

type differentialStats struct {
	limits       int
	marketOrders int
	cancels      int
	trades       int
}

func TestAggregatorMatchesOrderbookDifferential(t *testing.T) {
	for _, seed := range []int64{7, 42, 20_261_203} {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			runOrderbookDifferential(t, seed)
		})
	}
}

func runOrderbookDifferential(t *testing.T, seed int64) {
	t.Helper()

	events := engine.NewEventQueue(256)
	book := engine.NewOrderbookWithEventQueue(differentialMarket, events)
	if err := book.SetMarketRules(engine.MarketRules{
		PriceTick:    1,
		BaseLotSize:  1,
		QuoteStep:    1,
		ScaleVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}
	aggregator := NewAggregator(Options{MaxCandles: 1_440})
	if err := aggregator.Seed(differentialMarket, book); err != nil {
		t.Fatal(err)
	}

	random := rand.New(rand.NewSource(seed))
	active := make([]engine.OrderID, 0, differentialSteps)
	stats := differentialStats{}
	lastSequence := uint64(0)
	expectedTicker := Ticker{}
	startedAt := int64(1_700_000_000_000)

	for step := 0; step < differentialSteps; step++ {
		nextID := engine.OrderID(step + 1)
		timestamp := startedAt + int64(step+1)*1_000
		userID := int64(random.Intn(10) + 1)

		switch operation := random.Intn(100); {
		case operation < 55:
			bid := random.Intn(2) == 0
			price := engine.PriceTicks(95 + random.Intn(11))
			size := engine.QtyLots(random.Intn(5) + 1)
			order := engine.NewOrderWithSpec(engine.OrderSpec{
				ID:           nextID,
				UserID:       userID,
				Size:         size,
				Bid:          bid,
				Timestamp:    timestamp,
				Type:         engine.OrderTypeLimit,
				QuantityUnit: engine.QuantityUnitBase,
				TimeInForce:  engine.TimeInForceGTC,
			})
			if _, err := book.PlaceLimitOrder(price, order); err != nil {
				t.Fatalf("step %d place limit: %v", step, err)
			}
			if _, open := book.OpenOrder(nextID); open {
				active = append(active, nextID)
			}
			stats.limits++

		case operation < 75:
			orderID, ok := takeOpenOrder(book, &active, random)
			if !ok {
				continue
			}
			if err := book.CancelOrderByIDAt(orderID, timestamp); err != nil {
				t.Fatalf("step %d cancel %d: %v", step, orderID, err)
			}
			stats.cancels++

		default:
			order := engine.NewOrderWithSpec(engine.OrderSpec{
				ID:           nextID,
				UserID:       userID,
				Size:         engine.QtyLots(random.Intn(5) + 1),
				Bid:          random.Intn(2) == 0,
				Timestamp:    timestamp,
				Type:         engine.OrderTypeMarket,
				QuantityUnit: engine.QuantityUnitBase,
				TimeInForce:  engine.TimeInForceIOC,
			})
			if _, err := book.PlaceMarketOrder(order); err != nil {
				t.Fatalf("step %d place market: %v", step, err)
			}
			stats.marketOrders++
		}

		var err error
		lastSequence, stats.trades, expectedTicker, err = applyQueuedEvents(
			events,
			aggregator,
			stats.trades,
			expectedTicker,
		)
		if err != nil {
			t.Fatalf("step %d apply events: %v", step, err)
		}
		assertAggregatorMatchesOrderbook(t, step, aggregator, book, lastSequence, expectedTicker)
	}

	if stats.limits == 0 || stats.marketOrders == 0 || stats.cancels == 0 || stats.trades == 0 {
		t.Fatalf("random workload did not cover all operations: %+v", stats)
	}
	t.Logf(
		"limits=%d market_orders=%d cancels=%d trades=%d events_through=%d",
		stats.limits,
		stats.marketOrders,
		stats.cancels,
		stats.trades,
		lastSequence,
	)
	final, ok := aggregator.Snapshot(differentialMarket, MaxDepth)
	if !ok {
		t.Fatal("final snapshot missing")
	}
	assertTickerMatchesTrades(t, differentialSteps, final.Ticker, book.TradesSnapshot())
}

func takeOpenOrder(
	book *engine.Orderbook,
	active *[]engine.OrderID,
	random *rand.Rand,
) (engine.OrderID, bool) {
	for len(*active) > 0 {
		index := random.Intn(len(*active))
		orderID := (*active)[index]
		last := len(*active) - 1
		(*active)[index] = (*active)[last]
		*active = (*active)[:last]
		if _, open := book.OpenOrder(orderID); open {
			return orderID, true
		}
	}
	return 0, false
}

func applyQueuedEvents(
	events *engine.EventQueue,
	aggregator *Aggregator,
	previousTrades int,
	expectedTicker Ticker,
) (uint64, int, Ticker, error) {
	lastSequence := uint64(0)
	trades := previousTrades
	for {
		event, ok := events.TryNext()
		if !ok {
			return lastSequence, trades, expectedTicker, nil
		}
		if event.Kind == engine.EventKindTrade {
			trades++
			applyTradeToTicker(&expectedTicker, event.Trade)
		}
		applied, err := aggregator.Apply(event)
		if err != nil {
			return lastSequence, trades, expectedTicker, err
		}
		if !applied {
			return lastSequence, trades, expectedTicker, fmt.Errorf(
				"event sequence %d was rejected",
				event.Sequence,
			)
		}
		lastSequence = event.Sequence
	}
}

func assertAggregatorMatchesOrderbook(
	t *testing.T,
	step int,
	aggregator *Aggregator,
	book *engine.Orderbook,
	lastSequence uint64,
	expectedTicker Ticker,
) {
	t.Helper()

	got, ok := aggregator.Snapshot(differentialMarket, MaxDepth)
	if !ok {
		t.Fatalf("step %d: market snapshot missing", step)
	}
	if got.Sequence != lastSequence {
		t.Fatalf("step %d: sequence=%d, want %d", step, got.Sequence, lastSequence)
	}

	bookSnapshot := book.Snapshot()
	wantBids := aggregateBookLevels(bookSnapshot.Bids, MaxDepth)
	wantAsks := aggregateBookLevels(bookSnapshot.Asks, MaxDepth)
	assertLevels(t, got.Bids, wantBids)
	assertLevels(t, got.Asks, wantAsks)

	wantBestBid := levelPrice(wantBids)
	wantBestAsk := levelPrice(wantAsks)
	if got.Ticker.BestBid != wantBestBid ||
		got.Ticker.BestAsk != wantBestAsk {
		t.Fatalf(
			"step %d: best bid/ask=%v/%v, want %v/%v",
			step,
			got.Ticker.BestBid,
			got.Ticker.BestAsk,
			wantBestBid,
			wantBestAsk,
		)
	}
	if !tickersEqual(got.Ticker, expectedTicker) {
		t.Fatalf("step %d: ticker=%+v, want=%+v", step, got.Ticker, expectedTicker)
	}
}

func aggregateBookLevels(levels []engine.BookLevel, limit int) []Level {
	if len(levels) > limit {
		levels = levels[:limit]
	}
	result := make([]Level, len(levels))
	for index, level := range levels {
		var quantity engine.QtyLots
		for _, order := range level.Orders {
			quantity += order.Size
		}
		result[index] = Level{Price: level.Price, Quantity: quantity}
	}
	return result
}

func levelPrice(levels []Level) engine.PriceTicks {
	if len(levels) == 0 {
		return 0
	}
	return levels[0].Price
}

func assertTickerMatchesTrades(t *testing.T, step int, got Ticker, trades []engine.TradeEvent) {
	t.Helper()

	var want Ticker
	for _, trade := range trades {
		applyTradeToTicker(&want, trade)
	}
	if !tickersEqual(got, want) {
		t.Fatalf("step %d: ticker=%+v, want=%+v", step, got, want)
	}
}

func applyTradeToTicker(ticker *Ticker, trade engine.TradeEvent) {
	if ticker.OpenPrice == 0 {
		ticker.OpenPrice = trade.Price
	}
	ticker.LastPrice = trade.Price
	if ticker.HighPrice == 0 || trade.Price > ticker.HighPrice {
		ticker.HighPrice = trade.Price
	}
	if ticker.LowPrice == 0 || trade.Price < ticker.LowPrice {
		ticker.LowPrice = trade.Price
	}
	ticker.BaseVolume += trade.Size
	ticker.QuoteVolume += trade.QuoteUnits
}

func tickersEqual(got, want Ticker) bool {
	return got.OpenPrice == want.OpenPrice &&
		got.LastPrice == want.LastPrice &&
		got.HighPrice == want.HighPrice &&
		got.LowPrice == want.LowPrice &&
		got.BaseVolume == want.BaseVolume &&
		got.QuoteVolume == want.QuoteVolume
}
