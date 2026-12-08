package marketdata

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestAggregatorBuildsDepthTickerAndCandle(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	aggregator := NewAggregator(Options{
		MaxCandles: 10,
		Now: func() time.Time {
			return now
		},
	})

	applyOrder(t, aggregator, 1, engine.OrderSnapshot{
		ID:        1,
		Bid:       true,
		Price:     100,
		Size:      2,
		Status:    engine.OrderStatusAccepted,
		Timestamp: now.UnixMilli(),
	})
	applyOrder(t, aggregator, 2, engine.OrderSnapshot{
		ID:        1,
		Bid:       true,
		Price:     100,
		Size:      2,
		Status:    engine.OrderStatusOpen,
		Timestamp: now.UnixMilli(),
	})
	applyOrder(t, aggregator, 3, engine.OrderSnapshot{
		ID:        2,
		Price:     101,
		Size:      1,
		Status:    engine.OrderStatusOpen,
		Timestamp: now.UnixMilli(),
	})

	snapshot, ok := aggregator.Snapshot("ETH-USDT", 10)
	if !ok {
		t.Fatal("market snapshot missing")
	}
	assertLevels(t, snapshot.Bids, []Level{{Price: 100, Quantity: 2}})
	assertLevels(t, snapshot.Asks, []Level{{Price: 101, Quantity: 1}})
	if snapshot.Ticker.BestBid != 100 || snapshot.Ticker.BestAsk != 101 {
		t.Fatalf("unexpected best prices: %+v", snapshot.Ticker)
	}

	applyTrade(t, aggregator, 4, 101, 4, now)
	applyOrder(t, aggregator, 5, engine.OrderSnapshot{
		ID:        2,
		Price:     101,
		Size:      6,
		Status:    engine.OrderStatusPartiallyFilled,
		Timestamp: now.UnixMilli(),
	})

	snapshot, _ = aggregator.Snapshot("ETH-USDT", 10)
	assertLevels(t, snapshot.Asks, []Level{{Price: 101, Quantity: 6}})
	if snapshot.Ticker.LastPrice != 101 {
		t.Fatalf("last price = %v, want 101", snapshot.Ticker.LastPrice)
	}
	if snapshot.Ticker.BaseVolume != 4 {
		t.Fatalf("base volume = %v, want 4", snapshot.Ticker.BaseVolume)
	}
	if snapshot.Ticker.QuoteVolume != 404 {
		t.Fatalf("quote volume = %v, want 404", snapshot.Ticker.QuoteVolume)
	}
	if snapshot.Ticker.HighPrice != 101 || snapshot.Ticker.LowPrice != 101 {
		t.Fatalf("unexpected high/low: %+v", snapshot.Ticker)
	}
	if len(snapshot.Candles) != 1 {
		t.Fatalf("candles = %d, want 1", len(snapshot.Candles))
	}
	if snapshot.Candles[0].Open != 101 || snapshot.Candles[0].Close != 101 {
		t.Fatalf("unexpected candle: %+v", snapshot.Candles[0])
	}
}

func TestAggregatorIgnoresStaleEventsAndRetainsBoundedCandles(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	aggregator := NewAggregator(Options{
		MaxCandles: 2,
		Now: func() time.Time {
			return now
		},
	})

	applyTrade(t, aggregator, 1, 100, 1, now)
	applyTrade(t, aggregator, 2, 101, 1, now.Add(time.Minute))
	applyTrade(t, aggregator, 3, 102, 1, now.Add(2*time.Minute))
	applied, err := aggregator.Apply(engine.Event{
		Market:   "ETH-USDT",
		Sequence: 2,
		Kind:     engine.EventKindTrade,
		Trade: engine.TradeEvent{
			Price:     999,
			Size:      1,
			Timestamp: now.UnixMilli(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if applied {
		t.Fatal("stale event was applied")
	}

	snapshot, _ := aggregator.Snapshot("ETH-USDT", 10)
	if snapshot.Sequence != 3 {
		t.Fatalf("sequence = %d, want 3", snapshot.Sequence)
	}
	if len(snapshot.Candles) != 2 {
		t.Fatalf("candles = %d, want 2", len(snapshot.Candles))
	}
	if snapshot.Candles[0].Open != 101 || snapshot.Candles[1].Open != 102 {
		t.Fatalf("unexpected retained candles: %+v", snapshot.Candles)
	}
}

func TestAggregatorPublishesDeltaAndSnapshotIsDetached(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	aggregator := NewAggregator(Options{
		Now: func() time.Time {
			return now
		},
	})
	applyOrder(t, aggregator, 1, engine.OrderSnapshot{
		ID:        1,
		Bid:       true,
		Price:     100,
		Size:      2,
		Status:    engine.OrderStatusOpen,
		Timestamp: now.UnixMilli(),
	})
	subscription, ok := aggregator.Subscribe("ETH-USDT", 2)
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer subscription.Close()

	applyTrade(t, aggregator, 2, 100, 5, now)
	select {
	case message := <-subscription.Messages():
		if message.Type != MessageTypeDelta {
			t.Fatalf("message type = %s", message.Type)
		}
		if message.Ticker == nil || message.Ticker.LastPrice != 100 {
			t.Fatalf("unexpected ticker message: %+v", message)
		}
		if message.Trade == nil || message.Trade.AggressorSide != SideBuy {
			t.Fatalf("unexpected trade message: %+v", message)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for delta")
	}

	first, _ := aggregator.Snapshot("ETH-USDT", 10)
	first.Bids[0].Quantity = 999
	second, _ := aggregator.Snapshot("ETH-USDT", 10)
	if second.Bids[0].Quantity != 2 {
		t.Fatalf("snapshot was not detached: %+v", second.Bids)
	}
}

func TestAggregatorDropsForSlowSubscriberWithoutBlocking(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	aggregator := NewAggregator(Options{
		Now: func() time.Time {
			return now
		},
	})
	if err := aggregator.Seed("ETH-USDT", engine.NewOrderbook()); err != nil {
		t.Fatal(err)
	}
	subscription, ok := aggregator.Subscribe("ETH-USDT", 1)
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer subscription.Close()

	for sequence := uint64(1); sequence <= 3; sequence++ {
		applyTrade(t, aggregator, sequence, engine.PriceTicks(100+sequence), 1, now)
	}
	if dropped := subscription.Dropped(); dropped == 0 {
		t.Fatal("slow subscriber did not drop any messages")
	}
	select {
	case message := <-subscription.Messages():
		if message.Sequence != 1 {
			t.Fatalf("first buffered sequence = %d, want 1", message.Sequence)
		}
	default:
		t.Fatal("subscription buffer is empty")
	}
}

func TestAggregatorSeedsRecoveredOrderbook(t *testing.T) {
	book := engine.NewOrderbook()
	bid := engine.NewOrderWithID(1, 10, 2, true, time.Now().UnixMilli())
	ask := engine.NewOrderWithID(2, 11, 3, false, time.Now().UnixMilli())
	if _, err := book.PlaceLimitOrder(100, bid); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceLimitOrder(101, ask); err != nil {
		t.Fatal(err)
	}

	aggregator := NewAggregator(Options{})
	if err := aggregator.Seed("ETH-USDT", book); err != nil {
		t.Fatal(err)
	}
	snapshot, ok := aggregator.Snapshot("ETH-USDT", 10)
	if !ok {
		t.Fatal("seeded snapshot missing")
	}
	assertLevels(t, snapshot.Bids, []Level{{Price: 100, Quantity: 2}})
	assertLevels(t, snapshot.Asks, []Level{{Price: 101, Quantity: 3}})
	if snapshot.Ticker.BestBid != 100 || snapshot.Ticker.BestAsk != 101 {
		t.Fatalf("unexpected seeded ticker: %+v", snapshot.Ticker)
	}
}

func TestAggregatorRecomputesBestPricesAfterTopLevelRemoval(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	aggregator := NewAggregator(Options{
		Now: func() time.Time {
			return now
		},
	})
	for sequence, order := range []engine.OrderSnapshot{
		{ID: 1, Bid: true, Price: 100, Size: 1, Status: engine.OrderStatusOpen},
		{ID: 2, Bid: true, Price: 101, Size: 1, Status: engine.OrderStatusOpen},
		{ID: 3, Price: 102, Size: 1, Status: engine.OrderStatusOpen},
		{ID: 4, Price: 103, Size: 1, Status: engine.OrderStatusOpen},
	} {
		order.Timestamp = now.UnixMilli()
		applyOrder(t, aggregator, uint64(sequence+1), order)
	}

	applyOrder(t, aggregator, 5, engine.OrderSnapshot{
		ID:        2,
		Bid:       true,
		Price:     101,
		Status:    engine.OrderStatusCanceled,
		Timestamp: now.UnixMilli(),
	})
	applyOrder(t, aggregator, 6, engine.OrderSnapshot{
		ID:        3,
		Price:     102,
		Status:    engine.OrderStatusFilled,
		Timestamp: now.UnixMilli(),
	})

	snapshot, _ := aggregator.Snapshot("ETH-USDT", 10)
	if snapshot.Ticker.BestBid != 100 || snapshot.Ticker.BestAsk != 103 {
		t.Fatalf("unexpected best prices after removal: %+v", snapshot.Ticker)
	}
}

func TestAggregatorUsesIndependentPerMarketLocks(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	aggregator := NewAggregator(Options{
		Now: func() time.Time {
			return now
		},
	})
	if err := aggregator.Seed("ETH-USDT", engine.NewOrderbook()); err != nil {
		t.Fatal(err)
	}
	if err := aggregator.Seed("BTC-USDT", engine.NewOrderbook()); err != nil {
		t.Fatal(err)
	}
	eth, ok := aggregator.market("ETH-USDT")
	if !ok {
		t.Fatal("ETH market missing")
	}

	eth.mu.Lock()
	updated := make(chan error, 1)
	go func() {
		_, err := aggregator.Apply(engine.Event{
			Market:   "BTC-USDT",
			Sequence: 1,
			Kind:     engine.EventKindTrade,
			Trade: engine.TradeEvent{
				Price:     100,
				Size:      1,
				Timestamp: now.UnixMilli(),
			},
		})
		updated <- err
	}()

	select {
	case err := <-updated:
		eth.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		eth.mu.Unlock()
		t.Fatal("BTC update was blocked by the ETH market lock")
	}
}

func BenchmarkAggregatorApplyTrade(b *testing.B) {
	now := time.UnixMilli(1_700_000_000_000)
	aggregator := NewAggregator(Options{
		MaxCandles: 120,
		Now: func() time.Time {
			return now
		},
	})
	event := engine.Event{
		Market: "ETH-USDT",
		Kind:   engine.EventKindTrade,
		Trade: engine.TradeEvent{
			Price:     100,
			Size:      1,
			Timestamp: now.UnixMilli(),
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		event.Sequence = uint64(i + 1)
		if _, err := aggregator.Apply(event); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAggregatorTradesBySize(b *testing.B) {
	for _, size := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("%d_events", size), func(b *testing.B) {
			now := time.UnixMilli(1_700_000_000_000)
			var total time.Duration

			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				aggregator := NewAggregator(Options{
					MaxCandles: 120,
					Now: func() time.Time {
						return now
					},
				})
				started := time.Now()
				for eventIndex := 0; eventIndex < size; eventIndex++ {
					_, err := aggregator.Apply(engine.Event{
						Market:   "ETH-USDT",
						Sequence: uint64(eventIndex + 1),
						Kind:     engine.EventKindTrade,
						Trade: engine.TradeEvent{
							Price:        engine.PriceTicks(100 + eventIndex%100),
							Size:         1,
							QuoteUnits:   engine.QuoteUnits(100 + eventIndex%100),
							AggressorBid: eventIndex%2 == 0,
							Timestamp:    now.Add(time.Duration(eventIndex%180) * time.Minute).UnixMilli(),
						},
					})
					if err != nil {
						b.Fatal(err)
					}
				}
				total += time.Since(started)
			}
			if total > 0 {
				b.ReportMetric(float64(size*b.N)/total.Seconds(), "events/s")
			}
		})
	}
}

func BenchmarkAggregatorDepthBySize(b *testing.B) {
	for _, size := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("%d_levels", size), func(b *testing.B) {
			now := time.UnixMilli(1_700_000_000_000)
			var total time.Duration

			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				aggregator := NewAggregator(Options{
					Now: func() time.Time {
						return now
					},
				})
				started := time.Now()
				for eventIndex := 0; eventIndex < size; eventIndex++ {
					bid := eventIndex%2 == 0
					_, err := aggregator.Apply(engine.Event{
						Market:   "ETH-USDT",
						Sequence: uint64(eventIndex + 1),
						Kind:     engine.EventKindOrderState,
						Order: engine.OrderStateEvent{
							Order: engine.OrderSnapshot{
								ID:        engine.OrderID(eventIndex + 1),
								Bid:       bid,
								Price:     engine.PriceTicks(1_000 + eventIndex),
								Size:      1,
								Status:    engine.OrderStatusOpen,
								Timestamp: now.UnixMilli(),
							},
							Timestamp: now.UnixMilli(),
						},
					})
					if err != nil {
						b.Fatal(err)
					}
				}
				snapshot, ok := aggregator.Snapshot("ETH-USDT", MaxDepth)
				if !ok || len(snapshot.Bids)+len(snapshot.Asks) != 2*MaxDepth {
					b.Fatalf("unexpected snapshot depth: ok=%v bids=%d asks=%d", ok, len(snapshot.Bids), len(snapshot.Asks))
				}
				total += time.Since(started)
			}
			if total > 0 {
				b.ReportMetric(float64(size*b.N)/total.Seconds(), "levels/s")
			}
		})
	}
}

func BenchmarkAggregatorSnapshotTopN(b *testing.B) {
	for _, size := range []int{1_000, 10_000, 100_000} {
		aggregator, legacyBids, legacyAsks := buildDepthBenchmarkData(size)

		b.Run(fmt.Sprintf("%d_levels/treap", size), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				snapshot, ok := aggregator.Snapshot("ETH-USDT", MaxDepth)
				if !ok || len(snapshot.Bids)+len(snapshot.Asks) != 2*MaxDepth {
					b.Fatal("unexpected snapshot")
				}
			}
		})
		b.Run(fmt.Sprintf("%d_levels/map_sort", size), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				legacySortedLevels(legacyBids, true, MaxDepth)
				legacySortedLevels(legacyAsks, false, MaxDepth)
			}
		})
	}
}

func buildDepthBenchmarkData(
	size int,
) (*Aggregator, map[engine.PriceTicks]engine.QtyLots, map[engine.PriceTicks]engine.QtyLots) {
	now := time.UnixMilli(1_700_000_000_000)
	aggregator := NewAggregator(Options{
		Now: func() time.Time {
			return now
		},
	})
	legacyBids := make(map[engine.PriceTicks]engine.QtyLots, size/2)
	legacyAsks := make(map[engine.PriceTicks]engine.QtyLots, size/2)
	for eventIndex := 0; eventIndex < size; eventIndex++ {
		bid := eventIndex%2 == 0
		price := engine.PriceTicks(1_000 + eventIndex)
		if bid {
			legacyBids[price] = 1
		} else {
			legacyAsks[price] = 1
		}
		_, err := aggregator.Apply(engine.Event{
			Market:   "ETH-USDT",
			Sequence: uint64(eventIndex + 1),
			Kind:     engine.EventKindOrderState,
			Order: engine.OrderStateEvent{
				Order: engine.OrderSnapshot{
					ID:        engine.OrderID(eventIndex + 1),
					Bid:       bid,
					Price:     price,
					Size:      1,
					Status:    engine.OrderStatusOpen,
					Timestamp: now.UnixMilli(),
				},
				Timestamp: now.UnixMilli(),
			},
		})
		if err != nil {
			panic(err)
		}
	}
	return aggregator, legacyBids, legacyAsks
}

func legacySortedLevels(
	levels map[engine.PriceTicks]engine.QtyLots,
	bid bool,
	limit int,
) []Level {
	result := make([]Level, 0, len(levels))
	for price, quantity := range levels {
		result = append(result, Level{Price: price, Quantity: quantity})
	}
	sort.Slice(result, func(i, j int) bool {
		if bid {
			return result[i].Price > result[j].Price
		}
		return result[i].Price < result[j].Price
	})
	if len(result) > limit {
		result = result[:limit]
	}
	return result
}

func applyOrder(t *testing.T, aggregator *Aggregator, sequence uint64, order engine.OrderSnapshot) {
	t.Helper()
	applied, err := aggregator.Apply(engine.Event{
		Market:       "ETH-USDT",
		Sequence:     sequence,
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
		Kind:         engine.EventKindOrderState,
		Order: engine.OrderStateEvent{
			Order:     order,
			Timestamp: order.Timestamp,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !applied {
		t.Fatalf("order event %d was not applied", sequence)
	}
}

func applyTrade(
	t *testing.T,
	aggregator *Aggregator,
	sequence uint64,
	price engine.PriceTicks,
	size engine.QtyLots,
	at time.Time,
) {
	t.Helper()
	applied, err := aggregator.Apply(engine.Event{
		Market:       "ETH-USDT",
		Sequence:     sequence,
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
		Kind:         engine.EventKindTrade,
		Trade: engine.TradeEvent{
			Price:        price,
			Size:         size,
			QuoteUnits:   engine.QuoteUnits(int64(price) * int64(size)),
			AggressorBid: true,
			Timestamp:    at.UnixMilli(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !applied {
		t.Fatalf("trade event %d was not applied", sequence)
	}
}

func assertLevels(t *testing.T, got, want []Level) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("levels = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i].Price != want[i].Price || got[i].Quantity != want[i].Quantity {
			t.Fatalf("level[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}
