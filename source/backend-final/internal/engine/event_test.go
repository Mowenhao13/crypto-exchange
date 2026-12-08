package engine

import (
	"context"
	"encoding/json"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestEventDTOTypesContainOnlyValues(t *testing.T) {
	assertValueOnlyType(t, reflect.TypeOf(Event{}), make(map[reflect.Type]bool))
	assertValueOnlyType(t, reflect.TypeOf(TradeEvent{}), make(map[reflect.Type]bool))
	assertValueOnlyType(t, reflect.TypeOf(OrderStateEvent{}), make(map[reflect.Type]bool))
}

func TestEventDTOValueSizeBudget(t *testing.T) {
	t.Logf(
		"Order=%d OrderSnapshot=%d Event=%d TradeEvent=%d OrderStateEvent=%d",
		unsafe.Sizeof(Order{}),
		unsafe.Sizeof(OrderSnapshot{}),
		unsafe.Sizeof(Event{}),
		unsafe.Sizeof(TradeEvent{}),
		unsafe.Sizeof(OrderStateEvent{}),
	)
	// The envelope carries both union members and explicit scale metadata by
	// value while preserving pointer-free asynchronous delivery.
	if size := unsafe.Sizeof(Event{}); size > 304 {
		t.Fatalf("event envelope is %d bytes, want at most 304", size)
	}
	if size := unsafe.Sizeof(TradeEvent{}); size > 184 {
		t.Fatalf("trade event is %d bytes, want at most 184", size)
	}
	if size := unsafe.Sizeof(OrderStateEvent{}); size > 72 {
		t.Fatalf("order state event is %d bytes, want at most 72", size)
	}
}

func TestEventQueueCarriesStructValues(t *testing.T) {
	queue := NewEventQueue(1)
	event := Event{
		Sequence: 1,
		Market:   "ETH-USDT",
		Kind:     EventKindOrderState,
		Order: OrderStateEvent{
			Order: OrderSnapshot{ID: 7, Status: OrderStatusAccepted},
		},
	}

	queue.Publish(event)
	received := mustNextEvent(t, queue)
	assert(t, received.Sequence, event.Sequence)
	assert(t, received.Order.Order.ID, OrderID(7))
}

func TestEventQueueTryPublishReportsFull(t *testing.T) {
	queue := NewEventQueue(1)
	first := Event{Sequence: 1}
	second := Event{Sequence: 2}

	if !queue.TryPublish(first) {
		t.Fatal("first event was rejected")
	}
	if queue.TryPublish(second) {
		t.Fatal("full queue accepted an event")
	}
	if got := mustNextEvent(t, queue); got.Sequence != first.Sequence {
		t.Fatalf("first event sequence = %d, want %d", got.Sequence, first.Sequence)
	}
	if !queue.TryPublish(second) {
		t.Fatal("queue rejected an event after space became available")
	}
}

func TestEventQueueNextHonorsCanceledContext(t *testing.T) {
	queue := NewEventQueue(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, ok := queue.Next(ctx); ok {
		t.Fatal("canceled context returned an event")
	}
}

func TestTradeEventKeepsLegacyJSONFields(t *testing.T) {
	data, err := json.Marshal(TradeEvent{
		Size:         2,
		Price:        10_000,
		AggressorBid: true,
		Timestamp:    123,
	})
	if err != nil {
		t.Fatal(err)
	}

	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatal(err)
	}
	assert(t, payload["Bid"], true)
	assert(t, payload["Size"], 2.0)
	assert(t, payload["Price"], 10_000.0)
	assert(t, payload["Timestamp"], 123.0)
}

func TestOrderbookEmitsOrderedTradeAndStateEvents(t *testing.T) {
	queue := NewEventQueue(16)
	ob := NewOrderbookWithEventQueue("ETH-USDT", queue)

	ask := NewOrderWithID(1, 10, 10, false, 100)
	placeLimit(t, ob, 10_000, ask)
	accepted := mustNextEvent(t, queue)
	opened := mustNextEvent(t, queue)

	assert(t, accepted.Sequence, uint64(1))
	assert(t, accepted.Kind, EventKindOrderState)
	assert(t, accepted.Order.Order.Status, OrderStatusAccepted)
	assert(t, opened.Sequence, uint64(2))
	assert(t, opened.Order.Order.Status, OrderStatusOpen)

	bid := NewOrderWithID(2, 20, 4, true, 200)
	trades, err := ob.PlaceMarketOrder(bid)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(trades), 1)

	bidAccepted := mustNextEvent(t, queue)
	trade := mustNextEvent(t, queue)
	makerState := mustNextEvent(t, queue)
	bidFinal := mustNextEvent(t, queue)

	assert(t, bidAccepted.Sequence, uint64(3))
	assert(t, bidAccepted.Order.Order.Status, OrderStatusAccepted)
	assert(t, trade.Sequence, uint64(4))
	assert(t, trade.Kind, EventKindTrade)
	assert(t, trade.Trade.AskOrder.ID, ask.ID)
	assert(t, trade.Trade.BidOrder.ID, bid.ID)
	assert(t, trade.Trade.Size, 4.0)
	assert(t, trade.Trade.Price, 10_000.0)
	assert(t, trade.Trade.AggressorBid, true)
	assert(t, makerState.Sequence, uint64(5))
	assert(t, makerState.Order.Order.Status, OrderStatusPartiallyFilled)
	assert(t, makerState.Order.Order.Size, 6.0)
	assert(t, bidFinal.Sequence, uint64(6))
	assert(t, bidFinal.Order.Order.Status, OrderStatusFilled)
	assert(t, bidFinal.Order.Order.Size, 0.0)
}

func TestCancelOrderEmitsCanceledState(t *testing.T) {
	queue := NewEventQueue(4)
	ob := NewOrderbookWithEventQueue("ETH-USDT", queue)

	order := NewOrderWithID(1, 10, 5, true, 100)
	placeLimit(t, ob, 9_000, order)
	mustNextEvent(t, queue)
	mustNextEvent(t, queue)

	if err := ob.CancelOrderByID(order.ID); err != nil {
		t.Fatal(err)
	}
	event := mustNextEvent(t, queue)
	assert(t, event.Kind, EventKindOrderState)
	assert(t, event.Order.Order.ID, order.ID)
	assert(t, event.Order.Order.Price, 9_000.0)
	assert(t, event.Order.Order.Status, OrderStatusCanceled)
}

func TestMarketOrderEmitsExpiredFinalState(t *testing.T) {
	queue := NewEventQueue(8)
	ob := NewOrderbookWithEventQueue("ETH-USDT", queue)

	placeLimit(t, ob, 10_000, NewOrderWithID(1, 10, 1, false, 100))
	mustNextEvent(t, queue)
	mustNextEvent(t, queue)

	market := NewOrderWithID(2, 20, 3, true, 200)
	_, err := ob.PlaceMarketOrder(market)
	if err != nil {
		t.Fatal(err)
	}

	var final OrderStateEvent
	for i := 0; i < 4; i++ {
		event := mustNextEvent(t, queue)
		if event.Kind == EventKindOrderState && event.Order.Order.ID == market.ID && event.Order.Order.Status == OrderStatusExpired {
			final = event.Order
		}
	}

	assert(t, final.Order.Status, OrderStatusExpired)
	assert(t, final.Order.OriginalSize, 3.0)
	assert(t, final.Order.FilledSize, 1.0)
	assert(t, final.Order.Size, 2.0)
	assert(t, final.Order.TerminationReason, TerminationReasonDepthExhausted)
	assert(t, final.Timestamp, int64(200))
}

func TestPublishedEventsSurviveOrderPoolReuse(t *testing.T) {
	queue := NewEventQueue(16)
	ob := NewOrderbookWithEventQueue("ETH-USDT", queue)
	pool := NewOrderPool(2, 1)

	maker := pool.Acquire(0, 1, 10, 5, false, 100)
	taker := pool.Acquire(0, 2, 20, 5, true, 200)
	if maker == nil || taker == nil {
		t.Fatal("expected pooled orders")
	}

	placeLimit(t, ob, 10_000, maker)
	mustNextEvent(t, queue)
	mustNextEvent(t, queue)

	trades, err := ob.PlaceMarketOrder(taker)
	if err != nil {
		t.Fatal(err)
	}
	assert(t, len(trades), 1)
	trade := trades[0]

	var publishedTrade Event
	for i := 0; i < 4; i++ {
		event := mustNextEvent(t, queue)
		if event.Kind == EventKindTrade {
			publishedTrade = event
		}
	}
	if publishedTrade.Kind != EventKindTrade {
		t.Fatal("expected a published trade event")
	}
	assert(t, publishedTrade.Trade, trade)

	if !pool.Release(maker) || !pool.Release(taker) {
		t.Fatal("expected orders to return to the pool")
	}
	reused := pool.Acquire(0, 3, 99, 777, true, 300)
	reused.Size = 1_000
	reused.Status = OrderStatusCanceled

	assert(t, publishedTrade.Trade.AskOrder.ID, OrderID(1))
	assert(t, publishedTrade.Trade.AskOrder.UserID, int64(10))
	assert(t, publishedTrade.Trade.AskOrder.Size, 0.0)
	assert(t, publishedTrade.Trade.AskOrder.Price, 10_000.0)
	assert(t, publishedTrade.Trade.BidOrder.ID, OrderID(2))
	assert(t, publishedTrade.Trade.BidOrder.Size, 0.0)
	assert(t, publishedTrade.Trade.Size, 5.0)
}

func TestOrderbookPoolConcurrentEventIsolation(t *testing.T) {
	const (
		workers    = 32
		iterations = 500
	)

	queue := NewEventQueue(2_048)
	ob := NewOrderbookWithEventQueue("ETH-USDT", queue)
	pool := NewOrderPool(workers, workers)

	var consumed uint64
	var invalid uint64
	consumerCtx, stopConsumer := context.WithCancel(context.Background())
	var consumer sync.WaitGroup
	consumer.Add(1)
	go func() {
		defer consumer.Done()
		for {
			event, ok := queue.Next(consumerCtx)
			if !ok {
				return
			}
			atomic.AddUint64(&consumed, 1)
			if event.Sequence == 0 || event.Market != "ETH-USDT" {
				atomic.AddUint64(&invalid, 1)
			}
		}
	}()

	var producers sync.WaitGroup
	producers.Add(workers)
	for worker := 0; worker < workers; worker++ {
		worker := worker
		go func() {
			defer producers.Done()
			for i := 0; i < iterations; i++ {
				id := OrderID(worker*iterations + i + 1)
				price := PriceTicks(100_000 + worker*1_000 + i)
				order := pool.Acquire(worker, id, 1, 1, true, int64(id))
				if order == nil {
					t.Errorf("worker %d exhausted its pool shard", worker)
					return
				}
				if _, err := ob.PlaceLimitOrder(price, order); err != nil {
					t.Errorf("worker %d place order: %v", worker, err)
					return
				}
				if err := ob.CancelOrderByID(id); err != nil {
					t.Errorf("worker %d cancel order: %v", worker, err)
					return
				}
				if !pool.Release(order) {
					t.Errorf("worker %d failed to release order", worker)
					return
				}
			}
		}()
	}

	producers.Wait()
	stopConsumer()
	consumer.Wait()
	for {
		event, ok := queue.TryNext()
		if !ok {
			break
		}
		atomic.AddUint64(&consumed, 1)
		if event.Sequence == 0 || event.Market != "ETH-USDT" {
			atomic.AddUint64(&invalid, 1)
		}
	}

	assert(t, consumed, uint64(workers*iterations*3))
	assert(t, invalid, uint64(0))
}

func BenchmarkOrderbookEventQueuePool(b *testing.B) {
	queue := NewEventQueue(8_192)
	ob := NewOrderbookWithEventQueue("ETH-USDT", queue)
	pool := NewOrderPool(1, 1)

	consumerCtx, stopConsumer := context.WithCancel(context.Background())
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		for {
			if _, ok := queue.Next(consumerCtx); !ok {
				return
			}
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := OrderID(i + 1)
		order := pool.Acquire(0, id, 1, 1, true, int64(id))
		if order == nil {
			b.Fatal("pool exhausted")
		}
		if _, err := ob.PlaceLimitOrder(PriceTicks(100_000+i), order); err != nil {
			b.Fatal(err)
		}
		if err := ob.CancelOrderByID(id); err != nil {
			b.Fatal(err)
		}
		if !pool.Release(order) {
			b.Fatal("failed to release order")
		}
	}
	b.StopTimer()
	stopConsumer()
	<-drained
}

func mustNextEvent(t *testing.T, queue *EventQueue) Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	event, ok := queue.Next(ctx)
	if !ok {
		t.Fatal("event queue returned no event")
	}
	return event
}

func assertValueOnlyType(t *testing.T, typ reflect.Type, seen map[reflect.Type]bool) {
	t.Helper()
	if seen[typ] {
		return
	}
	seen[typ] = true

	switch typ.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan, reflect.UnsafePointer:
		t.Fatalf("event DTO type %s contains non-value field kind %s", typ, typ.Kind())
	case reflect.Array:
		assertValueOnlyType(t, typ.Elem(), seen)
	case reflect.Struct:
		for i := 0; i < typ.NumField(); i++ {
			assertValueOnlyType(t, typ.Field(i).Type, seen)
		}
	}
}
