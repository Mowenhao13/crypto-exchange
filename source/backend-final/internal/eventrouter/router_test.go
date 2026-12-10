package eventrouter

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventstream"
)

func TestRouterFansOutSameTradeEventWithAssignedID(t *testing.T) {
	upstream := eventstream.New[engine.Event](8)
	marketData := eventstream.New[engine.Event](8)
	outbox := eventstream.New[engine.Event](8)
	privateData := eventstream.New[engine.Event](8)
	orderIDs := newTestOrderIDs(t)
	router, err := New("ETH", upstream, marketData, outbox, privateData, orderIDs, Options{})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wait sync.WaitGroup
	wait.Add(1)
	go func() {
		defer wait.Done()
		router.Run(ctx)
	}()

	event := engine.Event{
		Market:   "ETH",
		Sequence: 1,
		Kind:     engine.EventKindTrade,
		Trade: engine.TradeEvent{
			Price:     100,
			Size:      1,
			Timestamp: time.Now().UnixMilli(),
		},
	}
	if !upstream.PublishContext(ctx, event) {
		t.Fatal("publish upstream failed")
	}
	marketEvent := nextEvent(t, marketData, ctx)
	outboxEvent := nextEvent(t, outbox, ctx)
	privateEvent := nextEvent(t, privateData, ctx)
	if marketEvent.Trade.TradeID == 0 {
		t.Fatal("market-data trade ID was not assigned")
	}
	if marketEvent.Trade.TradeID != outboxEvent.Trade.TradeID ||
		marketEvent.Trade.TradeID != privateEvent.Trade.TradeID {
		t.Fatalf(
			"trade IDs diverged: market=%d outbox=%d private=%d",
			marketEvent.Trade.TradeID,
			outboxEvent.Trade.TradeID,
			privateEvent.Trade.TradeID,
		)
	}
	if marketEvent.Sequence != event.Sequence ||
		outboxEvent.Sequence != event.Sequence ||
		privateEvent.Sequence != event.Sequence {
		t.Fatalf(
			"sequence diverged: market=%d outbox=%d private=%d",
			marketEvent.Sequence,
			outboxEvent.Sequence,
			privateEvent.Sequence,
		)
	}

	preset := event
	preset.Sequence = 2
	preset.Trade.TradeID = 99
	if !upstream.PublishContext(ctx, preset) {
		t.Fatal("publish preset trade ID failed")
	}
	marketEvent = nextEvent(t, marketData, ctx)
	outboxEvent = nextEvent(t, outbox, ctx)
	privateEvent = nextEvent(t, privateData, ctx)
	if marketEvent.Trade.TradeID != 99 ||
		outboxEvent.Trade.TradeID != 99 ||
		privateEvent.Trade.TradeID != 99 {
		t.Fatalf(
			"preset trade ID was overwritten: market=%d outbox=%d private=%d",
			marketEvent.Trade.TradeID,
			outboxEvent.Trade.TradeID,
			privateEvent.Trade.TradeID,
		)
	}
	cancel()
	wait.Wait()
}

func TestRouterPreservesOrderAcrossBothDownstreams(t *testing.T) {
	const eventCount = 2_000

	upstream := eventstream.New[engine.Event](64)
	marketData := eventstream.New[engine.Event](64)
	outbox := eventstream.New[engine.Event](64)
	privateData := eventstream.New[engine.Event](64)
	router, err := New(
		"ETH",
		upstream,
		marketData,
		outbox,
		privateData,
		newTestOrderIDs(t),
		Options{},
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var routerWait sync.WaitGroup
	routerWait.Add(1)
	go func() {
		defer routerWait.Done()
		router.Run(ctx)
	}()

	marketSequences := make([]uint64, eventCount)
	outboxSequences := make([]uint64, eventCount)
	privateSequences := make([]uint64, eventCount)
	var consumers sync.WaitGroup
	consumers.Add(3)
	go consumeSequences(ctx, marketData, marketSequences, &consumers)
	go consumeSequences(ctx, outbox, outboxSequences, &consumers)
	go consumeSequences(ctx, privateData, privateSequences, &consumers)

	for sequence := uint64(1); sequence <= eventCount; sequence++ {
		if !upstream.PublishContext(ctx, engine.Event{
			Market:   "ETH",
			Sequence: sequence,
			Kind:     engine.EventKindOrderState,
		}) {
			t.Fatal("upstream publish canceled")
		}
	}
	consumers.Wait()
	cancel()
	routerWait.Wait()

	for index := range marketSequences {
		if marketSequences[index] != uint64(index+1) ||
			outboxSequences[index] != marketSequences[index] ||
			privateSequences[index] != marketSequences[index] {
			t.Fatalf(
				"event[%d] market=%d outbox=%d private=%d",
				index,
				marketSequences[index],
				outboxSequences[index],
				privateSequences[index],
			)
		}
	}
}

func TestRouterCancellationUnblocksFullDownstream(t *testing.T) {
	upstream := eventstream.New[engine.Event](8)
	marketData := eventstream.New[engine.Event](1)
	outbox := eventstream.New[engine.Event](1)
	privateData := eventstream.New[engine.Event](1)
	router, err := New(
		"ETH",
		upstream,
		marketData,
		outbox,
		privateData,
		newTestOrderIDs(t),
		Options{},
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		router.Run(ctx)
	}()

	for sequence := uint64(1); sequence <= 2; sequence++ {
		if !upstream.PublishContext(ctx, engine.Event{
			Market:   "ETH",
			Sequence: sequence,
			Kind:     engine.EventKindOrderState,
		}) {
			t.Fatal("upstream publish failed")
		}
	}
	waitFor(t, func() bool {
		return upstream.Len() == 0
	})
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("router did not unblock after cancellation")
	}
}

func TestRouterRejectsInvalidDependencies(t *testing.T) {
	if _, err := New("", nil, nil, nil, nil, nil, Options{}); !errors.Is(err, ErrInvalidRouter) {
		t.Fatalf("error = %v, want ErrInvalidRouter", err)
	}
}

func TestShardRouterAllowsDisabledPrivateFanout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	upstream := eventstream.New[engine.Event](4)
	marketData := eventstream.New[engine.Event](4)
	outboxStore := eventstream.New[engine.Event](4)
	router, err := NewShard("shard-0", upstream, marketData, outboxStore, nil, newTestOrderIDs(t), Options{})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		router.Run(ctx)
	}()
	event := engine.Event{Sequence: 1, Market: "AAPL-USDT", Kind: engine.EventKindOrderState}
	if !upstream.PublishContext(ctx, event) {
		t.Fatal("publish upstream")
	}
	if got, ok := marketData.Next(ctx); !ok || got.Sequence != event.Sequence {
		t.Fatalf("market data event=%+v ok=%v", got, ok)
	}
	if got, ok := outboxStore.Next(ctx); !ok || got.Sequence != event.Sequence {
		t.Fatalf("outbox event=%+v ok=%v", got, ok)
	}
	cancel()
	<-done
}

func newTestOrderIDs(t testing.TB) *engine.OrderIDSequencer {
	t.Helper()
	now := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	orderIDs, err := engine.NewOrderIDSequencerWithConfig(engine.OrderIDSequencerConfig{
		NodeID: 3,
		Now: func() time.Time {
			return now
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return orderIDs
}

func nextEvent(
	t *testing.T,
	queue *eventstream.Queue[engine.Event],
	ctx context.Context,
) engine.Event {
	t.Helper()
	event, ok := queue.Next(ctx)
	if !ok {
		t.Fatal("queue returned no event")
	}
	return event
}

func TestShardRouterFansOutMultipleMarketEvents(t *testing.T) {
	upstream := eventstream.NewMPSC[engine.Event](16)
	marketDataQueue := eventstream.New[engine.Event](4)
	outboxQueue := eventstream.New[engine.Event](4)
	privateDataQueue := eventstream.New[engine.Event](4)
	router, err := NewShard(
		"shard-00",
		upstream,
		marketDataQueue,
		outboxQueue,
		privateDataQueue,
		newTestOrderIDs(t),
		Options{},
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go router.Run(ctx)

	trade := engine.Event{
		Market: "AAPL-USDT",
		Kind:   engine.EventKindTrade,
		Trade: engine.TradeEvent{
			BidOrder: engine.OrderSnapshot{ID: 1, UserID: 7},
			AskOrder: engine.OrderSnapshot{ID: 2, UserID: 8},
			Size:     1,
			Price:    1,
		},
	}
	if !upstream.PublishContext(ctx, trade) {
		t.Fatal("publish upstream")
	}
	for name, queue := range map[string]*eventstream.Queue[engine.Event]{
		"market-data": marketDataQueue,
		"outbox":      outboxQueue,
		"private":     privateDataQueue,
	} {
		event := nextEvent(t, queue, ctx)
		if event.Kind != engine.EventKindTrade || event.Trade.TradeID == 0 {
			t.Fatalf("%s event=%+v", name, event)
		}
	}
}

func consumeSequences(
	ctx context.Context,
	queue *eventstream.Queue[engine.Event],
	sequences []uint64,
	wait *sync.WaitGroup,
) {
	defer wait.Done()
	for index := range sequences {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		sequences[index] = event.Sequence
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition timed out")
		}
		time.Sleep(time.Millisecond)
	}
}
