package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
)

type recordingPublisher struct {
	mu     sync.Mutex
	events []trade.Event
	notify chan struct{}
}

func (p *recordingPublisher) Publish(_ context.Context, events []trade.Event) error {
	p.mu.Lock()
	p.events = append(p.events, events...)
	p.mu.Unlock()
	select {
	case p.notify <- struct{}{}:
	default:
	}
	return nil
}

func (p *recordingPublisher) Close() error {
	return nil
}

func (p *recordingPublisher) snapshot() []trade.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]trade.Event(nil), p.events...)
}

func TestDispatcherPublishesAndAdvancesNamedCursor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	source, err := outbox.Open(t.TempDir(), outbox.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	publisher := &recordingPublisher{notify: make(chan struct{}, 1)}
	dispatcher, err := NewDispatcher("ETH", source, publisher, DispatcherOptions{
		CursorName:    "test-dispatcher",
		BatchSize:     2,
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- dispatcher.Run(ctx)
	}()

	if _, err := source.AppendBatch([]engine.Event{
		orderStateEvent(1, 1),
		tradeEvent(2, 9001, 11, 12),
	}); err != nil {
		t.Fatal(err)
	}
	waitForDispatchedTrades(t, publisher.notify, 1)

	events := publisher.snapshot()
	if len(events) != 1 || events[0].TradeID != 9001 {
		t.Fatalf("published events: %+v", events)
	}
	waitForCursor(t, dispatcher, 2)

	if _, err := source.Append(tradeEvent(3, 9002, 13, 14)); err != nil {
		t.Fatal(err)
	}
	waitForDispatchedTrades(t, publisher.notify, 2)
	waitForCursor(t, dispatcher, 3)

	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatalf("Run returned %v", err)
	}
}

func TestCodecRejectsInvalidTradeID(t *testing.T) {
	event, err := trade.FromEngine(tradeEvent(1, 9001, 11, 12))
	if err != nil {
		t.Fatal(err)
	}
	event.TradeID = 0
	if _, err := encodeTradeEvent(event); err == nil {
		t.Fatal("expected invalid trade ID rejection")
	}
}

func TestConsumerDoesNotRetryIdempotencyConflict(t *testing.T) {
	calls := 0
	consumer := &Consumer{
		name: "test",
		config: Config{
			ConsumerMaxRetries:   10,
			ConsumerRetryBackoff: time.Millisecond,
		},
		handler: BatchHandlerFunc(func(context.Context, []trade.Event) error {
			calls++
			return fmt.Errorf("%w: changed payload", trade.ErrIdempotencyConflict)
		}),
	}
	err := consumer.handleWithRetry(context.Background(), []trade.Event{{TradeID: 1}})
	if !errors.Is(err, trade.ErrIdempotencyConflict) {
		t.Fatalf("error = %v", err)
	}
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1", calls)
	}
}

func waitForDispatchedTrades(t *testing.T, notify <-chan struct{}, want int) {
	t.Helper()
	select {
	case <-notify:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %d dispatched trades", want)
	}
}

func waitForCursor(t *testing.T, dispatcher *Dispatcher, want uint64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if dispatcher.Stats().Cursor == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("cursor = %d, want %d", dispatcher.Stats().Cursor, want)
}

func orderStateEvent(sequence uint64, orderID engine.OrderID) engine.Event {
	return engine.Event{
		Sequence:     sequence,
		Market:       "ETH",
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
		Kind:         engine.EventKindOrderState,
		Order: engine.OrderStateEvent{
			Order: engine.OrderSnapshot{
				ID:           orderID,
				UserID:       1,
				Price:        100,
				Size:         1,
				OriginalSize: 1,
				Status:       engine.OrderStatusOpen,
			},
			Timestamp: int64(sequence),
		},
	}
}

func tradeEvent(
	sequence uint64,
	tradeID uint64,
	askID engine.OrderID,
	bidID engine.OrderID,
) engine.Event {
	return engine.Event{
		Sequence:     sequence,
		Market:       "ETH",
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
		Kind:         engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID: tradeID,
			AskOrder: engine.OrderSnapshot{
				ID:           askID,
				UserID:       1,
				Price:        100,
				OriginalSize: 1,
				FilledSize:   1,
				Status:       engine.OrderStatusFilled,
			},
			BidOrder: engine.OrderSnapshot{
				ID:           bidID,
				UserID:       2,
				Price:        100,
				OriginalSize: 1,
				FilledSize:   1,
				Status:       engine.OrderStatusFilled,
				Bid:          true,
			},
			Size:         1,
			Price:        100,
			QuoteUnits:   100,
			AggressorBid: true,
			Timestamp:    1_764_637_323_123,
		},
	}
}
