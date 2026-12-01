package outbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestEventCodecRoundTrip(t *testing.T) {
	events := []engine.Event{
		{
			Sequence: 1,
			Market:   "ETH-USDT",
			Kind:     engine.EventKindOrderState,
			Order: engine.OrderStateEvent{
				Order: engine.OrderSnapshot{
					ID:        10,
					UserID:    20,
					Price:     9_000,
					Size:      2,
					Bid:       true,
					Timestamp: 100,
					Status:    engine.OrderStatusAccepted,
				},
				Timestamp: 101,
			},
		},
		{
			Sequence: 2,
			Market:   "ETH-USDT",
			Kind:     engine.EventKindTrade,
			Trade: engine.TradeEvent{
				AskOrder: engine.OrderSnapshot{
					ID:        11,
					UserID:    30,
					Price:     10_000,
					Size:      0,
					Timestamp: 102,
					Status:    engine.OrderStatusFilled,
				},
				BidOrder: engine.OrderSnapshot{
					ID:        12,
					UserID:    40,
					Price:     10_000,
					Size:      0,
					Bid:       true,
					Timestamp: 103,
					Status:    engine.OrderStatusFilled,
				},
				Size:         5,
				Price:        10_000,
				AggressorBid: true,
				Timestamp:    104,
			},
		},
	}

	for _, event := range events {
		payload, err := encodeEvent(event)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := decodeEvent(payload)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(decoded, event) {
			t.Fatalf("decoded %+v, want %+v", decoded, event)
		}
	}

	mixed := events[0]
	mixed.Trade = events[1].Trade
	if _, err := encodeEvent(mixed); !errors.Is(err, ErrInvalidEventEncoding) {
		t.Fatalf("expected mixed payload rejection, got %v", err)
	}
	payload, err := encodeEvent(events[0])
	if err != nil {
		t.Fatal(err)
	}
	payload[12+len(events[0].Market)+32] = 2
	if _, err := decodeEvent(payload); !errors.Is(err, ErrInvalidEventEncoding) {
		t.Fatalf("expected invalid boolean rejection, got %v", err)
	}
}

func TestOutboxPersistsAndResumesCursor(t *testing.T) {
	dir := t.TempDir()
	outbox, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	events := []engine.Event{limitEvent(1, 1), tradeEvent(2, 1, 2)}
	indexes, err := outbox.AppendBatch(events)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(indexes, []uint64{1, 2}) {
		t.Fatalf("indexes %v", indexes)
	}

	var delivered []uint64
	processed, err := outbox.Drain(context.Background(), func(_ context.Context, record Record) error {
		delivered = append(delivered, record.Index)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if processed != 2 || !reflect.DeepEqual(delivered, []uint64{1, 2}) {
		t.Fatalf("processed=%d delivered=%v", processed, delivered)
	}
	if outbox.Cursor() != 2 {
		t.Fatalf("cursor = %d", outbox.Cursor())
	}
	if err := outbox.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Cursor() != 2 {
		t.Fatalf("reopened cursor = %d", reopened.Cursor())
	}
	records, err := reopened.ReadAfter(reopened.Cursor(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 0 {
		t.Fatalf("unexpected records after cursor: %+v", records)
	}
}

func TestOrderbookEventsPersistThroughOutbox(t *testing.T) {
	dir := t.TempDir()
	outbox, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	queue := engine.NewEventQueue(16)
	orderbook := engine.NewOrderbookWithEventQueue("ETH-USDT", queue)

	ask := engine.NewOrderWithID(1, 10, 5, false, 100)
	if _, err := orderbook.PlaceLimitOrder(9_000, ask); err != nil {
		t.Fatal(err)
	}
	firstBatch := []engine.Event{<-queue.Events(), <-queue.Events()}
	if _, err := outbox.AppendBatch(firstBatch); err != nil {
		t.Fatal(err)
	}

	bid := engine.NewOrderWithID(2, 20, 5, true, 200)
	if _, err := orderbook.PlaceMarketOrder(bid); err != nil {
		t.Fatal(err)
	}
	secondBatch := []engine.Event{
		<-queue.Events(),
		<-queue.Events(),
		<-queue.Events(),
		<-queue.Events(),
	}
	if _, err := outbox.AppendBatch(secondBatch); err != nil {
		t.Fatal(err)
	}
	if err := outbox.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	records, err := reopened.ReadAfter(0, 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 6 {
		t.Fatalf("got %d records, want 6", len(records))
	}
	if records[1].Event.Order.Order.Status != engine.OrderStatusOpen {
		t.Fatalf("unexpected open event: %+v", records[1])
	}
	if records[3].Event.Kind != engine.EventKindTrade {
		t.Fatalf("unexpected trade event: %+v", records[3])
	}
	if records[3].Event.Trade.AskOrder.ID != ask.ID || records[3].Event.Trade.BidOrder.ID != bid.ID {
		t.Fatalf("unexpected trade sides: %+v", records[3].Event.Trade)
	}
}

func TestOutboxHandlerFailureDoesNotAdvanceCursor(t *testing.T) {
	dir := t.TempDir()
	outbox, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.AppendBatch([]engine.Event{limitEvent(1, 1), tradeEvent(2, 1, 2)}); err != nil {
		t.Fatal(err)
	}

	handlerErr := errors.New("handler failed")
	processed, err := outbox.Drain(context.Background(), func(_ context.Context, record Record) error {
		if record.Index == 2 {
			return handlerErr
		}
		return nil
	})
	if !errors.Is(err, handlerErr) || processed != 1 {
		t.Fatalf("processed=%d err=%v", processed, err)
	}
	if outbox.Cursor() != 1 {
		t.Fatalf("cursor = %d, want 1", outbox.Cursor())
	}
	if err := outbox.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Cursor() != 1 {
		t.Fatalf("reopened cursor = %d", reopened.Cursor())
	}
	records, err := reopened.ReadAfter(reopened.Cursor(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].Index != 2 {
		t.Fatalf("expected redelivery of index 2, got %+v", records)
	}
}

func TestOutboxRunProcessesNewEvents(t *testing.T) {
	outbox, err := Open(t.TempDir(), Options{PollInterval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()

	ctx, cancel := context.WithCancel(context.Background())
	delivered := make(chan uint64, 2)
	done := make(chan error, 1)
	go func() {
		done <- outbox.Run(ctx, func(_ context.Context, record Record) error {
			delivered <- record.Index
			return nil
		})
	}()

	if _, err := outbox.Append(limitEvent(1, 1)); err != nil {
		t.Fatal(err)
	}
	waitForIndex(t, delivered, 1)
	if _, err := outbox.Append(tradeEvent(2, 1, 2)); err != nil {
		t.Fatal(err)
	}
	waitForIndex(t, delivered, 2)

	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
	if outbox.Cursor() != 2 {
		t.Fatalf("cursor = %d", outbox.Cursor())
	}
}

func TestOutboxRejectsNonSequentialAck(t *testing.T) {
	outbox, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()
	if _, err := outbox.AppendBatch([]engine.Event{limitEvent(1, 1), tradeEvent(2, 1, 2)}); err != nil {
		t.Fatal(err)
	}
	if err := outbox.Ack(2); !errors.Is(err, ErrNonSequentialAck) {
		t.Fatalf("expected non-sequential ack error, got %v", err)
	}
	if outbox.Cursor() != 0 {
		t.Fatalf("cursor = %d", outbox.Cursor())
	}
}

func TestOutboxRejectsCorruptCursor(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(cursorPath(dir), []byte("broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("expected invalid cursor error, got %v", err)
	}
}

func TestOutboxDirectoryIsExclusive(t *testing.T) {
	dir := t.TempDir()
	first, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrLocked) {
		t.Fatalf("expected locked outbox, got %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOutboxConcurrentAppendsHaveUniqueIndexes(t *testing.T) {
	const workers = 16
	outbox, err := Open(t.TempDir(), Options{WAL: wal.Options{MaxSegmentBytes: 8 << 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()

	indexes := make(chan uint64, workers)
	var waitGroup sync.WaitGroup
	waitGroup.Add(workers)
	for worker := 0; worker < workers; worker++ {
		worker := worker
		go func() {
			defer waitGroup.Done()
			index, err := outbox.Append(limitEvent(uint64(worker+1), engine.OrderID(worker+1)))
			if err != nil {
				t.Errorf("append: %v", err)
				return
			}
			indexes <- index
		}()
	}
	waitGroup.Wait()
	close(indexes)

	seen := make(map[uint64]bool, workers)
	for index := range indexes {
		if seen[index] {
			t.Fatalf("duplicate index %d", index)
		}
		seen[index] = true
	}
	if len(seen) != workers {
		t.Fatalf("got %d unique indexes", len(seen))
	}
}

func BenchmarkOutboxAppendBatch(b *testing.B) {
	for _, batchSize := range []int{1, 64} {
		batchSize := batchSize
		b.Run(fmt.Sprintf("batch-%d", batchSize), func(b *testing.B) {
			outbox, err := Open(b.TempDir(), Options{})
			if err != nil {
				b.Fatal(err)
			}
			events := make([]engine.Event, batchSize)
			for i := range events {
				events[i] = tradeEvent(uint64(i+1), engine.OrderID(2*i+1), engine.OrderID(2*i+2))
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := outbox.AppendBatch(events); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if err := outbox.Close(); err != nil {
				b.Fatal(err)
			}
		})
	}
}

func BenchmarkOutboxReadAfter(b *testing.B) {
	const records = 10_000
	outbox, err := Open(b.TempDir(), Options{WAL: wal.Options{MaxSegmentBytes: 1 << 20}})
	if err != nil {
		b.Fatal(err)
	}
	events := make([]engine.Event, records)
	for i := range events {
		events[i] = tradeEvent(uint64(i+1), engine.OrderID(2*i+1), engine.OrderID(2*i+2))
	}
	if _, err := outbox.AppendBatch(events); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := outbox.ReadAfter(9_936, 64); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if err := outbox.Close(); err != nil {
		b.Fatal(err)
	}
}

func limitEvent(sequence uint64, orderID engine.OrderID) engine.Event {
	return engine.Event{
		Sequence: sequence,
		Market:   "ETH-USDT",
		Kind:     engine.EventKindOrderState,
		Order: engine.OrderStateEvent{
			Order: engine.OrderSnapshot{
				ID:     orderID,
				UserID: int64(orderID),
				Price:  9_000,
				Size:   1,
				Bid:    true,
				Status: engine.OrderStatusOpen,
			},
			Timestamp: int64(sequence),
		},
	}
}

func tradeEvent(sequence uint64, askID, bidID engine.OrderID) engine.Event {
	return engine.Event{
		Sequence: sequence,
		Market:   "ETH-USDT",
		Kind:     engine.EventKindTrade,
		Trade: engine.TradeEvent{
			AskOrder: engine.OrderSnapshot{
				ID:     askID,
				UserID: 2,
				Price:  9_000,
				Size:   1,
				Status: engine.OrderStatusFilled,
			},
			BidOrder: engine.OrderSnapshot{
				ID:     bidID,
				UserID: 3,
				Price:  9_000,
				Size:   1,
				Bid:    true,
				Status: engine.OrderStatusFilled,
			},
			Size:         1,
			Price:        9_000,
			AggressorBid: true,
			Timestamp:    int64(sequence),
		},
	}
}

func waitForIndex(t *testing.T, delivered <-chan uint64, want uint64) {
	t.Helper()
	select {
	case got := <-delivered:
		if got != want {
			t.Fatalf("delivered index %d, want %d", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for index %d", want)
	}
}
