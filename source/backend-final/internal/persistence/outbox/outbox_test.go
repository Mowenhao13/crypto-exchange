package outbox

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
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
			Sequence:     1,
			Market:       "ETH-USDT",
			PriceScale:   0,
			QtyScale:     0,
			QuoteScale:   0,
			ScaleVersion: 1,
			Kind:         engine.EventKindOrderState,
			Order: engine.OrderStateEvent{
				Order: engine.OrderSnapshot{
					ID:           10,
					UserID:       20,
					Price:        9_000,
					Size:         2,
					OriginalSize: 2,
					Timestamp:    100,
					Type:         engine.OrderTypeLimit,
					QuantityUnit: engine.QuantityUnitBase,
					TimeInForce:  engine.TimeInForceGTC,
					Bid:          true,
					Status:       engine.OrderStatusAccepted,
				},
				Timestamp: 101,
			},
		},
		{
			Sequence:     2,
			Market:       "ETH-USDT",
			PriceScale:   0,
			QtyScale:     0,
			QuoteScale:   0,
			ScaleVersion: 1,
			Kind:         engine.EventKindTrade,
			Trade: engine.TradeEvent{
				TradeID: 9001,
				AskOrder: engine.OrderSnapshot{
					ID:           11,
					UserID:       30,
					Price:        10_000,
					OriginalSize: 5,
					FilledSize:   5,
					Timestamp:    102,
					Type:         engine.OrderTypeLimit,
					QuantityUnit: engine.QuantityUnitBase,
					TimeInForce:  engine.TimeInForceGTC,
					Status:       engine.OrderStatusFilled,
				},
				BidOrder: engine.OrderSnapshot{
					ID:           12,
					UserID:       40,
					Price:        10_000,
					OriginalSize: 5,
					FilledSize:   5,
					Timestamp:    103,
					Type:         engine.OrderTypeMarket,
					QuantityUnit: engine.QuantityUnitBase,
					TimeInForce:  engine.TimeInForceIOC,
					Bid:          true,
					Status:       engine.OrderStatusFilled,
				},
				Size:         5,
				Price:        10_000,
				QuoteUnits:   50_000,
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
	payload[20+len(events[0].Market)+59] = 2
	if _, err := decodeEvent(payload); !errors.Is(err, ErrInvalidEventEncoding) {
		t.Fatalf("expected invalid boolean rejection, got %v", err)
	}
}

func TestOutboxWakeBroadcastsToAllConsumers(t *testing.T) {
	outbox := &Outbox{wake: make(chan struct{})}
	first := outbox.waitChannel()
	second := outbox.waitChannel()
	outbox.signal()
	for i, channel := range []<-chan struct{}{first, second} {
		select {
		case <-channel:
		default:
			t.Fatalf("consumer %d was not awakened", i)
		}
	}
}

func TestEventCodecPreservesScaleMetadata(t *testing.T) {
	event := limitEvent(1, 1)
	event.PriceScale = 8
	event.QtyScale = 8
	event.QuoteScale = 6
	event.ScaleVersion = 7
	payload, err := encodeEvent(event)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeEvent(payload)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.PriceScale != 8 ||
		decoded.QtyScale != 8 ||
		decoded.QuoteScale != 6 ||
		decoded.ScaleVersion != 7 {
		t.Fatalf("decoded scale metadata = %+v", decoded)
	}
}

func TestEventDecodeV1AppliesDefaultOrderTerms(t *testing.T) {
	market := "ETH-USDT"
	payload := make([]byte, 12+len(market)+orderStatePayloadSizeV1)
	payload[0] = eventEncodingVersionV1
	payload[1] = byte(engine.EventKindOrderState)
	binary.LittleEndian.PutUint16(payload[2:4], uint16(len(market)))
	binary.LittleEndian.PutUint64(payload[4:12], 1)
	copy(payload[12:12+len(market)], market)

	orderOffset := 12 + len(market)
	binary.LittleEndian.PutUint64(payload[orderOffset:orderOffset+8], 10)
	binary.LittleEndian.PutUint64(payload[orderOffset+8:orderOffset+16], 20)
	binary.LittleEndian.PutUint64(payload[orderOffset+16:orderOffset+24], math.Float64bits(9_000))
	binary.LittleEndian.PutUint64(payload[orderOffset+24:orderOffset+32], math.Float64bits(2))
	payload[orderOffset+33] = byte(engine.OrderStatusOpen)
	binary.LittleEndian.PutUint64(payload[orderOffset+34:orderOffset+42], 100)
	binary.LittleEndian.PutUint64(payload[orderOffset+42:orderOffset+50], 101)

	decoded, err := decodeEvent(payload)
	if err != nil {
		t.Fatal(err)
	}
	order := decoded.Order.Order
	if order.OriginalSize != 200_000_000 ||
		order.FilledSize != 0 ||
		order.Size != 200_000_000 {
		t.Fatalf("unexpected quantities: %+v", order)
	}
	if order.Type != engine.OrderTypeLimit ||
		order.QuantityUnit != engine.QuantityUnitBase ||
		order.TimeInForce != engine.TimeInForceGTC {
		t.Fatalf("unexpected default terms: %+v", order)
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

func TestOutboxDrainBatchAcknowledgesCompleteBatches(t *testing.T) {
	outbox, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()

	events := []engine.Event{
		limitEvent(1, 1),
		limitEvent(2, 2),
		limitEvent(3, 3),
	}
	if _, err := outbox.AppendBatch(events); err != nil {
		t.Fatal(err)
	}

	var sizes []int
	processed, err := outbox.DrainBatch(
		context.Background(),
		2,
		func(_ context.Context, records []Record) error {
			sizes = append(sizes, len(records))
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if processed != 3 || !reflect.DeepEqual(sizes, []int{2, 1}) {
		t.Fatalf("processed=%d batch_sizes=%v", processed, sizes)
	}
	if outbox.Cursor() != 3 {
		t.Fatalf("cursor=%d want=3", outbox.Cursor())
	}
}

func TestNamedCursorIsIndependentFromDefaultConsumer(t *testing.T) {
	dir := t.TempDir()
	outbox, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()

	if _, err := outbox.AppendBatch([]engine.Event{
		limitEvent(1, 1),
		limitEvent(2, 2),
	}); err != nil {
		t.Fatal(err)
	}
	cursor, err := outbox.OpenCursor("kafka-dispatcher", false)
	if err != nil {
		t.Fatal(err)
	}
	records, err := cursor.ReadAfter(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 {
		t.Fatalf("records = %d, want 2", len(records))
	}
	if err := cursor.AckThrough(records[1].Index); err != nil {
		t.Fatal(err)
	}
	if cursor.Index() != 2 {
		t.Fatalf("named cursor = %d", cursor.Index())
	}
	if outbox.Cursor() != 0 {
		t.Fatalf("default cursor advanced to %d", outbox.Cursor())
	}

	reopenedCursor, err := outbox.OpenCursor("kafka-dispatcher", false)
	if err != nil {
		t.Fatal(err)
	}
	if reopenedCursor.Index() != 2 {
		t.Fatalf("reopened cursor = %d", reopenedCursor.Index())
	}
	if _, err := outbox.OpenCursor("../invalid", false); err == nil {
		t.Fatal("expected invalid cursor name rejection")
	}
}

func TestNamedCursorReadNextFollowsAppendedRecords(t *testing.T) {
	dir := t.TempDir()
	outbox, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()

	cursor, err := outbox.OpenCursor("sequential", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.AppendBatch([]engine.Event{
		limitEvent(1, 1),
		limitEvent(2, 2),
	}); err != nil {
		t.Fatal(err)
	}
	records, err := cursor.ReadNext(context.Background(), 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[0].Index != 1 || records[1].Index != 2 {
		t.Fatalf("first ReadNext records=%+v", records)
	}
	if err := cursor.AckThrough(records[len(records)-1].Index); err != nil {
		t.Fatal(err)
	}

	if _, err := outbox.Append(limitEvent(3, 3)); err != nil {
		t.Fatal(err)
	}
	records, err = cursor.ReadNext(context.Background(), 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].Index != 3 {
		t.Fatalf("second ReadNext records=%+v", records)
	}
}

func TestOutboxDrainBatchReplaysFailedRecordFromRetainedFollower(t *testing.T) {
	outbox, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()
	if _, err := outbox.AppendBatch([]engine.Event{
		limitEvent(1, 1),
		limitEvent(2, 2),
		limitEvent(3, 3),
	}); err != nil {
		t.Fatal(err)
	}

	handlerErr := errors.New("batch handler failed")
	_, err = outbox.DrainBatch(context.Background(), 2, func(_ context.Context, records []Record) error {
		if records[len(records)-1].Index == 3 {
			return handlerErr
		}
		return nil
	})
	if !errors.Is(err, handlerErr) {
		t.Fatalf("DrainBatch error=%v", err)
	}
	if outbox.Cursor() != 2 {
		t.Fatalf("cursor=%d want=2", outbox.Cursor())
	}

	var delivered []uint64
	processed, err := outbox.DrainBatch(context.Background(), 2, func(_ context.Context, records []Record) error {
		for _, record := range records {
			delivered = append(delivered, record.Index)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if processed != 1 || !reflect.DeepEqual(delivered, []uint64{3}) {
		t.Fatalf("processed=%d delivered=%v", processed, delivered)
	}
}

func TestTruncateConsumedUsesSlowestCursor(t *testing.T) {
	dir := t.TempDir()
	outbox, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()

	if _, err := outbox.AppendBatch([]engine.Event{
		limitEvent(1, 1),
		limitEvent(2, 2),
		limitEvent(3, 3),
	}); err != nil {
		t.Fatal(err)
	}
	fast, err := outbox.OpenCursor("fast", false)
	if err != nil {
		t.Fatal(err)
	}
	slow, err := outbox.OpenCursor("slow", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := fast.AckThrough(3); err != nil {
		t.Fatal(err)
	}
	if err := slow.AckThrough(1); err != nil {
		t.Fatal(err)
	}
	if err := outbox.AckThrough(1); err != nil {
		t.Fatal(err)
	}
	if err := outbox.TruncateConsumed(); err != nil {
		t.Fatal(err)
	}
	base, err := outbox.log.BaseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if base != 2 {
		t.Fatalf("base index = %d, want 2", base)
	}

	if err := slow.AckThrough(3); err != nil {
		t.Fatal(err)
	}
	if err := outbox.AckThrough(3); err != nil {
		t.Fatal(err)
	}
	if err := outbox.TruncateConsumed(); err != nil {
		t.Fatal(err)
	}
	base, err = outbox.log.BaseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if base != 4 {
		t.Fatalf("base index after all consumers = %d, want 4", base)
	}
}

func TestTruncateConsumedThrottlesRepeatedChecks(t *testing.T) {
	outbox, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()
	if _, err := outbox.AppendBatch([]engine.Event{
		limitEvent(1, 1),
		limitEvent(2, 2),
		limitEvent(3, 3),
	}); err != nil {
		t.Fatal(err)
	}
	if err := outbox.AckThrough(1); err != nil {
		t.Fatal(err)
	}
	if err := outbox.TruncateConsumedThrottled(time.Hour); err != nil {
		t.Fatal(err)
	}
	base, err := outbox.log.BaseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if base != 2 {
		t.Fatalf("base=%d want=2", base)
	}

	if err := outbox.AckThrough(3); err != nil {
		t.Fatal(err)
	}
	if err := outbox.TruncateConsumedThrottled(time.Hour); err != nil {
		t.Fatal(err)
	}
	base, err = outbox.log.BaseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if base != 2 {
		t.Fatalf("throttled base=%d want=2", base)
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
	if err := orderbook.SetMarketRules(engine.MarketRules{
		PriceTick:    1,
		BaseLotSize:  1,
		QuoteStep:    1,
		ScaleVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}

	ask := engine.NewOrderWithID(1, 10, 5, false, 100)
	if _, err := orderbook.PlaceLimitOrder(9_000, ask); err != nil {
		t.Fatal(err)
	}
	firstBatch := []engine.Event{mustNextEngineEvent(t, queue), mustNextEngineEvent(t, queue)}
	if _, err := outbox.AppendBatch(firstBatch); err != nil {
		t.Fatal(err)
	}

	bid := engine.NewOrderWithID(2, 20, 5, true, 200)
	if _, err := orderbook.PlaceMarketOrder(bid); err != nil {
		t.Fatal(err)
	}
	secondBatch := []engine.Event{
		mustNextEngineEvent(t, queue),
		mustNextEngineEvent(t, queue),
		mustNextEngineEvent(t, queue),
		mustNextEngineEvent(t, queue),
	}
	for i := range secondBatch {
		if secondBatch[i].Kind == engine.EventKindTrade {
			secondBatch[i].Trade.TradeID = 9002
		}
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

func mustNextEngineEvent(t *testing.T, queue *engine.EventQueue) engine.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	event, ok := queue.Next(ctx)
	if !ok {
		t.Fatal("event queue returned no event")
	}
	return event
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

func TestOutboxCursorUsesDualSlotAndFallsBack(t *testing.T) {
	dir := t.TempDir()
	outbox, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()
	if _, err := outbox.AppendBatch([]engine.Event{
		limitEvent(1, 1),
		tradeEvent(2, 1, 2),
	}); err != nil {
		t.Fatal(err)
	}
	if err := outbox.AckThrough(1); err != nil {
		t.Fatal(err)
	}
	if err := outbox.AckThrough(2); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(cursorPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != cursorFileSize {
		t.Fatalf("cursor size=%d want=%d", info.Size(), cursorFileSize)
	}
	data, err := os.ReadFile(cursorPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	// The second write occupies slot 1; corrupt it and verify the previous
	// generation in slot 0 remains recoverable.
	for i := cursorSlotSize; i < 2*cursorSlotSize; i++ {
		data[i] = 0
	}
	if err := os.WriteFile(cursorPath(dir), data, 0o600); err != nil {
		t.Fatal(err)
	}
	index, err := readCursor(cursorPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	if index != 1 {
		t.Fatalf("fallback cursor=%d want=1", index)
	}
}

func TestOutboxReadFollowerBatchReusesBuffer(t *testing.T) {
	outbox, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outbox.Close()
	if _, err := outbox.AppendBatch([]engine.Event{
		limitEvent(1, 1),
		tradeEvent(2, 1, 2),
	}); err != nil {
		t.Fatal(err)
	}
	follower, err := wal.NewFollower(filepath.Join(outbox.dir, "events"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	buffer := make([]Record, 0, 1)
	first, err := outbox.readFollowerBatch(context.Background(), follower, 1, buffer)
	if err != nil {
		t.Fatal(err)
	}
	second, err := outbox.readFollowerBatch(context.Background(), follower, 1, first[:0])
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("records first=%d second=%d", len(first), len(second))
	}
	if &first[0] != &second[0] {
		t.Fatal("readFollowerBatch did not reuse the supplied buffer")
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

func BenchmarkOutboxFollowerSequentialDrain(b *testing.B) {
	dir := b.TempDir()
	outbox, err := Open(dir, Options{WAL: wal.Options{MaxSegmentBytes: 1 << 20}})
	if err != nil {
		b.Fatal(err)
	}
	for start := 0; start < b.N; start += 1_024 {
		end := min(start+1_024, b.N)
		events := make([]engine.Event, end-start)
		for i := range events {
			sequence := uint64(start + i + 1)
			events[i] = limitEvent(sequence, engine.OrderID(sequence))
		}
		if _, err := outbox.AppendBatch(events); err != nil {
			b.Fatal(err)
		}
	}
	follower, err := wal.NewFollower(filepath.Join(dir, "events"), 1)
	if err != nil {
		b.Fatal(err)
	}
	defer follower.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		records, err := outbox.readFollowerBatch(context.Background(), follower, 1)
		if err != nil {
			b.Fatal(err)
		}
		if len(records) != 1 {
			b.Fatalf("records=%d want=1", len(records))
		}
	}
	b.StopTimer()
	if err := outbox.Close(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkOutboxReadAfterSequentialDrain(b *testing.B) {
	outbox, err := Open(b.TempDir(), Options{WAL: wal.Options{MaxSegmentBytes: 1 << 20}})
	if err != nil {
		b.Fatal(err)
	}
	for start := 0; start < b.N; start += 1_024 {
		end := min(start+1_024, b.N)
		events := make([]engine.Event, end-start)
		for i := range events {
			sequence := uint64(start + i + 1)
			events[i] = limitEvent(sequence, engine.OrderID(sequence))
		}
		if _, err := outbox.AppendBatch(events); err != nil {
			b.Fatal(err)
		}
	}
	var after uint64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		records, err := outbox.ReadAfter(after, 1)
		if err != nil {
			b.Fatal(err)
		}
		if len(records) != 1 {
			b.Fatalf("records=%d want=1", len(records))
		}
		after = records[0].Index
	}
	b.StopTimer()
	if err := outbox.Close(); err != nil {
		b.Fatal(err)
	}
}

func limitEvent(sequence uint64, orderID engine.OrderID) engine.Event {
	return engine.Event{
		Sequence:     sequence,
		Market:       "ETH-USDT",
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
		Kind:         engine.EventKindOrderState,
		Order: engine.OrderStateEvent{
			Order: engine.OrderSnapshot{
				ID:           orderID,
				UserID:       int64(orderID),
				Price:        9_000,
				Size:         1,
				OriginalSize: 1,
				Timestamp:    int64(sequence),
				Type:         engine.OrderTypeLimit,
				QuantityUnit: engine.QuantityUnitBase,
				TimeInForce:  engine.TimeInForceGTC,
				Bid:          true,
				Status:       engine.OrderStatusOpen,
			},
			Timestamp: int64(sequence),
		},
	}
}

func tradeEvent(sequence uint64, askID, bidID engine.OrderID) engine.Event {
	return engine.Event{
		Sequence:     sequence,
		Market:       "ETH-USDT",
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
		Kind:         engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID: sequence + 1_000,
			AskOrder: engine.OrderSnapshot{
				ID:           askID,
				UserID:       2,
				Price:        9_000,
				OriginalSize: 1,
				FilledSize:   1,
				Timestamp:    int64(sequence),
				Type:         engine.OrderTypeLimit,
				QuantityUnit: engine.QuantityUnitBase,
				TimeInForce:  engine.TimeInForceGTC,
				Status:       engine.OrderStatusFilled,
			},
			BidOrder: engine.OrderSnapshot{
				ID:           bidID,
				UserID:       3,
				Price:        9_000,
				OriginalSize: 1,
				FilledSize:   1,
				Timestamp:    int64(sequence),
				Type:         engine.OrderTypeMarket,
				QuantityUnit: engine.QuantityUnitBase,
				TimeInForce:  engine.TimeInForceIOC,
				Bid:          true,
				Status:       engine.OrderStatusFilled,
			},
			Size:         1,
			Price:        9_000,
			QuoteUnits:   9_000,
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
