package marketdata

import (
	"context"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestStreamPreservesEnginePayload(t *testing.T) {
	stream := NewStream()
	aggregator := NewAggregator(Options{})
	event := engine.Event{
		Epoch:        7,
		Sequence:     11,
		Market:       "BTC-USDT",
		PriceScale:   2,
		QtyScale:     3,
		QuoteScale:   5,
		ScaleVersion: 1,
		Kind:         engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID:      42,
			BidOrder:     engine.OrderSnapshot{ID: 1001, UserID: 7, Price: 12345, Size: 7, OriginalSize: 7},
			AskOrder:     engine.OrderSnapshot{ID: 1002, UserID: 8, Price: 12345, Size: 7, OriginalSize: 7},
			Price:        12345,
			Size:         7,
			QuoteUnits:   86415,
			AggressorBid: true,
			Timestamp:    time.Now().UnixMilli(),
		},
	}
	wire, err := NewEngineEvent(event)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := wire.Engine()
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Sequence != event.Sequence || decoded.Market != event.Market ||
		decoded.Trade.TradeID != event.Trade.TradeID || decoded.Trade.Price != event.Trade.Price {
		t.Fatalf("decoded event mismatch: %+v", decoded)
	}
	if err := stream.PublishFromEngine(event); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := Consume(ctx, stream, aggregator); err == nil {
		t.Fatal("expected context cancellation after consuming stream events")
	}
	snapshot, ok := aggregator.Snapshot("BTC-USDT", 20)
	if !ok || snapshot.Sequence != event.Sequence {
		t.Fatalf("unexpected snapshot: %+v ok=%v", snapshot, ok)
	}
}
