package marketdata

import (
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestStreamHistoryIsBounded(t *testing.T) {
	stream := NewStream()
	stream.maxHistory = 2
	for i := 1; i <= 3; i++ {
		if err := stream.PublishFromEngine(engine.Event{
			Sequence: uint64(i), Market: "BTC-USDT", ScaleVersion: 1, Kind: engine.EventKindTrade,
			Trade: engine.TradeEvent{
				TradeID: uint64(i), Price: 100, Size: 1, QuoteUnits: 100, Timestamp: time.Now().UnixMilli(),
				BidOrder: engine.OrderSnapshot{ID: engine.OrderID(i), UserID: 1},
				AskOrder: engine.OrderSnapshot{ID: engine.OrderID(100 + i), UserID: 2},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	_, history, closeFn, err := stream.Subscribe(8)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFn()
	if len(history) != 2 || history[0].Sequence != 2 || history[1].Sequence != 3 {
		t.Fatalf("unexpected bounded history: %+v", history)
	}
}
