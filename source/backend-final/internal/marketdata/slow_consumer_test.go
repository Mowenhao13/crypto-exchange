package marketdata

import (
	"context"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestSlowConsumerIsEvictedWithoutBlockingOthers(t *testing.T) {
	stream := NewStream()
	aggregator := NewAggregator(Options{})
	if err := aggregator.Seed("BTC-USDT", engine.NewOrderbook()); err != nil {
		t.Fatal(err)
	}
	service := NewService(aggregator)
	defer service.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = service.Run(ctx, stream) }()

	slow, _, err := service.Subscribe("BTC-USDT", 1)
	if err != nil {
		t.Fatal(err)
	}
	fast, _, err := service.Subscribe("BTC-USDT", 256)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.Close()
	for i := 1; i <= 4; i++ {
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
	deadline := time.After(time.Second)
	for {
		select {
		case <-slow.Done():
			if len(fast.Messages()) == 0 {
				t.Fatal("fast subscriber received no frames")
			}
			return
		case <-deadline:
			t.Fatal("slow subscriber was not evicted")
		}
	}
}
