package marketdata

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/ws"
)

func BenchmarkMarketServiceFanout(b *testing.B) {
	for _, connections := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("connections=%d", connections), func(b *testing.B) {
			stream := NewStream()
			aggregator := NewAggregator(Options{})
			if err := aggregator.Seed("BTC-USDT", engine.NewOrderbook()); err != nil {
				b.Fatal(err)
			}
			service := NewService(aggregator)
			defer service.Close()
			subs := make([]*ws.Subscriber, 0, connections)
			for i := 0; i < connections; i++ {
				sub, _, err := service.Subscribe("BTC-USDT", 256)
				if err != nil {
					b.Fatal(err)
				}
				subs = append(subs, sub)
			}
			event := engine.Event{
				Sequence: 1, Market: "BTC-USDT", ScaleVersion: 1, Kind: engine.EventKindTrade,
				Trade: engine.TradeEvent{
					TradeID: 1, Price: 100, Size: 1, QuoteUnits: 100, Timestamp: time.Now().UnixMilli(),
					BidOrder: engine.OrderSnapshot{ID: 1, UserID: 1},
					AskOrder: engine.OrderSnapshot{ID: 2, UserID: 2},
				},
			}
			wire, err := NewEngineEvent(event)
			if err != nil {
				b.Fatal(err)
			}
			payload, err := json.Marshal(wire)
			if err != nil {
				b.Fatal(err)
			}
			streamEvent := StreamEvent{
				Sequence: 1, Market: "BTC-USDT", PriceScale: event.PriceScale, QtyScale: event.QtyScale,
				QuoteScale: event.QuoteScale, ScaleVersion: 1, Kind: event.Kind.String(), Payload: payload,
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := service.apply(streamEvent); err != nil {
					b.Fatal(err)
				}
				for _, sub := range subs {
					select {
					case <-sub.Messages():
					default:
					}
				}
			}
			_ = stream
		})
	}
}
