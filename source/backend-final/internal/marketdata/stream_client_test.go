package marketdata

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestMarketStreamTCPFollow(t *testing.T) {
	stream := NewStream()
	if err := stream.PublishFromEngine(engine.Event{
		Sequence: 1, Market: "BTC-USDT", ScaleVersion: 1, Kind: engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID: 7, Price: 100, Size: 1, QuoteUnits: 100, Timestamp: time.Now().UnixMilli(),
			BidOrder: engine.OrderSnapshot{ID: 1, UserID: 1},
			AskOrder: engine.OrderSnapshot{ID: 2, UserID: 2},
		},
	}); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := NewMarketServer(stream)
	go server.Serve(ln)

	stream2 := NewStream()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() {
		_ = FollowMarketStream(ctx, ln.Addr().String(), stream2)
	}()
	deadline := time.After(2 * time.Second)
	ch, history, closeFn, err := stream2.Subscribe(8)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFn()
	if len(history) > 0 {
		if history[0].Sequence != 1 || history[0].Market != "BTC-USDT" {
			t.Fatalf("unexpected event: %+v", history[0])
		}
		return
	}
	select {
	case event, ok := <-ch:
		if !ok || event.Sequence != 1 || event.Market != "BTC-USDT" {
			t.Fatalf("unexpected event: %+v ok=%v", event, ok)
		}
	case <-deadline:
		t.Fatal("timed out waiting for replicated event")
	}
}
