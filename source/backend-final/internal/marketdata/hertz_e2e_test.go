package marketdata

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/network/standard"
	"github.com/gorilla/websocket"
)

func TestHertzMarketWebSocketEndToEnd(t *testing.T) {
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
	api := NewHTTP(service, HTTPConfig{})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := server.New(
		server.WithListener(ln),
		server.WithTransport(standard.NewTransporter),
		server.WithExitWaitTime(time.Second),
	)
	h.NoHijackConnPool = true
	h.KeepHijackedConns = true
	h.GET("/ws/market/:market", api.HertzWebSocket())
	errCh := make(chan error, 1)
	go func() { errCh <- h.Run() }()
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
		defer shutdownCancel()
		_ = h.Shutdown(shutdownCtx)
		<-errCh
	}()

	url := fmt.Sprintf("ws://%s/ws/market/BTC-USDT", ln.Addr().String())
	var conn *websocket.Conn
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		conn, _, err = websocket.DefaultDialer.Dial(url, nil)
		if err == nil {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var snapshot WireMessage
	if err := conn.ReadJSON(&snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Type != MessageTypeSnapshot {
		t.Fatalf("unexpected first frame: %+v", snapshot)
	}
	if err := stream.PublishFromEngine(engine.Event{
		Sequence: 1, Market: "BTC-USDT", ScaleVersion: 1, Kind: engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID: 1, Price: 100, Size: 1, QuoteUnits: 100, Timestamp: time.Now().UnixMilli(),
			BidOrder: engine.OrderSnapshot{ID: 1, UserID: 1},
			AskOrder: engine.OrderSnapshot{ID: 2, UserID: 2},
		},
	}); err != nil {
		t.Fatal(err)
	}
	var delta WireMessage
	if err := conn.ReadJSON(&delta); err != nil {
		t.Fatal(err)
	}
	if delta.Type != MessageTypeDelta || delta.FirstUpdateID != 1 || delta.FinalUpdateID != 1 || delta.PrevFinalID != snapshot.Sequence {
		t.Fatalf("unexpected delta: %+v", delta)
	}
}
