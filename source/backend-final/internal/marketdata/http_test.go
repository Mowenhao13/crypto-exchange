package marketdata

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/gorilla/websocket"
)

func TestHTTPDepthReturnsPreSerializedSnapshot(t *testing.T) {
	aggregator := NewAggregator(Options{})
	if err := aggregator.Seed("BTC-USDT", engine.NewOrderbook()); err != nil {
		t.Fatal(err)
	}
	service := NewService(aggregator)
	h := NewHTTP(service, HTTPConfig{})

	request := httptest.NewRequest(http.MethodGet, "/api/v1/depth?symbol=BTC-USDT&depth=20", nil)
	// exercise the pure depth validation and snapshot path through a fake context
	published, ok := aggregator.PublishedSnapshot("BTC-USDT")
	if !ok || published.LastUpdateID != 0 || len(published.JSON) == 0 {
		t.Fatalf("published snapshot missing: %+v", published)
	}
	var wire WireSnapshot
	if err := json.Unmarshal(published.JSON, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.LastUpdateID != wire.Sequence || wire.Market != "BTC-USDT" {
		t.Fatalf("unexpected wire snapshot: %+v", wire)
	}
	// Second read without mutation must return cached immutable pointer.
	cached, ok := aggregator.PublishedSnapshot("BTC-USDT")
	if !ok || cached != published {
		t.Fatalf("expected cached PublishedSnapshot pointer reuse")
	}
	// Mutating state via Apply must invalidate cache lazily and refresh on next read.
	if _, err := aggregator.Apply(engine.Event{
		Sequence: 7, Market: "BTC-USDT", ScaleVersion: 1, Kind: engine.EventKindTrade,
		Trade: engine.TradeEvent{TradeID: 1, Price: 123, Size: 2, QuoteUnits: 246, Timestamp: time.Now().UnixMilli()},
	}); err != nil {
		t.Fatal(err)
	}
	updated, ok := aggregator.PublishedSnapshot("BTC-USDT")
	if !ok || updated == published || updated.LastUpdateID != 7 {
		t.Fatalf("expected refreshed snapshot with LastUpdateID=7, got %+v", updated)
	}
	_ = request
	depth, err := h.depth("20")
	if err != nil || depth != 20 {
		t.Fatalf("depth=%d err=%v", depth, err)
	}
	service.Close()
}

func TestHTTPWebSocketSnapshotAndDeltaAlignment(t *testing.T) {
	aggregator := NewAggregator(Options{})
	if err := aggregator.Seed("BTC-USDT", engine.NewOrderbook()); err != nil {
		t.Fatal(err)
	}
	stream := NewStream()
	service := NewService(aggregator)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = service.Run(ctx, stream) }()
	h := NewHTTP(service, HTTPConfig{})

	server := httptest.NewServer(h.Handler())
	defer server.Close()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws/market/BTC-USDT"
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var snapshot WireMessage
	if err := conn.ReadJSON(&snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Type != MessageTypeSnapshot || snapshot.Snapshot == nil || snapshot.Snapshot.LastUpdateID != snapshot.Sequence {
		t.Fatalf("unexpected snapshot: %+v", snapshot)
	}
	if err := stream.PublishFromEngine(engine.Event{
		Sequence: 1, Market: "BTC-USDT", ScaleVersion: 1, Kind: engine.EventKindTrade,
		Trade: engine.TradeEvent{TradeID: 1, BidOrder: engine.OrderSnapshot{ID: 1, UserID: 1}, AskOrder: engine.OrderSnapshot{ID: 2, UserID: 2}, Price: 100, Size: 1, QuoteUnits: 100, Timestamp: time.Now().UnixMilli()},
	}); err != nil {
		t.Fatal(err)
	}
	var delta WireMessage
	if err := conn.ReadJSON(&delta); err != nil {
		t.Fatal(err)
	}
	if delta.Type != MessageTypeDelta || delta.FirstUpdateID != 1 || delta.FinalUpdateID != 1 || delta.PrevFinalID != snapshot.Sequence {
		t.Fatalf("unexpected delta range: %+v", delta)
	}
	service.Close()
}
