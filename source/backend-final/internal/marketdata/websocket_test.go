package marketdata

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/gorilla/websocket"
)

func TestWebSocketSendsSnapshotThenDelta(t *testing.T) {
	aggregator := NewAggregator(Options{})
	if err := aggregator.Seed("ETH-USDT", engine.NewOrderbook()); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = aggregator.ServeWebSocket(w, r, "ETH-USDT", 10)
	}))
	defer server.Close()

	url := "ws" + strings.TrimPrefix(server.URL, "http")
	connection, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetReadDeadline(time.Now().Add(2 * time.Second))

	var snapshot WireMessage
	if err := connection.ReadJSON(&snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Type != MessageTypeSnapshot || snapshot.Snapshot == nil {
		t.Fatalf("unexpected initial message: %+v", snapshot)
	}

	if _, err := aggregator.Apply(engine.Event{
		Market:       "ETH-USDT",
		Sequence:     1,
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
		Kind:         engine.EventKindTrade,
		Trade: engine.TradeEvent{
			Price:        100,
			Size:         1,
			QuoteUnits:   100,
			AggressorBid: false,
			Timestamp:    time.Now().UnixMilli(),
		},
	}); err != nil {
		t.Fatal(err)
	}

	var delta WireMessage
	if err := connection.ReadJSON(&delta); err != nil {
		t.Fatal(err)
	}
	if delta.Type != MessageTypeDelta || delta.Ticker == nil || delta.Ticker.LastPrice != "100" {
		t.Fatalf("unexpected delta message: %+v", delta)
	}
	if delta.Trade == nil || delta.Trade.AggressorSide != SideSell {
		t.Fatalf("unexpected public trade: %+v", delta.Trade)
	}
}

func TestSameOriginOrLocalDevelopment(t *testing.T) {
	tests := []struct {
		name   string
		origin string
		host   string
		want   bool
	}{
		{name: "no origin", host: "exchange.test", want: true},
		{name: "same origin", origin: "https://exchange.test", host: "exchange.test", want: true},
		{name: "local frontend", origin: "http://localhost:3001", host: "api.test:3002", want: true},
		{name: "remote frontend", origin: "https://example.com", host: "api.test:3002", want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "http://"+test.host, nil)
			request.Host = test.host
			if test.origin != "" {
				request.Header.Set("Origin", test.origin)
			}
			if got := sameOriginOrLocalDevelopment(request); got != test.want {
				t.Fatalf("origin check = %v, want %v", got, test.want)
			}
		})
	}
}
