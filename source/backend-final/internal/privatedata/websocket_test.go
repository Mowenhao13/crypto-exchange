package privatedata

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestHubServeWebSocketSendsReadyThenOrder(t *testing.T) {
	hub := NewHub(Options{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.ServeWebSocket(w, r, 7, TopicsAll)
	}))
	defer server.Close()

	url := "ws" + strings.TrimPrefix(server.URL, "http")
	connection, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetReadDeadline(time.Now().Add(2 * time.Second))

	var ready Message
	if err := connection.ReadJSON(&ready); err != nil {
		t.Fatal(err)
	}
	if ready.Type != MessageTypeReady || ready.UserID != 7 || ready.Ready == nil {
		t.Fatalf("unexpected ready message: %+v", ready)
	}

	hub.PublishOrder(7, OrderUpdate{
		OrderID:   11,
		Market:    "ETH",
		UpdatedAt: time.Now().UnixMilli(),
	})
	var update Message
	if err := connection.ReadJSON(&update); err != nil {
		t.Fatal(err)
	}
	if update.Type != MessageTypeOrder || update.Order == nil || update.Order.OrderID != 11 {
		t.Fatalf("unexpected order message: %+v", update)
	}
	if update.Sequence != ready.Sequence+1 {
		t.Fatalf("order sequence = %d, want %d", update.Sequence, ready.Sequence+1)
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
