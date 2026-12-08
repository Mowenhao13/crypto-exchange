package marketdata

import (
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	writeWait      = 5 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = 25 * time.Second
	maxMessageSize = 4 << 10
)

var streamUpgrader = websocket.Upgrader{
	ReadBufferSize:  1 << 10,
	WriteBufferSize: 4 << 10,
	CheckOrigin:     sameOriginOrLocalDevelopment,
}

// ServeWebSocket subscribes first, sends a full snapshot, and then streams
// per-market deltas until the connection closes.
func (a *Aggregator) ServeWebSocket(
	w http.ResponseWriter,
	r *http.Request,
	market string,
	depth int,
) error {
	snapshot, subscription, ok := a.SnapshotAndSubscribe(market, depth, a.options.SubscriptionBuffer)
	if !ok {
		http.Error(w, ErrUnknownMarket.Error(), http.StatusNotFound)
		return ErrUnknownMarket
	}
	defer subscription.Close()

	connection, err := streamUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return err
	}
	defer connection.Close()

	initial := Message{
		Type:         MessageTypeSnapshot,
		Market:       snapshot.Market,
		Sequence:     snapshot.Sequence,
		Timestamp:    snapshot.Timestamp,
		PriceScale:   snapshot.PriceScale,
		QtyScale:     snapshot.QtyScale,
		QuoteScale:   snapshot.QuoteScale,
		ScaleVersion: snapshot.ScaleVersion,
		Snapshot:     &snapshot,
	}
	var writeMu sync.Mutex
	if err := writeJSON(connection, &writeMu, initial); err != nil {
		return nil
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		readPump(connection, &writeMu)
	}()
	writePump(connection, &writeMu, subscription, snapshot.Sequence, done)
	return nil
}

func readPump(connection *websocket.Conn, writeMu *sync.Mutex) {
	connection.SetReadLimit(maxMessageSize)
	_ = connection.SetReadDeadline(time.Now().Add(pongWait))
	connection.SetPongHandler(func(string) error {
		return connection.SetReadDeadline(time.Now().Add(pongWait))
	})
	connection.SetPingHandler(func(payload string) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = connection.SetWriteDeadline(time.Now().Add(writeWait))
		return connection.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(writeWait))
	})

	for {
		if _, _, err := connection.ReadMessage(); err != nil {
			return
		}
	}
}

func writePump(
	connection *websocket.Conn,
	writeMu *sync.Mutex,
	subscription *Subscription,
	initialSequence uint64,
	done <-chan struct{},
) {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case message, ok := <-subscription.Messages():
			if !ok {
				return
			}
			if message.Sequence <= initialSequence {
				continue
			}
			if err := writeJSON(connection, writeMu, message); err != nil {
				return
			}
			initialSequence = message.Sequence
		case <-ticker.C:
			writeMu.Lock()
			err := connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait))
			writeMu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

func writeJSON(connection *websocket.Conn, writeMu *sync.Mutex, message Message) error {
	writeMu.Lock()
	defer writeMu.Unlock()
	_ = connection.SetWriteDeadline(time.Now().Add(writeWait))
	return connection.WriteJSON(message.Wire())
}

func sameOriginOrLocalDevelopment(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	parsed, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if parsed.Host == r.Host {
		return true
	}
	return parsed.Hostname() == "localhost" || parsed.Hostname() == "127.0.0.1"
}
