package privatedata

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

// ServeWebSocket subscribes first, sends a ready boundary, then streams private
// events until the connection closes or the subscriber falls too far behind.
func (h *Hub) ServeWebSocket(
	w http.ResponseWriter,
	r *http.Request,
	userID int64,
	topics TopicSet,
) error {
	subscription, sequence, err := h.Subscribe(userID, topics, h.options.SubscriptionBuffer)
	if err != nil {
		return err
	}
	defer subscription.Close()

	connection, err := streamUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return err
	}
	defer connection.Close()

	ready := Message{
		Type:      MessageTypeReady,
		UserID:    userID,
		Sequence:  sequence,
		Timestamp: h.options.Now().UnixMilli(),
		Ready: &ReadyMessage{
			UserID: userID,
			Topics: topics.Names(),
		},
	}
	var writeMu sync.Mutex
	if err := writeJSON(connection, &writeMu, ready); err != nil {
		return nil
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		readPump(connection, &writeMu)
	}()
	writePump(connection, &writeMu, subscription, done)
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
		return connection.WriteControl(
			websocket.PongMessage,
			[]byte(payload),
			time.Now().Add(writeWait),
		)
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
	connectionDone <-chan struct{},
) {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-connectionDone:
			return
		case <-subscription.Done():
			return
		case message, ok := <-subscription.Messages():
			if !ok {
				return
			}
			if err := writeJSON(connection, writeMu, message); err != nil {
				return
			}
		case <-ticker.C:
			writeMu.Lock()
			err := connection.WriteControl(
				websocket.PingMessage,
				nil,
				time.Now().Add(writeWait),
			)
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
	return connection.WriteJSON(message)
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
