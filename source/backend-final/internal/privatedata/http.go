package privatedata

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/ws"
	"github.com/bytedance/sonic"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
	"github.com/gorilla/websocket"
)

// HTTPConfig controls private WebSocket lifecycle.
type HTTPConfig struct {
	AllowedOrigins []string
	StreamBuffer   int
	WriteWait      time.Duration
	PingInterval   time.Duration
}

func (c HTTPConfig) normalized() HTTPConfig {
	if c.StreamBuffer <= 0 {
		c.StreamBuffer = 1024
	}
	if c.WriteWait <= 0 {
		c.WriteWait = 2 * time.Second
	}
	if c.PingInterval <= 0 {
		c.PingInterval = 30 * time.Second
	}
	return c
}

// HTTP exposes the private WebSocket endpoint through Hertz.
type HTTP struct {
	hub     *Hub
	config  HTTPConfig
	upgrade websocket.Upgrader
	auth    func(context.Context, string) (int64, error)
}

func NewHTTP(hub *Hub, config HTTPConfig, auth func(context.Context, string) (int64, error)) *HTTP {
	config = config.normalized()
	allowed := make(map[string]struct{}, len(config.AllowedOrigins))
	for _, origin := range config.AllowedOrigins {
		allowed[strings.TrimSpace(origin)] = struct{}{}
	}
	return &HTTP{
		hub:    hub,
		config: config,
		auth:   auth,
		upgrade: websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 4096,
			CheckOrigin: func(r *http.Request) bool {
				origin := strings.TrimSpace(r.Header.Get("Origin"))
				if origin == "" {
					return true
				}
				if _, ok := allowed[origin]; ok {
					return true
				}
				host := origin
				if i := strings.Index(host, "://"); i >= 0 {
					host = host[i+3:]
				}
				return host == r.Host || strings.HasPrefix(host, "localhost:") ||
					strings.HasPrefix(host, "127.0.0.1:")
			},
		},
	}
}

func (h *HTTP) WebSocket(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimSpace(r.URL.Query().Get("access_token"))
	userID := int64(0)
	if h.auth != nil && token != "" {
		var err error
		userID, err = h.auth(r.Context(), token)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	} else if raw := strings.TrimSpace(r.URL.Query().Get("user_id")); raw != "" {
		userID, _ = strconv.ParseInt(raw, 10, 64)
	}
	if userID <= 0 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	topics, err := ParseTopics(r.URL.Query().Get("topics"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	sub, sequence, err := h.hub.Subscribe(userID, topics, h.config.StreamBuffer)
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	conn, err := h.upgrade.Upgrade(w, r, nil)
	if err != nil {
		sub.Close()
		return
	}
	client := h.hubRegistry().NewClient("privatedata", conn, ws.PolicyConfig{
		Policy:        ws.PolicyHighWaterEvict,
		QueueSize:     h.config.StreamBuffer,
		HighWatermark: 0.75,
		WriteWait:     h.config.WriteWait,
		PingInterval:  h.config.PingInterval,
	})
	ready := Message{
		Type:      MessageTypeReady,
		UserID:    userID,
		Sequence:  sequence,
		Timestamp: time.Now().UnixMilli(),
		Ready:     &ReadyMessage{UserID: userID, Topics: topics.Names()},
	}
	encoded, err := sonic.Marshal(ready)
	if err != nil {
		client.Close()
		sub.Close()
		return
	}
	go func() {
		defer sub.Close()
		for {
			select {
			case <-client.Done():
				return
			case <-sub.Done():
				client.Close()
				return
			case frame, ok := <-sub.Frames():
				if !ok {
					client.Close()
					return
				}
				if !client.Enqueue(frame) {
					return
				}
			}
		}
	}()
	client.Enqueue(encoded)
	client.Run()
}

func (h *HTTP) hubRegistry() *ws.Registry { return h.hub.registry }

func (h *HTTP) HertzWebSocket() app.HandlerFunc {
	return adaptor.HertzHandler(http.HandlerFunc(h.WebSocket))
}
