package ws

import (
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

// UpgraderConfig defines the supported cross-origin policy.
type UpgraderConfig struct {
	AllowedOrigins   []string
	ReadBufferSize   int
	WriteBufferSize  int
	HandshakeTimeout time.Duration
}

func (c UpgraderConfig) upgrader() *websocket.Upgrader {
	allowed := make(map[string]struct{}, len(c.AllowedOrigins))
	for _, origin := range c.AllowedOrigins {
		allowed[strings.TrimSpace(origin)] = struct{}{}
	}
	return &websocket.Upgrader{
		ReadBufferSize:   c.ReadBufferSize,
		WriteBufferSize:  c.WriteBufferSize,
		HandshakeTimeout: c.HandshakeTimeout,
		CheckOrigin: func(r *http.Request) bool {
			origin := strings.TrimSpace(r.Header.Get("Origin"))
			if origin == "" {
				return true
			}
			_, ok := allowed[origin]
			return ok
		},
	}
}

// UpgradeHandler returns a standard net/http handler suitable for Hertz adaptor.
func UpgradeHandler(upgrader UpgraderConfig, accept func(*websocket.Conn, *http.Request)) http.Handler {
	u := upgrader.upgrader()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := u.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		accept(conn, r)
	})
}
