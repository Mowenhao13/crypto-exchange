package marketdata

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/ws"
	"github.com/bytedance/sonic"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/gorilla/websocket"
)

// HTTPConfig controls public market-data endpoints.
type HTTPConfig struct {
	AllowedOrigins []string
	StreamBuffer   int
	WriteWait      time.Duration
	PingInterval   time.Duration
}

func (c HTTPConfig) normalized() HTTPConfig {
	if c.StreamBuffer <= 0 {
		c.StreamBuffer = 256
	}
	if c.WriteWait <= 0 {
		c.WriteWait = 2 * time.Second
	}
	if c.PingInterval <= 0 {
		c.PingInterval = 30 * time.Second
	}
	return c
}

// HTTP exposes snapshot and WebSocket routes through Hertz.
type HTTP struct {
	service *Service
	config  HTTPConfig
	upgrade websocket.Upgrader
}

func NewHTTP(service *Service, config HTTPConfig) *HTTP {
	config = config.normalized()
	allowed := make(map[string]struct{}, len(config.AllowedOrigins))
	for _, origin := range config.AllowedOrigins {
		allowed[strings.TrimSpace(origin)] = struct{}{}
	}
	return &HTTP{
		service: service,
		config:  config,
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
				parsedHost := origin
				if i := strings.Index(parsedHost, "://"); i >= 0 {
					parsedHost = parsedHost[i+3:]
				}
				return parsedHost == r.Host || strings.HasPrefix(parsedHost, "localhost:") ||
					strings.HasPrefix(parsedHost, "127.0.0.1:")
			},
		},
	}
}

func (h *HTTP) Depth(ctx context.Context, c *app.RequestContext) {
	symbol := strings.TrimSpace(c.Query("symbol"))
	if symbol == "" {
		symbol = strings.TrimSpace(c.Param("market"))
	}
	if symbol == "" {
		c.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": "symbol required"})
		return
	}
	depth, err := h.depth(c.Query("depth"))
	if err != nil {
		c.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if published, ok := h.service.Aggregator().PublishedSnapshot(symbol); ok && depth == published.Depth {
		c.Data(consts.StatusOK, "application/json", published.JSON)
		return
	}
	snapshot, ok := h.service.Aggregator().Snapshot(symbol, depth)
	if !ok {
		c.AbortWithStatusJSON(consts.StatusNotFound, map[string]string{"error": "market not found"})
		return
	}
	c.JSON(consts.StatusOK, snapshot.Wire())
}

func (h *HTTP) LegacySnapshot(ctx context.Context, c *app.RequestContext) {
	h.Depth(ctx, c)
}

func (h *HTTP) Markets(ctx context.Context, c *app.RequestContext) {
	c.JSON(consts.StatusOK, h.service.Aggregator().Markets())
}

// WebSocket performs the upgrade and owns the client until it disconnects.
func (h *HTTP) WebSocket(w http.ResponseWriter, r *http.Request) {
	market := marketFromPath(r.URL.Path)
	if r.URL.Path == "/ws/v1/depth" {
		market = strings.TrimSpace(r.URL.Query().Get("symbol"))
	}
	if market == "" {
		market = strings.TrimSpace(r.URL.Query().Get("symbol"))
	}
	if market == "" {
		market = strings.TrimSpace(r.URL.Query().Get("market"))
	}
	if market == "" {
		http.Error(w, "market required", http.StatusBadRequest)
		return
	}
	sub, snapshot, err := h.service.Subscribe(market, h.config.StreamBuffer)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	conn, err := h.upgrade.Upgrade(w, r, nil)
	if err != nil {
		sub.Close()
		return
	}
	client := h.service.Registry().NewClient("marketdata", conn, ws.PolicyConfig{
		Policy:       ws.PolicyHardEvict,
		QueueSize:    h.config.StreamBuffer,
		WriteWait:    h.config.WriteWait,
		PingInterval: h.config.PingInterval,
	})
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
	encoded, err := sonic.Marshal(initial.Wire())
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
			case frame, ok := <-sub.Messages():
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

// Handler is the standard net/http entry point adapted by Hertz. Hertz's
// adaptor passes the request path, so the delegate resolves the market from
// path or query without relying on net/http ServeMux pattern variables.
func (h *HTTP) Handler() http.Handler {
	return http.HandlerFunc(h.WebSocket)
}

func (h *HTTP) HertzWebSocket() app.HandlerFunc {
	return HertzAdapter(h.Handler())
}

func marketFromPath(path string) string {
	const legacyPrefix = "/ws/market/"
	if strings.HasPrefix(path, legacyPrefix) {
		return strings.Trim(strings.TrimPrefix(path, legacyPrefix), "/")
	}
	return ""
}

func (h *HTTP) depth(raw string) (int, error) {
	maxDepth := h.service.Aggregator().MaxDepth()
	if strings.TrimSpace(raw) == "" {
		return h.service.Aggregator().DefaultDepth(), nil
	}
	depth, err := strconv.Atoi(raw)
	if err != nil || depth <= 0 {
		return 0, errors.New("depth must be a positive integer")
	}
	if depth > maxDepth {
		return 0, errors.New("depth exceeds maximum")
	}
	return depth, nil
}
