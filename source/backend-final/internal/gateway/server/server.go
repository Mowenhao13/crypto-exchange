// Package server builds the shared Hertz server lifecycle.
package server

import (
	"context"
	"log"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	gatewaymw "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/middleware"
	"github.com/bytedance/sonic"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/app/server/render"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
	"github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/network/standard"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// Config controls the shared Hertz server.
type Config struct {
	Addr               string
	ExitWait           time.Duration
	ReadTimeout        time.Duration
	WriteTimeout       time.Duration
	IdleTimeout        time.Duration
	MaxRequestBodySize int
	// WebSocket must use the standard net/http transport today because Hertz
	// hijack connections must be retained through the adaptor upgrade.
	WebSocket bool
}

func (c Config) normalized() Config {
	if c.Addr == "" {
		c.Addr = "0.0.0.0:13002"
	}
	if c.ExitWait <= 0 {
		c.ExitWait = 5 * time.Second
	}
	if c.ReadTimeout <= 0 {
		c.ReadTimeout = 5 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 5 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 60 * time.Second
	}
	if c.MaxRequestBodySize <= 0 {
		c.MaxRequestBodySize = 1 << 20
	}
	return c
}

// New creates a Hertz server with explicit, shared middleware and Sonic JSON.
func New(cfg Config) *server.Hertz {
	cfg = cfg.normalized()
	render.ResetJSONMarshal(sonic.Marshal)

	options := []config.Option{
		server.WithHostPorts(cfg.Addr),
		server.WithExitWaitTime(cfg.ExitWait),
		server.WithReadTimeout(cfg.ReadTimeout),
		server.WithWriteTimeout(cfg.WriteTimeout),
		server.WithIdleTimeout(cfg.IdleTimeout),
		server.WithMaxRequestBodySize(cfg.MaxRequestBodySize),
		server.WithHandleMethodNotAllowed(true),
	}
	if cfg.WebSocket {
		options = append(options, server.WithTransport(standard.NewTransporter))
	}
	h := server.New(options...)
	if cfg.WebSocket {
		// WebSocket handshake uses adaptor.GetCompatResponseWriter, which needs
		// a retained hijack connection. NoHijackConnPool avoids reuse after the
		// adaptor has taken ownership of the socket.
		h.NoHijackConnPool = true
		h.KeepHijackedConns = true
	}
	h.Use(gatewaymw.Recovery())
	h.Use(gatewaymw.CORS(
		"http://localhost:3001",
		"http://127.0.0.1:3001",
	))
	h.Use(gatewaymw.RequestID())
	h.PanicHandler = recoveryPanicHandler
	return h
}

// RegisterProbes registers liveness/readiness endpoints without auth/rate limits.
func RegisterProbes(h *server.Hertz, ready func() error) {
	h.GET("/livez", func(_ context.Context, ctx *app.RequestContext) {
		ctx.String(consts.StatusOK, "ok\n")
	})
	h.GET("/readyz", func(_ context.Context, ctx *app.RequestContext) {
		if ready != nil {
			if err := ready(); err != nil {
				ctx.String(consts.StatusServiceUnavailable, "%s\n", err.Error())
				return
			}
		}
		ctx.String(consts.StatusOK, "ready\n")
	})
}

// Serve runs the server and gracefully drains on ctx cancellation.
func Serve(ctx context.Context, h *server.Hertz) error {
	errCh := make(chan error, 1)
	go func() { errCh <- h.Run() }()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := h.Shutdown(shutdownCtx); err != nil {
			log.Printf("hertz shutdown: %v", err)
			return err
		}
		err := <-errCh
		if err != nil && !strings.Contains(err.Error(), "server closed") {
			return err
		}
		return nil
	}
}

// WebSocketHandler adapts a standard net/http handler to a Hertz handler.
func WebSocketHandler(handler http.Handler) app.HandlerFunc {
	return adaptor.HertzHandler(handler)
}

// recoveryPanicHandler is the engine-level safety net for panics outside the
// middleware chain (for example, while routing or rendering a response).
func recoveryPanicHandler(_ context.Context, ctx *app.RequestContext) {
	log.Printf("hertz panic route=%s\n%s", ctx.FullPath(), debug.Stack())
	ctx.AbortWithStatusJSON(consts.StatusInternalServerError, map[string]string{
		"error": "internal server error",
	})
}
