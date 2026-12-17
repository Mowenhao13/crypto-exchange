package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/risk"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/sirupsen/logrus"
)

type shardClientPool struct {
	mu      sync.Mutex
	clients map[string]*matchingrpc.Client
}

func newShardClientPool() *shardClientPool {
	return &shardClientPool{clients: make(map[string]*matchingrpc.Client)}
}

func (p *shardClientPool) get(endpoint string) *matchingrpc.Client {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cli, ok := p.clients[endpoint]; ok {
		return cli
	}
	cli := matchingrpc.NewClient("tcp", endpoint, 3*time.Second)
	p.clients[endpoint] = cli
	return cli
}

func (p *shardClientPool) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, cli := range p.clients {
		_ = cli.Close()
	}
}

type placeOrderHTTPRequest struct {
	Symbol        string `json:"symbol"`
	UserID        int64  `json:"user_id"`
	Type          string `json:"type"`
	Bid           bool   `json:"bid"`
	PriceTicks    int64  `json:"price_ticks"`
	QtyLots       int64  `json:"qty_lots"`
	ClientOrderID string `json:"client_order_id"`
}

func main() {
	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpAddr := envOrDefault("GATEWAY_HTTP_ADDR", "0.0.0.0:13002")
	metricsAddr := envOrDefault("GATEWAY_METRICS_ADDR", "0.0.0.0:39190")
	instanceID := envOrDefault("INSTANCE_ID", "gateway-1")
	infraConfigPath := strings.TrimSpace(os.Getenv("EXCHANGE_INFRA_CONFIG_PATH"))

	telemetry, err := observability.Setup(appCtx, observability.Config{
		ServiceName:    "crypto-exchange-gateway",
		ServiceVersion: os.Getenv("BUILD_VERSION"),
		MetricsAddr:    metricsAddr,
		PprofEnabled:   true,
	})
	if err != nil {
		log.Fatalf("initialize telemetry: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = telemetry.Shutdown(ctx)
	}()

	control, err := cpEtcd.NewControlPlane(appCtx, cpEtcd.ConfigFromEnv())
	if err != nil {
		log.Fatalf("connect etcd business control plane: %v", err)
	}
	defer control.Close()

	infra := cpK8s.NewInfrastructureStore(nil)
	if infraConfigPath != "" {
		if err := infra.StartFileWatcher(appCtx, infraConfigPath, time.Second); err != nil {
			log.Fatalf("start K3s infrastructure watcher (%s): %v", infraConfigPath, err)
		}
		defer infra.Close()
	}

	lease, err := control.RegisterService(appCtx, cpEtcd.ServiceInfo{
		Role:       "gateway",
		InstanceID: instanceID,
		Endpoint:   httpAddr,
		Version:    os.Getenv("BUILD_VERSION"),
	}, 10*time.Second)
	if err != nil {
		log.Fatalf("register gateway in etcd: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = lease.Deregister(ctx)
	}()

	ledger := risk.NewShardedLedger(16)
	pool := newShardClientPool()
	defer pool.closeAll()

	telemetry.SetChecks(func() error { return nil }, func() error { return nil })

	e := echo.New()
	e.Use(middleware.Recover())

	e.GET("/livez", func(c echo.Context) error { return c.String(http.StatusOK, "ok\n") })
	e.GET("/readyz", func(c echo.Context) error { return c.String(http.StatusOK, "ready\n") })
	e.GET("/routes", func(c echo.Context) error { return c.JSON(http.StatusOK, control.Snapshot()) })
	e.GET("/infrastructure", func(c echo.Context) error { return c.JSON(http.StatusOK, infra.Snapshot()) })

	e.POST("/accounts/:userID/credit", func(c echo.Context) error {
		uid, err := strconv.ParseInt(c.Param("userID"), 10, 64)
		if err != nil || uid <= 0 {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": "valid userID required"})
		}
		var req struct {
			Asset  string `json:"asset"`
			Amount int64  `json:"amount"`
		}
		if err := c.Bind(&req); err != nil || req.Asset == "" || req.Amount <= 0 {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": "asset and positive amount required"})
		}
		if err := ledger.Credit(uid, req.Asset, req.Amount); err != nil {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
		return c.JSON(http.StatusOK, ledger.BalanceOf(uid, req.Asset))
	})
	e.GET("/accounts/:userID/balance", func(c echo.Context) error {
		uid, err := strconv.ParseInt(c.Param("userID"), 10, 64)
		asset := strings.TrimSpace(c.QueryParam("asset"))
		if err != nil || uid <= 0 || asset == "" {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": "valid userID and asset query required"})
		}
		return c.JSON(http.StatusOK, ledger.BalanceOf(uid, asset))
	})

	e.POST("/order", func(c echo.Context) error {
		mode := control.TradingMode()
		if mode == controlplane.TradingModeHalted {
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "trading halted"})
		}
		if mode == controlplane.TradingModeCancelOnly {
			return c.JSON(http.StatusConflict, map[string]string{"error": "cancel-only mode"})
		}

		var body placeOrderHTTPRequest
		if err := c.Bind(&body); err != nil {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
		if body.Symbol == "" || body.QtyLots <= 0 {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": "symbol and positive qty_lots are required"})
		}

		cmdType := matchingrpc.CmdPlaceLimit
		if strings.EqualFold(body.Type, "MARKET") {
			cmdType = matchingrpc.CmdPlaceMarket
		}

		var reserveKey string
		if body.ClientOrderID != "" && body.UserID > 0 {
			parts := strings.SplitN(body.Symbol, "-", 2)
			if len(parts) == 2 {
				asset, amount := parts[0], body.QtyLots
				if body.Bid && body.PriceTicks > 0 {
					asset = parts[1]
					amount = body.PriceTicks * body.QtyLots
				}
				if b := ledger.BalanceOf(body.UserID, asset); b.Available > 0 || b.Frozen > 0 {
					reserveKey = body.Symbol + ":" + body.ClientOrderID
					if err := ledger.Reserve(reserveKey, body.UserID, asset, amount); err != nil {
						return c.JSON(http.StatusConflict, map[string]string{"error": err.Error()})
					}
				}
			}
		}

		route, ok := control.LookupMarketRoute(body.Symbol)
		if !ok || route.State != controlplane.ShardStateActive {
			if reserveKey != "" {
				_ = ledger.Release(reserveKey, body.UserID)
			}
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "no active shard route for symbol"})
		}

		resp, err := pool.get(route.Endpoint).Send(c.Request().Context(), matchingrpc.Request{
			ShardID:       route.ShardID,
			ExpectedEpoch: route.Epoch,
			Symbol:        body.Symbol,
			Type:          cmdType,
			UserID:        body.UserID,
			ClientOrderID: body.ClientOrderID,
			Bid:           body.Bid,
			PriceTicks:    body.PriceTicks,
			QtyLots:       body.QtyLots,
		})
		if err != nil {
			if reserveKey != "" {
				_ = ledger.Release(reserveKey, body.UserID)
			}
			return c.JSON(http.StatusBadGateway, map[string]string{"error": err.Error()})
		}
		if resp.Status != matchingrpc.StatusOK {
			if reserveKey != "" {
				_ = ledger.Release(reserveKey, body.UserID)
			}
			code := http.StatusUnprocessableEntity
			if resp.Status == matchingrpc.StatusOverloaded {
				code = http.StatusTooManyRequests
			} else if resp.Status == matchingrpc.StatusNotLeader || resp.Status == matchingrpc.StatusEpochMismatch {
				code = http.StatusServiceUnavailable
			}
			return c.JSON(code, resp)
		}
		return c.JSON(http.StatusOK, resp)
	})

	e.DELETE("/order/:id", func(c echo.Context) error {
		symbol := strings.TrimSpace(c.QueryParam("symbol"))
		orderID, err := strconv.ParseUint(c.Param("id"), 10, 64)
		if symbol == "" || err != nil || orderID == 0 {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": "valid id and symbol query param required"})
		}
		route, ok := control.LookupMarketRoute(symbol)
		if !ok {
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "no active shard route for symbol"})
		}
		resp, err := pool.get(route.Endpoint).Send(c.Request().Context(), matchingrpc.Request{
			ShardID:       route.ShardID,
			ExpectedEpoch: route.Epoch,
			Symbol:        symbol,
			Type:          matchingrpc.CmdCancelOrder,
			OrderID:       orderID,
		})
		if err != nil {
			return c.JSON(http.StatusBadGateway, map[string]string{"error": err.Error()})
		}
		return c.JSON(http.StatusOK, resp)
	})

	srv := &http.Server{
		Addr:              httpAddr,
		Handler:           e,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return appCtx },
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logrus.WithError(err).Fatal("gateway HTTP server failed")
		}
	}()

	<-appCtx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
