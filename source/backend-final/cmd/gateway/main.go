package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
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

	httpAddr := envOrDefault("GATEWAY_HTTP_ADDR", "127.0.0.1:13002")
	metricsAddr := envOrDefault("GATEWAY_METRICS_ADDR", "127.0.0.1:39190")
	instanceID := envOrDefault("INSTANCE_ID", "gateway-1")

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

	cli, err := cpEtcd.NewClient(cpEtcd.ConfigFromEnv())
	if err != nil {
		log.Fatalf("connect etcd control plane: %v", err)
	}
	defer cli.Close()

	routeCache := cpEtcd.NewRouteCache(cli)
	if err := routeCache.Start(appCtx); err != nil {
		log.Fatalf("start route cache: %v", err)
	}
	defer routeCache.Close()

	reg := cpEtcd.NewServiceRegistry(cli)
	lease, err := reg.Register(appCtx, cpEtcd.ServiceInfo{
		Role:       "gateway",
		InstanceID: instanceID,
		Endpoint:   httpAddr,
		Version:    os.Getenv("BUILD_VERSION"),
	}, 10)
	if err != nil {
		log.Fatalf("register gateway in etcd: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = lease.Deregister(ctx)
	}()

	pool := newShardClientPool()
	defer pool.closeAll()

	ledger := risk.NewShardedLedger(16)
	telemetry.SetChecks(func() error { return nil }, func() error { return nil })

	e := echo.New()
	e.Use(middleware.Recover())

	e.GET("/livez", func(c echo.Context) error {
		return c.String(http.StatusOK, "ok\n")
	})
	e.GET("/readyz", func(c echo.Context) error {
		return c.String(http.StatusOK, "ready\n")
	})
	e.GET("/routes", func(c echo.Context) error {
		// Pure lock-free local RouteSnapshot read (zero etcd RPC).
		return c.JSON(http.StatusOK, routeCache.Snapshot())
	})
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
		mode := routeCache.TradingMode()
		if mode == cpEtcd.TradingModeHalted {
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "trading halted"})
		}
		if mode == cpEtcd.TradingModeCancelOnly {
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

		// Optional pre-trade sharded risk freeze when client_order_id + user_id are supplied and balance exists.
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

		// Dynamic routing with bounded failover retry on NOT_LEADER / EPOCH_MISMATCH / dial error.
		var resp matchingrpc.Response
		var sendErr error
		var lastEpoch uint64
		for attempt := 0; attempt < 5; attempt++ {
			route, ok := routeCache.LookupMarketRoute(body.Symbol)
			if !ok {
				sendErr = errors.New("no active shard route for symbol")
				time.Sleep(100 * time.Millisecond)
				continue
			}
			if attempt > 0 && route.Epoch == lastEpoch {
				time.Sleep(150 * time.Millisecond)
				continue
			}
			lastEpoch = route.Epoch

			resp, sendErr = pool.get(route.Endpoint).Send(c.Request().Context(), matchingrpc.Request{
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
			if sendErr == nil && resp.Status != matchingrpc.StatusNotLeader && resp.Status != matchingrpc.StatusEpochMismatch {
				break
			}
			time.Sleep(150 * time.Millisecond)
		}
		if sendErr != nil {
			if reserveKey != "" {
				_ = ledger.Release(reserveKey, body.UserID)
			}
			return c.JSON(http.StatusBadGateway, map[string]string{"error": sendErr.Error()})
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
		route, ok := routeCache.LookupMarketRoute(symbol)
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
