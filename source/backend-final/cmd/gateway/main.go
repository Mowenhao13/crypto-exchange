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

	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/risk"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/sirupsen/logrus"
	"k8s.io/client-go/kubernetes"
)

type cachedShardRoute struct {
	endpoint string
	epoch    uint64
}

type shardRouter struct {
	mu        sync.RWMutex
	routes    map[string]cachedShardRoute
	clients   map[string]*matchingrpc.Client
	cfgStore  *cpK8s.ConfigStore
	k8sClient kubernetes.Interface
	namespace string
}

func newShardRouter(cfgStore *cpK8s.ConfigStore, k8sClient kubernetes.Interface, namespace string) *shardRouter {
	return &shardRouter{
		routes:    make(map[string]cachedShardRoute),
		clients:   make(map[string]*matchingrpc.Client),
		cfgStore:  cfgStore,
		k8sClient: k8sClient,
		namespace: namespace,
	}
}

func (r *shardRouter) clientFor(endpoint string) *matchingrpc.Client {
	r.mu.Lock()
	defer r.mu.Unlock()
	if cli, ok := r.clients[endpoint]; ok {
		return cli
	}
	cli := matchingrpc.NewClient("tcp", endpoint, 3*time.Second)
	r.clients[endpoint] = cli
	return cli
}

func (r *shardRouter) resolve(ctx context.Context, symbol string, forceRefresh bool) (cpK8s.ShardConfig, cachedShardRoute, error) {
	sc, ok := r.cfgStore.LookupMarketShard(symbol)
	if !ok {
		return cpK8s.ShardConfig{}, cachedShardRoute{}, errors.New("no shard configured for symbol")
	}

	if !forceRefresh {
		r.mu.RLock()
		cached, ok := r.routes[sc.ShardID]
		r.mu.RUnlock()
		if ok && cached.endpoint != "" {
			return sc, cached, nil
		}
	}

	// Control-plane lookup only on initial miss or failover (never on normal per-order hot path).
	if r.k8sClient != nil && sc.LeaseName != "" {
		ns := sc.Namespace
		if ns == "" {
			ns = r.namespace
		}
		holder, epoch, err := cpK8s.LookupLeaseHolder(ctx, r.k8sClient, ns, sc.LeaseName)
		if err == nil && holder != "" {
			if ep := sc.PodRPCEndpoint(holder); ep != "" {
				route := cachedShardRoute{endpoint: ep, epoch: epoch}
				r.mu.Lock()
				r.routes[sc.ShardID] = route
				r.mu.Unlock()
				return sc, route, nil
			}
		}
	}

	// Deterministic CoreDNS / Static fallback to pod-0 (or round-robin candidate on refresh).
	candidates := sc.CandidatePodNames()
	if len(candidates) == 0 {
		return sc, cachedShardRoute{}, errors.New("no candidate pods configured for shard")
	}
	r.mu.Lock()
	cur := r.routes[sc.ShardID]
	nextEp := sc.PodRPCEndpoint(candidates[0])
	if forceRefresh && len(candidates) > 1 {
		for i, pod := range candidates {
			if sc.PodRPCEndpoint(pod) == cur.endpoint {
				nextEp = sc.PodRPCEndpoint(candidates[(i+1)%len(candidates)])
				break
			}
		}
	}
	route := cachedShardRoute{endpoint: nextEp, epoch: cur.epoch}
	r.routes[sc.ShardID] = route
	r.mu.Unlock()
	return sc, route, nil
}

func (r *shardRouter) closeAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, cli := range r.clients {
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
	namespace := envOrDefault("K8S_NAMESPACE", "crypto-exchange")
	configPath := strings.TrimSpace(os.Getenv("EXCHANGE_CONFIG_PATH"))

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

	cfgStore := cpK8s.NewConfigStore(nil)
	if configPath != "" {
		if err := cfgStore.StartFileWatcher(appCtx, configPath, time.Second); err != nil {
			log.Fatalf("start config file watcher (%s): %v", configPath, err)
		}
		defer cfgStore.Close()
	}

	var k8sClient kubernetes.Interface
	if !strings.EqualFold(os.Getenv("K8S_DISABLED"), "true") {
		if cli, err := cpK8s.NewClientFromEnv(); err == nil {
			k8sClient = cli
		} else {
			logrus.WithError(err).Warn("k8s client unavailable; using ConfigMap CoreDNS candidates only")
		}
	}

	router := newShardRouter(cfgStore, k8sClient, namespace)
	defer router.closeAll()

	ledger := risk.NewShardedLedger(16)
	telemetry.SetChecks(func() error { return nil }, func() error { return nil })

	e := echo.New()
	e.Use(middleware.Recover())

	e.GET("/livez", func(c echo.Context) error { return c.String(http.StatusOK, "ok\n") })
	e.GET("/readyz", func(c echo.Context) error { return c.String(http.StatusOK, "ready\n") })
	e.GET("/routes", func(c echo.Context) error {
		return c.JSON(http.StatusOK, cfgStore.Snapshot())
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
		mode := cfgStore.TradingMode()
		if mode == cpK8s.TradingModeHalted {
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "trading halted"})
		}
		if mode == cpK8s.TradingModeCancelOnly {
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

		var resp matchingrpc.Response
		var sendErr error
		for attempt := 0; attempt < 5; attempt++ {
			sc, route, err := router.resolve(c.Request().Context(), body.Symbol, attempt > 0)
			if err != nil {
				sendErr = err
				time.Sleep(100 * time.Millisecond)
				continue
			}

			resp, sendErr = router.clientFor(route.endpoint).Send(c.Request().Context(), matchingrpc.Request{
				ShardID:       sc.ShardID,
				ExpectedEpoch: route.epoch,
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
		sc, route, err := router.resolve(c.Request().Context(), symbol, false)
		if err != nil {
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		}
		resp, err := router.clientFor(route.endpoint).Send(c.Request().Context(), matchingrpc.Request{
			ShardID:       sc.ShardID,
			ExpectedEpoch: route.epoch,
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
