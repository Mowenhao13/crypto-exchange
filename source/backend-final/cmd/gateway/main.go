package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/distributed"
	gatewaymw "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/middleware"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/router"
	gatewayserver "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/server"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/sirupsen/logrus"
)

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

	pool := router.NewClientPool(router.PoolConfig{
		ConnectionsPerShard: envInt("GATEWAY_MATCHING_CONNECTIONS_PER_SHARD", 8),
		RPCTimeout:          400 * time.Millisecond,
	})
	defer pool.Close()

	shardRouter := router.NewShardRouter(
		control,
		pool,
		router.RetryConfig{
			MaxAttempts: envInt("GATEWAY_RETRY_ATTEMPTS", 3),
			RPCTimeout:  400 * time.Millisecond,
			Backoff:     30 * time.Millisecond,
			MaxBackoff:  120 * time.Millisecond,
			Jitter:      15 * time.Millisecond,
		},
		router.BreakerConfig{
			MinRequests:    envInt("GATEWAY_BREAKER_MIN_REQUESTS", 20),
			HalfOpenProbes: envInt("GATEWAY_BREAKER_HALF_OPEN_PROBES", 3),
		},
	)

	handler := distributed.NewHandler(distributed.Config{
		InstanceID:     instanceID,
		RequestTimeout: 1500 * time.Millisecond,
		DevBypassAuth:  envBool("GATEWAY_AUTH_DEV_BYPASS", true),
		RiskEnabled:    envBool("GATEWAY_LOCAL_RISK_ENABLED", true),
		RiskPartitions: envInt("GATEWAY_RISK_PARTITIONS", 16),
	}, control, shardRouter, nil, func() any { return infra.Snapshot() })

	telemetry.SetChecks(handler.Ready, handler.Ready)

	h := gatewayserver.New(gatewayserver.Config{
		Addr:               httpAddr,
		ExitWait:           5 * time.Second,
		ReadTimeout:        5 * time.Second,
		WriteTimeout:       5 * time.Second,
		IdleTimeout:        60 * time.Second,
		MaxRequestBodySize: 1 << 20,
	})

	h.Use(gatewaymw.Tracing("crypto-exchange-gateway"))
	h.Use(gatewaymw.NewInFlight(int64(envInt("GATEWAY_MAX_INFLIGHT", 4096))).Middleware())
	h.Use(gatewaymw.NewRateLimit(
		float64(envInt("GATEWAY_RATE_LIMIT_PER_SECOND", 20000)),
		envInt("GATEWAY_RATE_LIMIT_BURST", 40000),
	).Middleware(func(ctx *app.RequestContext) int64 {
		uid, _ := strconv.ParseInt(ctx.Query("user_id"), 10, 64)
		if uid == 0 {
			uid, _ = strconv.ParseInt(ctx.Query("userID"), 10, 64)
		}
		return uid
	}))

	gatewayserver.RegisterProbes(h, handler.Ready)
	h.GET("/routes", handler.SnapshotRoutes)
	h.GET("/infrastructure", handler.Infrastructure)
	h.POST("/accounts/:userID/credit", handler.CreditAccount)
	h.GET("/accounts/:userID/balance", handler.AccountBalance)
	h.POST("/order", handler.PlaceOrder)
	h.DELETE("/order/:id", handler.CancelOrder)
	h.NoRoute(func(_ context.Context, ctx *app.RequestContext) {
		ctx.AbortWithStatusJSON(consts.StatusNotFound, map[string]string{"error": "route not found"})
	})

	if err := gatewayserver.Serve(appCtx, h); err != nil {
		logrus.WithError(err).Fatal("gateway Hertz server failed")
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func envBool(key string, fallback bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return fallback
	}
	return v
}
