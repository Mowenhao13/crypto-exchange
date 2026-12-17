package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	gatewaymw "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/middleware"
	gatewayserver "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/server"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/sirupsen/logrus"
)

func main() {
	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpAddr := envOrDefault("MARKETDATA_HTTP_ADDR", "0.0.0.0:13003")
	metricsAddr := envOrDefault("MARKETDATA_METRICS_ADDR", "0.0.0.0:39194")
	instanceID := envOrDefault("INSTANCE_ID", "marketdata-1")
	infraConfigPath := strings.TrimSpace(os.Getenv("EXCHANGE_INFRA_CONFIG_PATH"))

	telemetry, err := observability.Setup(appCtx, observability.Config{
		ServiceName:    "crypto-exchange-marketdata",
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
		Role:       "marketdata",
		InstanceID: instanceID,
		Endpoint:   httpAddr,
		Version:    os.Getenv("BUILD_VERSION"),
	}, 10*time.Second)
	if err != nil {
		log.Fatalf("register marketdata in etcd: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = lease.Deregister(ctx)
	}()

	stream := marketdata.NewStream()
	aggregator := marketdata.NewAggregator(marketdata.Options{})
	shardFollower := marketdata.NewShardFollower(control, infra, stream)
	go shardFollower.Run(appCtx)
	if os.Getenv("MARKETDATA_SEED_MARKETS") != "false" {
		for _, symbol := range envCSV("MATCHING_SYMBOLS") {
			if err := aggregator.Seed(symbol, engine.NewOrderbook()); err != nil {
				log.Fatalf("seed market %s: %v", symbol, err)
			}
		}
	}
	service := marketdata.NewService(aggregator)
	var snapshotReady atomic.Bool

	// A local matching-core can be used in development; in-cluster the public
	// stream address is supplied explicitly by the ConfigMap/env.
	marketStreamAddr := strings.TrimSpace(os.Getenv("MARKETDATA_MARKET_STREAM_ADDR"))
	if marketStreamAddr != "" {
		go func() {
			for appCtx.Err() == nil {
				if err := marketdata.FollowMarketStream(appCtx, marketStreamAddr, stream); err != nil && appCtx.Err() == nil {
					logrus.WithError(err).Warn("market stream disconnected; reconnecting")
					time.Sleep(time.Second)
				}
			}
		}()
	}
	go func() {
		if err := service.Run(appCtx, stream); err != nil && appCtx.Err() == nil {
			logrus.WithError(err).Error("market data projection stopped")
		}
	}()
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			if len(aggregator.Markets()) > 0 {
				snapshotReady.Store(true)
				return
			}
			select {
			case <-appCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	httpAPI := marketdata.NewHTTP(service, marketdata.HTTPConfig{
		AllowedOrigins: envCSV("MARKETDATA_ALLOWED_ORIGINS"),
		StreamBuffer:   envInt("MARKETDATA_WS_BUFFER", 256),
	})
	telemetry.SetChecks(serviceReady(control), func() error {
		if !snapshotReady.Load() {
			return errors.New("market data snapshot not ready")
		}
		return service.LastError()
	})

	h := gatewayserver.New(gatewayserver.Config{
		Addr:               httpAddr,
		ExitWait:           5 * time.Second,
		ReadTimeout:        5 * time.Second,
		WriteTimeout:       5 * time.Second,
		IdleTimeout:        60 * time.Second,
		MaxRequestBodySize: 1 << 20,
		WebSocket:          true,
	})
	h.Use(gatewaymw.Tracing("crypto-exchange-marketdata"))
	gatewayserver.RegisterProbes(h, func() error {
		if !snapshotReady.Load() {
			return errors.New("market data snapshot not ready")
		}
		return service.LastError()
	})
	registerMarketRoutes(h, httpAPI)
	h.NoRoute(func(_ context.Context, ctx *app.RequestContext) {
		ctx.AbortWithStatusJSON(consts.StatusNotFound, map[string]string{"error": "route not found"})
	})

	if err := gatewayserver.Serve(appCtx, h); err != nil {
		logrus.WithError(err).Fatal("marketdata Hertz server failed")
	}
	service.Close()
}

func registerMarketRoutes(h *server.Hertz, api *marketdata.HTTP) {
	h.GET("/markets", api.Markets)
	h.GET("/api/v1/depth", api.Depth)
	h.GET("/market/:market/snapshot", api.LegacySnapshot)
	h.GET("/ws/market/:market", api.HertzWebSocket())
	h.GET("/ws/v1/depth", api.HertzWebSocket())
}

func serviceReady(control any) func() error {
	return func() error {
		if control == nil {
			return nil
		}
		return nil
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v, err := strconv.Atoi(strings.TrimSpace(os.Getenv(key)))
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func envCSV(key string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" && key == "MATCHING_SYMBOLS" {
		raw = "BTC-USDT,ETH-USDT"
	}
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
