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

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
	gatewaymw "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/middleware"
	gatewayserver "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/server"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/privatedata"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/sirupsen/logrus"
)

func main() {
	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpAddr := envOrDefault("PRIVATEDATA_HTTP_ADDR", "0.0.0.0:13004")
	metricsAddr := envOrDefault("PRIVATEDATA_METRICS_ADDR", "0.0.0.0:39195")
	instanceID := envOrDefault("INSTANCE_ID", "privatedata-1")
	infraConfigPath := strings.TrimSpace(os.Getenv("EXCHANGE_INFRA_CONFIG_PATH"))

	telemetry, err := observability.Setup(appCtx, observability.Config{
		ServiceName:    "crypto-exchange-privatedata",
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
			log.Fatalf("start K3s infrastructure watcher: %v", err)
		}
		defer infra.Close()
	}

	lease, err := control.RegisterService(appCtx, cpEtcd.ServiceInfo{
		Role:       "privatedata",
		InstanceID: instanceID,
		Endpoint:   httpAddr,
		Version:    os.Getenv("BUILD_VERSION"),
	}, 10*time.Second)
	if err != nil {
		log.Fatalf("register privatedata in etcd: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = lease.Deregister(ctx)
	}()

	hub := privatedata.NewHub(privatedata.Options{
		SubscriptionBuffer: envInt("PRIVATEDATA_WS_BUFFER", 1024),
	})
	stream := marketdata.NewStream()
	shardFollower := marketdata.NewShardFollower(control, infra, stream)
	go shardFollower.Run(appCtx)
	go func() {
		if err := privatedata.FeedMarketStream(appCtx, stream, hub); err != nil && appCtx.Err() == nil {
			logrus.WithError(err).Error("private data projection stopped")
		}
	}()
	var authService *auth.Service
	httpAPI := privatedata.NewHTTP(hub, privatedata.HTTPConfig{
		AllowedOrigins: envCSV("PRIVATEDATA_ALLOWED_ORIGINS"),
		StreamBuffer:   envInt("PRIVATEDATA_WS_BUFFER", 1024),
	}, func(ctx context.Context, token string) (int64, error) {
		if authService == nil {
			return 0, auth.ErrInvalidCredential
		}
		principal, err := authService.AuthenticateSession(ctx, token)
		if err != nil {
			return 0, err
		}
		return principal.UserID, nil
	})

	telemetry.SetChecks(func() error { return nil }, func() error { return nil })
	h := gatewayserver.New(gatewayserver.Config{
		Addr:               httpAddr,
		ExitWait:           5 * time.Second,
		ReadTimeout:        5 * time.Second,
		WriteTimeout:       5 * time.Second,
		IdleTimeout:        60 * time.Second,
		MaxRequestBodySize: 1 << 20,
		WebSocket:          true,
	})
	h.Use(gatewaymw.Tracing("crypto-exchange-privatedata"))
	gatewayserver.RegisterProbes(h, func() error { return nil })
	h.GET("/shards", func(_ context.Context, ctx *app.RequestContext) {
		ctx.JSON(consts.StatusOK, control.Snapshot().Shards)
	})
	h.GET("/ws/private", httpAPI.HertzWebSocket())
	h.NoRoute(func(_ context.Context, ctx *app.RequestContext) {
		ctx.AbortWithStatusJSON(consts.StatusNotFound, map[string]string{"error": "route not found"})
	})

	if err := gatewayserver.Serve(appCtx, h); err != nil {
		logrus.WithError(err).Fatal("privatedata Hertz server failed")
	}
	hub.Close()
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
