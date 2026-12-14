package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/labstack/echo/v4"
	"github.com/sirupsen/logrus"
)

func main() {
	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpAddr := envOrDefault("PRIVATEDATA_HTTP_ADDR", "127.0.0.1:13004")
	metricsAddr := envOrDefault("PRIVATEDATA_METRICS_ADDR", "127.0.0.1:39195")
	instanceID := envOrDefault("INSTANCE_ID", "privatedata-1")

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
		Role:       "privatedata",
		InstanceID: instanceID,
		Endpoint:   httpAddr,
		Version:    os.Getenv("BUILD_VERSION"),
	}, 10)
	if err != nil {
		log.Fatalf("register privatedata in etcd: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = lease.Deregister(ctx)
	}()

	telemetry.SetChecks(func() error { return nil }, func() error { return nil })

	e := echo.New()
	e.GET("/livez", func(c echo.Context) error { return c.String(http.StatusOK, "ok\n") })
	e.GET("/readyz", func(c echo.Context) error { return c.String(http.StatusOK, "ready\n") })
	e.GET("/shards", func(c echo.Context) error {
		return c.JSON(http.StatusOK, routeCache.Snapshot().Shards)
	})

	srv := &http.Server{
		Addr:              httpAddr,
		Handler:           e,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logrus.WithError(err).Fatal("privatedata HTTP server failed")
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
