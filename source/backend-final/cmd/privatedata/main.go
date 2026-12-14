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

	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/labstack/echo/v4"
	"github.com/sirupsen/logrus"
)

func main() {
	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpAddr := envOrDefault("PRIVATEDATA_HTTP_ADDR", "0.0.0.0:13004")
	metricsAddr := envOrDefault("PRIVATEDATA_METRICS_ADDR", "0.0.0.0:39195")
	configPath := strings.TrimSpace(os.Getenv("EXCHANGE_CONFIG_PATH"))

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

	cfgStore := cpK8s.NewConfigStore(nil)
	if configPath != "" {
		if err := cfgStore.StartFileWatcher(appCtx, configPath, time.Second); err != nil {
			log.Fatalf("start config file watcher: %v", err)
		}
		defer cfgStore.Close()
	}

	telemetry.SetChecks(func() error { return nil }, func() error { return nil })

	e := echo.New()
	e.GET("/livez", func(c echo.Context) error { return c.String(http.StatusOK, "ok\n") })
	e.GET("/readyz", func(c echo.Context) error { return c.String(http.StatusOK, "ready\n") })
	e.GET("/shards", func(c echo.Context) error {
		return c.JSON(http.StatusOK, cfgStore.Snapshot().Shards)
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
