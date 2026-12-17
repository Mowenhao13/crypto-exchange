package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	cpEtcd "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/etcd"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/messaging/kafka"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	clickhousestorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/clickhouse"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
	"github.com/sirupsen/logrus"
)

func main() {
	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	metricsAddr := envOrDefault("TRADE_CONSUMERS_METRICS_ADDR", "0.0.0.0:39193")
	telemetry, err := observability.Setup(appCtx, observability.Config{
		ServiceName:    "crypto-exchange-trade-consumers",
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

	dbCtx, cancel := context.WithTimeout(appCtx, 10*time.Second)
	db, err := mysqlstorage.OpenFromEnv(dbCtx)
	cancel()
	if err != nil {
		log.Fatalf("open mysql: %v", err)
	}
	defer db.Close()

	kafkaConfig, err := kafka.ConfigFromEnv()
	if err != nil {
		log.Fatalf("load kafka config: %v", err)
	}
	clickHouseConfig, err := clickhousestorage.ConfigFromEnv()
	if err != nil {
		log.Fatalf("load clickhouse config: %v", err)
	}

	clickHouseTrades, err := clickhousestorage.NewTradeDAO(clickHouseConfig)
	if err != nil {
		log.Fatalf("create clickhouse trade DAO: %v", err)
	}
	userTrades, err := mysqlstorage.NewShardedTradeDAO(db)
	if err != nil {
		log.Fatalf("create mysql trade DAO: %v", err)
	}
	epochGate := trade.NewEpochGate()
	marketHandler, err := trade.NewMarketTradeHandlerWithEpochGate(clickHouseTrades, epochGate)
	if err != nil {
		log.Fatalf("create market trade handler: %v", err)
	}
	userHandler, err := trade.NewUserTradeHandlerWithEpochGate(userTrades, epochGate)
	if err != nil {
		log.Fatalf("create user trade handler: %v", err)
	}

	telemetry.SetChecks(func() error { return nil }, func() error { return nil })

	if !strings.EqualFold(os.Getenv("CONTROL_PLANE_DISABLED"), "true") {
		control, err := cpEtcd.NewControlPlane(appCtx, cpEtcd.ConfigFromEnv())
		if err != nil {
			log.Fatalf("connect etcd business control plane: %v", err)
		}
		defer control.Close()

		instanceID := envOrDefault("INSTANCE_ID", "trade-consumers-1")
		lease, err := control.RegisterService(appCtx, cpEtcd.ServiceInfo{
			Role:       "consumers",
			InstanceID: instanceID,
			Endpoint:   metricsAddr,
			Version:    os.Getenv("BUILD_VERSION"),
		}, 10*time.Second)
		if err != nil {
			log.Fatalf("register trade-consumers in etcd: %v", err)
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = lease.Deregister(ctx)
		}()
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runTradeConsumer(appCtx, "clickhouse", kafkaConfig, kafkaConfig.ClickHouseGroup,
			kafkaConfig.ClickHouseDLQ, marketHandler)
	}()

	if !strings.EqualFold(strings.TrimSpace(os.Getenv("EXCHANGE_SOAK_DISABLE_MYSQL_CONSUMER")), "true") {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runTradeConsumer(appCtx, "mysql", kafkaConfig, kafkaConfig.MySQLGroup,
				kafkaConfig.MySQLDLQ, userHandler)
		}()
	}

	<-appCtx.Done()
	wg.Wait()
}

func runTradeConsumer(
	ctx context.Context,
	name string,
	config kafka.Config,
	group string,
	dlqTopic string,
	handler kafka.BatchHandler,
) {
	for {
		consumer, err := kafka.NewConsumer(name, config, group, config.TradeTopic, dlqTopic, handler)
		if err != nil {
			logrus.WithError(err).WithField("consumer", name).Error("Create Kafka consumer failed")
		} else {
			err = consumer.Run(ctx)
			_ = consumer.Close()
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return
			}
			logrus.WithError(err).WithField("consumer", name).Error("Kafka consumer stopped")
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
