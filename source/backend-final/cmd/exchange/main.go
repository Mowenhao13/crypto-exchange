package main

import (
	"context"
	"errors"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	accountdurable "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account/durable"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/custody"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	httpapi "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/http"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/messaging/kafka"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/simulator"
	clickhousestorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/clickhouse"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/sirupsen/logrus"
)

func main() {
	dbCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db, err := mysqlstorage.OpenFromEnv(dbCtx)
	if err != nil {
		log.Fatalf("open mysql: %v", err)
	}
	defer db.Close()

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	accountBatchOptions, err := mysqlstorage.AccountBatchOptionsFromEnv()
	if err != nil {
		log.Fatalf("load account batch config: %v", err)
	}
	accountStore, err := mysqlstorage.NewAccountBatchStore(
		mysqlstorage.NewAccountDAO(db),
		accountBatchOptions,
	)
	if err != nil {
		log.Fatalf("create account batch store: %v", err)
	}
	defer func() {
		if err := accountStore.Close(); err != nil {
			logrus.WithError(err).Error("account batch store shutdown failed")
		}
	}()
	var accountBackend account.Store = accountStore
	if accountdurable.EnabledFromEnv() {
		config, err := accountdurable.ConfigFromEnv(
			accountStore,
			filepath.Join(exchangeDataDir(), "account"),
		)
		if err != nil {
			log.Fatalf("load durable account config: %v", err)
		}
		durableStore, err := accountdurable.Open(config)
		if err != nil {
			log.Fatalf("open durable account store: %v", err)
		}
		accountBackend = durableStore
		defer func() {
			if err := durableStore.Close(); err != nil {
				logrus.WithError(err).Error("durable account store shutdown failed")
			}
		}()
		logrus.WithFields(logrus.Fields{
			"directory":                  config.Directory,
			"queue_depth":                config.QueueDepth,
			"max_batch_size":             config.MaxBatchSize,
			"snapshot_interval":          config.SnapshotInterval.String(),
			"history_limit":              config.HistoryLimit,
			"max_projection_lag":         config.MaxProjectionLag,
			"projection_cursor_interval": config.ProjectionCursorInterval.String(),
		}).Info("durable in-memory account state enabled")
	}
	accounts := account.NewService(accountBackend)
	logrus.WithFields(logrus.Fields{
		"queue_depth":         accountBatchOptions.QueueDepth,
		"max_batch_size":      accountBatchOptions.MaxBatchSize,
		"max_batch_delay":     accountBatchOptions.MaxBatchDelay,
		"transaction_timeout": accountBatchOptions.TransactionTimeout,
	}).Info("single-writer account batching enabled")

	authOptions, err := auth.OptionsFromEnv()
	if err != nil {
		log.Fatalf("load auth config: %v", err)
	}
	authService, err := auth.NewService(users, mysqlstorage.NewAPIKeyDAO(db), authOptions)
	if err != nil {
		log.Fatalf("create auth service: %v", err)
	}
	fundingService, err := funding.NewService(
		mysqlstorage.NewFundingDAO(db),
		accounts,
		custody.NewMock(),
	)
	if err != nil {
		log.Fatalf("create funding service: %v", err)
	}

	kafkaConfig, err := kafka.ConfigFromEnv()
	if err != nil {
		log.Fatalf("load kafka config: %v", err)
	}
	publisher, err := kafka.NewPublisher(kafkaConfig)
	if err != nil {
		log.Fatalf("create kafka publisher: %v", err)
	}
	defer publisher.Close()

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
	marketHandler, err := trade.NewMarketTradeHandler(clickHouseTrades)
	if err != nil {
		log.Fatalf("create market trade handler: %v", err)
	}
	userHandler, err := trade.NewUserTradeHandler(userTrades)
	if err != nil {
		log.Fatalf("create user trade handler: %v", err)
	}

	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var consumers sync.WaitGroup
	consumers.Add(1)
	go func() {
		defer consumers.Done()
		runTradeConsumer(appCtx, "clickhouse", kafkaConfig, kafkaConfig.ClickHouseGroup,
			kafkaConfig.ClickHouseDLQ, marketHandler)
	}()
	if strings.EqualFold(strings.TrimSpace(os.Getenv("EXCHANGE_SOAK_DISABLE_MYSQL_CONSUMER")), "true") {
		logrus.Warn("MySQL user trade consumer disabled for soak environment")
	} else {
		consumers.Add(1)
		go func() {
			defer consumers.Done()
			runTradeConsumer(appCtx, "mysql", kafkaConfig, kafkaConfig.MySQLGroup,
				kafkaConfig.MySQLDLQ, userHandler)
		}()
	}

	accountSequencerReady := make(chan struct{})
	go httpapi.StartServer(
		users,
		accounts,
		authService,
		fundingService,
		accountSequencerReady,
		publisher,
	)
	<-accountSequencerReady
	go retryFundingRequests(appCtx, fundingService)
	time.Sleep(1 * time.Second)

	c := simulator.NewClient()
	if !c.Authenticated() {
		logrus.Warn("market maker disabled: set EXCHANGE_API_KEY or EXCHANGE_ACCESS_TOKEN")
		<-appCtx.Done()
		consumers.Wait()
		return
	}

	cfg := simulator.Config{
		UserID:         8,
		OrderSize:      engine.QtyLots(1_000_000_000),
		MinSpread:      engine.PriceTicks(2_000_000_000),
		MakeInterval:   1 * time.Second,
		SeedOffset:     engine.PriceTicks(4_000_000_000),
		ExchangeClient: c,
		PriceOffset:    engine.PriceTicks(1_000_000_000),
	}
	maker := simulator.NewMarketMaker(cfg)

	maker.Start()

	time.Sleep(2 * time.Second)
	go marketOrderPlacer(c)

	<-appCtx.Done()
	consumers.Wait()
}

func exchangeDataDir() string {
	if value := os.Getenv("EXCHANGE_DATA_DIR"); value != "" {
		return value
	}
	return "data"
}

func retryFundingRequests(ctx context.Context, service *funding.Service) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		processFundingBatch(ctx, service)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func processFundingBatch(ctx context.Context, service *funding.Service) {
	batchCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	report, err := service.ProcessPending(batchCtx, 100)
	if err != nil {
		logrus.WithError(err).WithField("processed", report.Processed).Error("funding reconciliation failed")
		return
	}
	if report.Processed > 0 {
		logrus.WithField("processed", report.Processed).Info("funding reconciliation advanced requests")
	}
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
			monitorCtx, cancelMonitor := context.WithCancel(ctx)
			go kafka.RunLagMonitor(monitorCtx, consumer, kafka.LagMonitorOptions{
				Name:        name,
				Group:       group,
				Warn:        config.LagWarn,
				Critical:    config.LagCritical,
				Interval:    config.LagPollInterval,
				ReadTimeout: config.LagPollInterval,
			})

			err = consumer.Run(ctx)
			cancelMonitor()
			closeErr := consumer.Close()
			if closeErr != nil {
				logrus.WithError(closeErr).WithField("consumer", name).Warn("Close Kafka consumer failed")
			}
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

func marketOrderPlacer(c *simulator.Client) {
	ticker := time.NewTicker(500 * time.Millisecond)

	for {
		randint := rand.Intn(10)
		bid := true
		if randint < 7 {
			bid = false
		}

		order := simulator.PlaceOrderParams{
			UserID: 7,
			Bid:    bid,
			Size:   engine.QtyLots(100_000_000),
		}

		_, err := c.PlaceMarketOrder(&order)
		if err != nil {
			log.Printf("market order failed: %v", err)
		}

		<-ticker.C
	}
}
