//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
	clickhousestorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/clickhouse"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
	"github.com/jmoiron/sqlx"
)

func TestKafkaPipelinePersistsBothStoresIdempotently(t *testing.T) {
	kafkaConfig, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	clickHouseConfig, err := clickhousestorage.ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	clickHouseDAO, err := clickhousestorage.NewTradeDAO(clickHouseConfig)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	mysqlDB, err := mysqlstorage.OpenFromEnv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer mysqlDB.Close()
	mysqlDAO, err := mysqlstorage.NewShardedTradeDAO(mysqlDB)
	if err != nil {
		t.Fatal(err)
	}

	marketHandler, err := trade.NewMarketTradeHandler(clickHouseDAO)
	if err != nil {
		t.Fatal(err)
	}
	userHandler, err := trade.NewUserTradeHandler(mysqlDAO)
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := NewPublisher(kafkaConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()

	tradeID := uint64(time.Now().UnixNano())
	engineEvent := engine.Event{
		Sequence:     1,
		Market:       "BTC",
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
		Kind:         engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID: tradeID,
			AskOrder: engine.OrderSnapshot{
				ID:           8201,
				UserID:       7,
				Price:        10000012500000,
				Size:         0,
				OriginalSize: 50000000,
				FilledSize:   50000000,
				Status:       engine.OrderStatusFilled,
			},
			BidOrder: engine.OrderSnapshot{
				ID:           8202,
				UserID:       8,
				Price:        10000012500000,
				Size:         0,
				OriginalSize: 50000000,
				FilledSize:   50000000,
				Status:       engine.OrderStatusFilled,
				Bid:          true,
			},
			Size:         50000000,
			Price:        10000012500000,
			QuoteUnits:   50000062500,
			AggressorBid: true,
			Timestamp:    time.Now().UTC().UnixMilli(),
		},
	}
	defer cleanupPipelineRows(t, clickHouseConfig, mysqlDB, tradeID)

	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	clickHouseConsumer, stopClickHouse, clickHouseDone := startIntegrationConsumer(
		t,
		ctx,
		kafkaConfig,
		kafkaConfig.ClickHouseGroup+"-pipeline-"+suffix,
		kafkaConfig.ClickHouseDLQ,
		marketHandler,
	)
	mysqlConsumer, stopMySQL, mysqlDone := startIntegrationConsumer(
		t,
		ctx,
		kafkaConfig,
		kafkaConfig.MySQLGroup+"-pipeline-"+suffix,
		kafkaConfig.MySQLDLQ,
		userHandler,
	)
	defer stopIntegrationConsumer(t, clickHouseConsumer, stopClickHouse, clickHouseDone)
	defer stopIntegrationConsumer(t, mysqlConsumer, stopMySQL, mysqlDone)

	source, err := outbox.Open(t.TempDir(), outbox.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	dispatcher, err := NewDispatcher("BTC", source, publisher, DispatcherOptions{
		CursorName:    "pipeline-integration",
		FlushInterval: 20 * time.Millisecond,
		PollInterval:  5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	dispatchCtx, stopDispatcher := context.WithCancel(ctx)
	dispatcherDone := make(chan error, 1)
	go func() {
		dispatcherDone <- dispatcher.Run(dispatchCtx)
	}()
	defer func() {
		stopDispatcher()
		if err := <-dispatcherDone; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("dispatcher stopped: %v", err)
		}
	}()

	if _, err := source.AppendBatch([]engine.Event{engineEvent, engineEvent}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(30 * time.Second)
	complete := false
	for time.Now().Before(deadline) {
		mysqlCount, mysqlErr := countMySQLUserTrades(ctx, mysqlDB, tradeID)
		clickHouseCount, clickHouseErr := countClickHouseMarketTrades(
			ctx,
			clickHouseConfig,
			tradeID,
		)
		if mysqlErr == nil && clickHouseErr == nil && mysqlCount == 2 && clickHouseCount == 1 {
			complete = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !complete {
		mysqlCount, _ := countMySQLUserTrades(ctx, mysqlDB, tradeID)
		clickHouseCount, _ := countClickHouseMarketTrades(ctx, clickHouseConfig, tradeID)
		t.Fatalf("rows after redelivery: mysql=%d clickhouse=%d", mysqlCount, clickHouseCount)
	}

	conflicting := engineEvent
	conflicting.Sequence = 2
	conflicting.Trade.AskOrder.Price = 10000100000000
	conflicting.Trade.BidOrder.Price = 10000100000000
	conflicting.Trade.Price = 10000100000000
	conflicting.Trade.QuoteUnits = 50000500000
	if _, err := source.Append(conflicting); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if mysqlConsumer.Stats().DLQ > 0 {
			mysqlCount, err := countMySQLUserTrades(ctx, mysqlDB, tradeID)
			if err != nil {
				t.Fatal(err)
			}
			if mysqlCount != 2 {
				t.Fatalf("MySQL rows after conflict = %d, want 2", mysqlCount)
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	mysqlCount, _ := countMySQLUserTrades(ctx, mysqlDB, tradeID)
	t.Fatalf("MySQL conflict was not sent to DLQ; rows=%d", mysqlCount)
}

func countMySQLUserTrades(ctx context.Context, db *sqlx.DB, tradeID uint64) (int, error) {
	var count int
	err := db.GetContext(ctx, &count, `SELECT COUNT(*) FROM user_trades WHERE trade_id = ?`, tradeID)
	return count, err
}

func countClickHouseMarketTrades(
	ctx context.Context,
	config clickhousestorage.Config,
	tradeID uint64,
) (int, error) {
	query := fmt.Sprintf(
		"SELECT count() FROM `%s`.market_trades FINAL WHERE trade_id = %d",
		config.Database,
		tradeID,
	)
	body, err := executeClickHouseQuery(ctx, config, query)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(body))
}

func cleanupPipelineRows(
	t *testing.T,
	clickHouseConfig clickhousestorage.Config,
	mysqlDB *sqlx.DB,
	tradeID uint64,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, _ = mysqlDB.ExecContext(ctx, `DELETE FROM user_trades WHERE trade_id = ?`, tradeID)
	_, _ = executeClickHouseQuery(
		ctx,
		clickHouseConfig,
		fmt.Sprintf(
			"ALTER TABLE `%s`.market_trades DELETE WHERE trade_id = %d SETTINGS mutations_sync = 1",
			clickHouseConfig.Database,
			tradeID,
		),
	)
}

func executeClickHouseQuery(
	ctx context.Context,
	config clickhousestorage.Config,
	query string,
) (string, error) {
	endpoint, err := url.Parse(config.URL)
	if err != nil {
		return "", err
	}
	params := endpoint.Query()
	params.Set("query", query)
	endpoint.RawQuery = params.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), nil)
	if err != nil {
		return "", err
	}
	request.SetBasicAuth(config.User, config.Password)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return "", fmt.Errorf("ClickHouse status=%d body=%s", response.StatusCode, body)
	}
	return string(body), nil
}
