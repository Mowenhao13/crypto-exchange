//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
)

type collectingHandler struct {
	tradeID uint64
	found   chan trade.Event
}

type failingTradeHandler struct {
	tradeID uint64
}

func (h *failingTradeHandler) HandleBatch(_ context.Context, events []trade.Event) error {
	for _, event := range events {
		if event.TradeID == h.tradeID {
			return fmt.Errorf("forced failure for trade %d", event.TradeID)
		}
	}
	return nil
}

func (h *collectingHandler) HandleBatch(_ context.Context, events []trade.Event) error {
	for _, event := range events {
		if event.TradeID == h.tradeID {
			select {
			case h.found <- event:
			default:
			}
		}
	}
	return nil
}

func TestKafkaIndependentConsumerGroups(t *testing.T) {
	config, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := NewPublisher(config)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tradeID := uint64(time.Now().UnixNano())
	event := trade.Event{
		Version:       trade.EventVersion,
		TradeID:       tradeID,
		Symbol:        "BTCUSDT",
		Price:         "100000.12500000",
		Qty:           "0.50000000",
		QuoteQty:      "50000.06250000",
		MakerUserID:   7,
		MakerOrderID:  8001,
		TakerUserID:   8,
		TakerOrderID:  8002,
		AggressorSide: trade.SideBuy,
		CreatedAt:     time.Now().UTC().UnixMicro(),
	}

	suffix := strconv.FormatInt(time.Now().UnixNano(), 10)
	clickHouseHandler := &collectingHandler{tradeID: tradeID, found: make(chan trade.Event, 1)}
	mysqlHandler := &collectingHandler{tradeID: tradeID, found: make(chan trade.Event, 1)}
	clickHouseConsumer, stopClickHouse, clickHouseDone := startIntegrationConsumer(
		t,
		ctx,
		config,
		config.ClickHouseGroup+"-integration-"+suffix,
		config.ClickHouseDLQ,
		clickHouseHandler,
	)
	mysqlConsumer, stopMySQL, mysqlDone := startIntegrationConsumer(
		t,
		ctx,
		config,
		config.MySQLGroup+"-integration-"+suffix,
		config.MySQLDLQ,
		mysqlHandler,
	)
	defer stopIntegrationConsumer(t, clickHouseConsumer, stopClickHouse, clickHouseDone)
	defer stopIntegrationConsumer(t, mysqlConsumer, stopMySQL, mysqlDone)

	if err := publisher.Publish(ctx, []trade.Event{event}); err != nil {
		t.Fatal(err)
	}
	waitForKafkaEvent(t, clickHouseHandler.found, tradeID)
	waitForKafkaEvent(t, mysqlHandler.found, tradeID)
	waitForConsumerLag(t, clickHouseConsumer)
	waitForConsumerLag(t, mysqlConsumer)
}

func TestKafkaConsumerWritesPoisonTradeToDLQ(t *testing.T) {
	config, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	config.ConsumerMaxRetries = 0
	publisher, err := NewPublisher(config)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tradeID := uint64(time.Now().UnixNano())
	event := trade.Event{
		Version:       trade.EventVersion,
		TradeID:       tradeID,
		Symbol:        "ETHUSDT",
		Price:         "3000.25000000",
		Qty:           "1.00000000",
		QuoteQty:      "3000.25000000",
		MakerUserID:   7,
		MakerOrderID:  8101,
		TakerUserID:   8,
		TakerOrderID:  8102,
		AggressorSide: trade.SideBuy,
		CreatedAt:     time.Now().UTC().UnixMicro(),
	}

	group := config.MySQLGroup + "-dlq-integration-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	handler := &failingTradeHandler{tradeID: tradeID}
	consumer, stop, done := startIntegrationConsumer(t, ctx, config, group, config.MySQLDLQ, handler)
	defer stopIntegrationConsumer(t, consumer, stop, done)

	if err := publisher.Publish(ctx, []trade.Event{event}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if consumer.Stats().DLQ > 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("consumer DLQ count = %d", consumer.Stats().DLQ)
}

func startIntegrationConsumer(
	t *testing.T,
	ctx context.Context,
	config Config,
	group string,
	dlqTopic string,
	handler BatchHandler,
) (*Consumer, context.CancelFunc, <-chan error) {
	t.Helper()
	consumer, err := NewConsumer(
		fmt.Sprintf("integration-%s", group),
		config,
		group,
		config.TradeTopic,
		dlqTopic,
		handler,
	)
	if err != nil {
		t.Fatal(err)
	}
	consumerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- consumer.Run(consumerCtx)
	}()
	return consumer, cancel, done
}

func stopIntegrationConsumer(
	t *testing.T,
	consumer *Consumer,
	cancel context.CancelFunc,
	done <-chan error,
) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("consumer stopped: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("consumer did not stop")
	}
	if err := consumer.Close(); err != nil {
		t.Errorf("close consumer: %v", err)
	}
}

func waitForKafkaEvent(t *testing.T, found <-chan trade.Event, tradeID uint64) {
	t.Helper()
	select {
	case event := <-found:
		if event.TradeID != tradeID {
			t.Fatalf("trade ID = %d, want %d", event.TradeID, tradeID)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("timed out waiting for trade %d", tradeID)
	}
}

func waitForConsumerLag(t *testing.T, consumer *Consumer) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var (
		lastLag int64
		lastErr error
	)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		lastLag, lastErr = consumer.ReadLag(ctx)
		cancel()
		if lastErr == nil && lastLag == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("consumer lag = %d, err=%v", lastLag, lastErr)
}
