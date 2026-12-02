package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	clickhousestorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/clickhouse"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	lookback, err := durationFromEnv("TRADE_RECONCILE_LOOKBACK", 24*time.Hour)
	if err != nil {
		log.Fatal(err)
	}
	limit, err := intFromEnv("TRADE_RECONCILE_LIMIT", 10_000)
	if err != nil {
		log.Fatal(err)
	}

	mysqlDB, err := mysqlstorage.OpenFromEnv(ctx)
	if err != nil {
		log.Fatalf("open mysql: %v", err)
	}
	defer mysqlDB.Close()
	mysqlTrades, err := mysqlstorage.NewShardedTradeDAO(mysqlDB)
	if err != nil {
		log.Fatal(err)
	}

	clickHouseConfig, err := clickhousestorage.ConfigFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	clickHouseTrades, err := clickhousestorage.NewTradeDAO(clickHouseConfig)
	if err != nil {
		log.Fatal(err)
	}

	tradeIDs, err := clickHouseTrades.RecentTradeIDs(ctx, lookback, limit)
	if err != nil {
		log.Fatal(err)
	}
	counts, err := mysqlTrades.TradeRoleCounts(ctx, tradeIDs)
	if err != nil {
		log.Fatal(err)
	}

	incomplete := 0
	for _, tradeID := range tradeIDs {
		count := counts[tradeID]
		if count.Total == 2 && count.Maker == 1 && count.Taker == 1 {
			continue
		}
		incomplete++
		log.Printf(
			"incomplete trade_id=%d total=%d maker=%d taker=%d",
			tradeID,
			count.Total,
			count.Maker,
			count.Taker,
		)
	}
	if incomplete > 0 {
		log.Printf("reconcile failed: checked=%d incomplete=%d", len(tradeIDs), incomplete)
		os.Exit(1)
	}
	log.Printf("reconcile passed: checked=%d lookback=%s", len(tradeIDs), lookback)
}

func durationFromEnv(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}
	return parsed, nil
}

func intFromEnv(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}
	return parsed, nil
}
