//go:build integration

package clickhousestorage

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
)

func TestTradeDAOIdempotentlyWritesClickHouse(t *testing.T) {
	config, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	dao, err := NewTradeDAO(config)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tradeID := uint64(time.Now().UnixNano())
	marketTrade := trade.MarketTrade{
		TradeID:      tradeID,
		Symbol:       "BTCUSDT",
		PriceTicks:   10_000_012_500_000,
		QtyLots:      50_000_000,
		QuoteUnits:   50_000_062_500,
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
		MakerOrderID: 8001,
		TakerOrderID: 8002,
		Aggressor:    trade.SideBuy,
		CreatedAt:    time.Now().UTC().Truncate(time.Microsecond),
	}
	if err := dao.InsertMarketTrades(ctx, []trade.MarketTrade{marketTrade}); err != nil {
		t.Fatal(err)
	}
	if err := dao.InsertMarketTrades(ctx, []trade.MarketTrade{marketTrade}); err != nil {
		t.Fatal(err)
	}

	count, err := queryCount(ctx, config, fmt.Sprintf(
		"SELECT count() FROM %s.market_trades FINAL WHERE trade_id = %d",
		"`"+config.Database+"`",
		tradeID,
	))
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("ClickHouse rows = %d, want 1", count)
	}
	ids, err := dao.RecentTradeIDs(ctx, time.Hour, 100)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, id := range ids {
		if id == tradeID {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("recent trade IDs do not contain %d", tradeID)
	}

	if _, err := executeQuery(ctx, config, fmt.Sprintf(
		"ALTER TABLE %s.market_trades DELETE WHERE trade_id = %d SETTINGS mutations_sync = 1",
		"`"+config.Database+"`",
		tradeID,
	)); err != nil {
		t.Fatal(err)
	}
}

func queryCount(ctx context.Context, config Config, query string) (uint64, error) {
	body, err := executeQuery(ctx, config, query)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(body), 10, 64)
}

func executeQuery(ctx context.Context, config Config, query string) (string, error) {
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
