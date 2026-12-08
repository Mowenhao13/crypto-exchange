package clickhousestorage

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
)

func TestTradeDAOInsertsJSONEachRowBatch(t *testing.T) {
	var (
		gotQuery string
		gotBody  string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query().Get("query")
		body, _ := io.ReadAll(r.Body)
		gotBody = string(body)
		if user, password, ok := r.BasicAuth(); !ok || user != "exchange" || password != "secret" {
			t.Errorf("unexpected basic auth: %q", user)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	dao, err := NewTradeDAO(Config{
		URL:      server.URL,
		Database: "crypto_exchange",
		User:     "exchange",
		Password: "secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	err = dao.InsertMarketTrades(context.Background(), []trade.MarketTrade{
		{
			TradeID:      9001,
			Symbol:       "BTCUSDT",
			PriceTicks:   10_000_012_500_000,
			QtyLots:      50_000_000,
			QuoteUnits:   50_000_062_500,
			PriceScale:   8,
			QtyScale:     8,
			QuoteScale:   6,
			ScaleVersion: 1,
			MakerOrderID: 11,
			TakerOrderID: 12,
			Aggressor:    trade.SideBuy,
			CreatedAt:    time.Date(2026, 12, 2, 0, 0, 0, 123456000, time.UTC),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(gotQuery, "INSERT INTO `crypto_exchange`.market_trades") {
		t.Fatalf("unexpected query: %s", gotQuery)
	}
	if !strings.Contains(gotBody, `"trade_id":9001`) ||
		!strings.Contains(gotBody, `"price_ticks":10000012500000`) ||
		!strings.Contains(gotBody, `"quote_units":50000062500`) ||
		!strings.Contains(gotBody, `"created_at":"2026-12-02 00:00:00.123456"`) {
		t.Fatalf("unexpected body: %s", gotBody)
	}
}

func TestConfigFromEnvBuildsHTTPURL(t *testing.T) {
	t.Setenv("CLICKHOUSE_URL", "")
	t.Setenv("CLICKHOUSE_HOST", "localhost")
	t.Setenv("CLICKHOUSE_HTTP_PORT", "18123")
	t.Setenv("CLICKHOUSE_DATABASE", "crypto_exchange")
	t.Setenv("CLICKHOUSE_USER", "exchange")
	t.Setenv("CLICKHOUSE_PASSWORD", "secret")

	config, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if config.URL != "http://localhost:18123" {
		t.Fatalf("URL = %s", config.URL)
	}
}
