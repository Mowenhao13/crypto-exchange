package clickhousestorage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
)

type TradeDAO struct {
	config Config
	client *http.Client
}

type marketTradeJSON struct {
	TradeID      uint64      `json:"trade_id"`
	Symbol       string      `json:"symbol"`
	PriceTicks   int64       `json:"price_ticks"`
	QtyLots      int64       `json:"qty_lots"`
	QuoteUnits   json.Number `json:"quote_units"`
	PriceScale   uint8       `json:"price_scale"`
	QtyScale     uint8       `json:"qty_scale"`
	QuoteScale   uint8       `json:"quote_scale"`
	ScaleVersion uint32      `json:"scale_version"`
	MakerOrderID uint64      `json:"maker_order_id"`
	TakerOrderID uint64      `json:"taker_order_id"`
	Aggressor    trade.Side  `json:"aggressor_side"`
	CreatedAt    string      `json:"created_at"`
}

func NewTradeDAO(config Config) (*TradeDAO, error) {
	if config.Database == "" || config.User == "" {
		return nil, fmt.Errorf("clickhouse: database and user are required")
	}
	timeout := config.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &TradeDAO{
		config: config,
		client: &http.Client{Timeout: timeout},
	}, nil
}

func (d *TradeDAO) InsertMarketTrades(ctx context.Context, tradesIn []trade.MarketTrade) error {
	if len(tradesIn) == 0 {
		return nil
	}
	database, err := safeIdentifier(d.config.Database)
	if err != nil {
		return err
	}

	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	for _, marketTrade := range tradesIn {
		row := marketTradeJSON{
			TradeID:      marketTrade.TradeID,
			Symbol:       marketTrade.Symbol,
			PriceTicks:   int64(marketTrade.PriceTicks),
			QtyLots:      int64(marketTrade.QtyLots),
			QuoteUnits:   json.Number(strconv.FormatInt(int64(marketTrade.QuoteUnits), 10)),
			PriceScale:   marketTrade.PriceScale,
			QtyScale:     marketTrade.QtyScale,
			QuoteScale:   marketTrade.QuoteScale,
			ScaleVersion: marketTrade.ScaleVersion,
			MakerOrderID: marketTrade.MakerOrderID,
			TakerOrderID: marketTrade.TakerOrderID,
			Aggressor:    marketTrade.Aggressor,
			CreatedAt:    marketTrade.CreatedAt.UTC().Format("2006-01-02 15:04:05.000000"),
		}
		if err := encoder.Encode(row); err != nil {
			return fmt.Errorf("clickhouse: encode market trade %d: %w", marketTrade.TradeID, err)
		}
	}

	query := fmt.Sprintf(`
		INSERT INTO %s.market_trades (
			trade_id,
			symbol,
			price_ticks,
			qty_lots,
			quote_units,
			price_scale,
			qty_scale,
			quote_scale,
			scale_version,
			maker_order_id,
			taker_order_id,
			aggressor_side,
			created_at
		) FORMAT JSONEachRow`, database)
	endpoint, err := url.Parse(d.config.URL)
	if err != nil {
		return fmt.Errorf("clickhouse: parse URL: %w", err)
	}
	params := endpoint.Query()
	params.Set("query", query)
	params.Set("date_time_input_format", "best_effort")
	endpoint.RawQuery = params.Encode()

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), &body)
	if err != nil {
		return fmt.Errorf("clickhouse: create insert request: %w", err)
	}
	request.SetBasicAuth(d.config.User, d.config.Password)
	request.Header.Set("Content-Type", "application/x-ndjson")

	response, err := d.client.Do(request)
	if err != nil {
		return fmt.Errorf("clickhouse: insert market trades: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
		return fmt.Errorf(
			"clickhouse: insert market trades status=%d body=%s",
			response.StatusCode,
			strings.TrimSpace(string(message)),
		)
	}
	return nil
}

func safeIdentifier(value string) (string, error) {
	if value == "" || len(value) > 64 {
		return "", fmt.Errorf("clickhouse: invalid identifier %q", value)
	}
	for _, char := range value {
		if (char < 'a' || char > 'z') &&
			(char < 'A' || char > 'Z') &&
			(char < '0' || char > '9') &&
			char != '_' {
			return "", fmt.Errorf("clickhouse: invalid identifier %q", value)
		}
	}
	return "`" + value + "`", nil
}
