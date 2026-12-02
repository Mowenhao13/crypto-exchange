package clickhousestorage

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func (d *TradeDAO) RecentTradeIDs(
	ctx context.Context,
	lookback time.Duration,
	limit int,
) ([]uint64, error) {
	if lookback <= 0 || limit <= 0 || limit > 100_000 {
		return nil, fmt.Errorf("clickhouse: invalid reconcile window or limit")
	}
	database, err := safeIdentifier(d.config.Database)
	if err != nil {
		return nil, err
	}
	since := time.Now().UTC().Add(-lookback).Format("2006-01-02 15:04:05.000000")
	query := fmt.Sprintf(`
		SELECT toString(trade_id)
		FROM %s.market_trades FINAL
		WHERE created_at >= toDateTime64('%s', 6, 'UTC')
		ORDER BY created_at DESC
		LIMIT %d
		FORMAT TabSeparated`, database, since, limit)

	endpoint, err := url.Parse(d.config.URL)
	if err != nil {
		return nil, err
	}
	params := endpoint.Query()
	params.Set("query", query)
	endpoint.RawQuery = params.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	request.SetBasicAuth(d.config.User, d.config.Password)
	response, err := d.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: query recent trades: %w", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf(
			"clickhouse: query recent trades status=%d body=%s",
			response.StatusCode,
			strings.TrimSpace(string(body)),
		)
	}
	lines := strings.Split(strings.TrimSpace(string(body)), "\n")
	if len(lines) == 1 && lines[0] == "" {
		return nil, nil
	}
	ids := make([]uint64, 0, len(lines))
	for _, line := range lines {
		id, err := strconv.ParseUint(strings.TrimSpace(line), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: parse reconcile trade ID: %w", err)
		}
		ids = append(ids, id)
	}
	return ids, nil
}
