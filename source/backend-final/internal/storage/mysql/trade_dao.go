package mysqlstorage

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
	"github.com/jmoiron/sqlx"
)

const insertUserTradesPrefix = `
	INSERT INTO user_trades (
		user_id,
		trade_id,
		order_id,
		symbol,
		side,
		role,
		price,
		qty,
		quote_qty,
		fee,
		fee_asset,
		created_at,
		price_ticks,
		qty_lots,
		quote_units,
		price_scale,
		qty_scale,
		quote_scale,
		scale_version
	) VALUES `

const insertUserTradesSuffix = `
	ON DUPLICATE KEY UPDATE trade_id = trade_id`

// ShardedTradeDAO routes each user fill by user_id. A single database is a
// valid deployment; multiple databases model the future sharded layout.
type ShardedTradeDAO struct {
	shards []*sqlx.DB
}

type storedUserTrade struct {
	UserID       int64  `db:"user_id"`
	TradeID      uint64 `db:"trade_id"`
	OrderID      uint64 `db:"order_id"`
	Symbol       string `db:"symbol"`
	Side         string `db:"side"`
	Role         string `db:"role"`
	PriceTicks   int64  `db:"price_ticks"`
	QtyLots      int64  `db:"qty_lots"`
	QuoteUnits   string `db:"quote_units"`
	PriceScale   uint8  `db:"price_scale"`
	QtyScale     uint8  `db:"qty_scale"`
	QuoteScale   uint8  `db:"quote_scale"`
	ScaleVersion uint32 `db:"scale_version"`
	FeeUnits     string `db:"fee"`
	FeeAsset     string `db:"fee_asset"`
	CreatedAt    int64  `db:"created_at"`
}

type TradeRoleCounts struct {
	Total int
	Maker int
	Taker int
}

func NewShardedTradeDAO(shards ...*sqlx.DB) (*ShardedTradeDAO, error) {
	if len(shards) == 0 {
		return nil, fmt.Errorf("mysql: at least one user trade shard is required")
	}
	for i, shard := range shards {
		if shard == nil {
			return nil, fmt.Errorf("mysql: user trade shard %d is nil", i)
		}
	}
	return &ShardedTradeDAO{shards: shards}, nil
}

func (d *ShardedTradeDAO) InsertUserTrades(ctx context.Context, tradesIn []trade.UserTrade) error {
	if len(tradesIn) == 0 {
		return nil
	}

	type tradeKey struct {
		userID  int64
		tradeID uint64
		orderID uint64
	}
	unique := make([]trade.UserTrade, 0, len(tradesIn))
	seen := make(map[tradeKey]struct{}, len(tradesIn))
	for _, userTrade := range tradesIn {
		key := tradeKey{
			userID:  userTrade.UserID,
			tradeID: userTrade.TradeID,
			orderID: userTrade.OrderID,
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, userTrade)
	}

	grouped := make(map[int][]trade.UserTrade, len(d.shards))
	for _, userTrade := range unique {
		if userTrade.UserID <= 0 ||
			userTrade.TradeID == 0 ||
			userTrade.OrderID == 0 ||
			userTrade.CreatedAt <= 0 {
			return fmt.Errorf("mysql: invalid user trade identity: %+v", userTrade)
		}
		shard := int(uint64(userTrade.UserID) % uint64(len(d.shards)))
		grouped[shard] = append(grouped[shard], userTrade)
	}

	indexes := make([]int, 0, len(grouped))
	for index := range grouped {
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)

	for _, index := range indexes {
		shardTrades := grouped[index]
		placeholders := make([]string, len(shardTrades))
		values := make([]any, 0, len(shardTrades)*19)
		for i, userTrade := range shardTrades {
			placeholders[i] = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
			values = append(values,
				userTrade.UserID,
				userTrade.TradeID,
				userTrade.OrderID,
				userTrade.Symbol,
				userTrade.Side,
				userTrade.Role,
				fixedpoint.FormatInt64(int64(userTrade.PriceTicks), userTrade.PriceScale),
				fixedpoint.FormatInt64(int64(userTrade.QtyLots), userTrade.QtyScale),
				fixedpoint.FormatInt64(int64(userTrade.QuoteUnits), userTrade.QuoteScale),
				userTrade.FeeUnits,
				userTrade.FeeAsset,
				userTrade.CreatedAt,
				int64(userTrade.PriceTicks),
				int64(userTrade.QtyLots),
				strconv.FormatInt(int64(userTrade.QuoteUnits), 10),
				userTrade.PriceScale,
				userTrade.QtyScale,
				userTrade.QuoteScale,
				userTrade.ScaleVersion,
			)
		}
		query := insertUserTradesPrefix + strings.Join(placeholders, ",") + insertUserTradesSuffix
		if err := withTransaction(ctx, d.shards[index], func(tx *sqlx.Tx) error {
			if _, err := tx.ExecContext(ctx, query, values...); err != nil {
				return err
			}
			return verifyStoredUserTrades(ctx, tx, shardTrades)
		}); err != nil {
			return fmt.Errorf("mysql: insert user trades into shard %d: %w", index, err)
		}
	}
	return nil
}

func (d *ShardedTradeDAO) ShardCount() int {
	return len(d.shards)
}

func (d *ShardedTradeDAO) TradeRoleCounts(
	ctx context.Context,
	tradeIDs []uint64,
) (map[uint64]TradeRoleCounts, error) {
	result := make(map[uint64]TradeRoleCounts, len(tradeIDs))
	if len(tradeIDs) == 0 {
		return result, nil
	}
	const chunkSize = 1_000
	for _, shard := range d.shards {
		for start := 0; start < len(tradeIDs); start += chunkSize {
			end := start + chunkSize
			if end > len(tradeIDs) {
				end = len(tradeIDs)
			}
			chunk := tradeIDs[start:end]
			placeholders := make([]string, len(chunk))
			args := make([]any, len(chunk))
			for i, tradeID := range chunk {
				placeholders[i] = "?"
				args[i] = tradeID
			}
			var rows []struct {
				TradeID uint64 `db:"trade_id"`
				Total   int    `db:"total"`
				Maker   int    `db:"maker"`
				Taker   int    `db:"taker"`
			}
			query := `
				SELECT
					trade_id,
					COUNT(*) AS total,
					SUM(role = 'MAKER') AS maker,
					SUM(role = 'TAKER') AS taker
				FROM user_trades
				WHERE trade_id IN (` + strings.Join(placeholders, ",") + `)
				GROUP BY trade_id`
			if err := shard.SelectContext(ctx, &rows, query, args...); err != nil {
				return nil, fmt.Errorf("mysql: query trade completeness: %w", err)
			}
			for _, row := range rows {
				counts := result[row.TradeID]
				counts.Total += row.Total
				counts.Maker += row.Maker
				counts.Taker += row.Taker
				result[row.TradeID] = counts
			}
		}
	}
	return result, nil
}

func verifyStoredUserTrades(
	ctx context.Context,
	tx *sqlx.Tx,
	expected []trade.UserTrade,
) error {
	if len(expected) == 0 {
		return nil
	}
	placeholders := make([]string, len(expected))
	args := make([]any, 0, len(expected)*2)
	for i, userTrade := range expected {
		placeholders[i] = "(?, ?)"
		args = append(args, userTrade.UserID, userTrade.OrderID)
	}
	query := `
		SELECT
			user_id,
			trade_id,
			order_id,
			symbol,
			side,
			role,
			fee,
			fee_asset,
			created_at,
			price_ticks,
			qty_lots,
			quote_units,
			price_scale,
			qty_scale,
			quote_scale,
			scale_version
		FROM user_trades
		WHERE (user_id, order_id) IN (` + strings.Join(placeholders, ",") + `)
		FOR UPDATE`
	var rows []storedUserTrade
	if err := tx.SelectContext(ctx, &rows, query, args...); err != nil {
		return err
	}
	stored := make(map[tradeIdentity]storedUserTrade, len(rows))
	for _, row := range rows {
		stored[tradeIdentity{userID: row.UserID, tradeID: row.TradeID, orderID: row.OrderID}] = row
	}
	for _, expectedTrade := range expected {
		key := tradeIdentity{
			userID:  expectedTrade.UserID,
			tradeID: expectedTrade.TradeID,
			orderID: expectedTrade.OrderID,
		}
		row, exists := stored[key]
		if !exists || !matchesStoredUserTrade(row, expectedTrade) {
			return fmt.Errorf(
				"%w: user_id=%d trade_id=%d order_id=%d",
				trade.ErrIdempotencyConflict,
				expectedTrade.UserID,
				expectedTrade.TradeID,
				expectedTrade.OrderID,
			)
		}
	}
	return nil
}

type tradeIdentity struct {
	userID  int64
	tradeID uint64
	orderID uint64
}

func matchesStoredUserTrade(row storedUserTrade, expected trade.UserTrade) bool {
	return row.Symbol == expected.Symbol &&
		row.Side == string(expected.Side) &&
		row.Role == string(expected.Role) &&
		row.PriceTicks == int64(expected.PriceTicks) &&
		row.QtyLots == int64(expected.QtyLots) &&
		decimalEqual(row.QuoteUnits, strconv.FormatInt(int64(expected.QuoteUnits), 10)) &&
		row.PriceScale == expected.PriceScale &&
		row.QtyScale == expected.QtyScale &&
		row.QuoteScale == expected.QuoteScale &&
		row.ScaleVersion == expected.ScaleVersion &&
		decimalEqual(row.FeeUnits, expected.FeeUnits) &&
		row.FeeAsset == expected.FeeAsset &&
		row.CreatedAt == expected.CreatedAt
}

func decimalEqual(left, right string) bool {
	leftRat, leftOK := new(big.Rat).SetString(left)
	rightRat, rightOK := new(big.Rat).SetString(right)
	return leftOK && rightOK && leftRat.Cmp(rightRat) == 0
}
