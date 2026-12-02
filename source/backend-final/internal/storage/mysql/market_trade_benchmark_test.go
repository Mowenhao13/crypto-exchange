//go:build integration

package mysqlstorage_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/jmoiron/sqlx"
)

const (
	benchmarkMarketRows = 200_000

	benchmarkAggregateQuery = `
		SELECT COUNT(*), SUM(quote_qty)
		FROM market_trades_mysql_benchmark
		WHERE symbol = 'BTCUSDT'
		  AND created_at >= '2026-01-01 00:00:00'
		  AND created_at < '2026-03-01 00:00:00'`

	benchmarkPointQuery = `
		SELECT trade_id, price, qty
		FROM market_trades_mysql_benchmark
		WHERE symbol = 'BTCUSDT'
		  AND created_at >= '2026-01-01 00:00:00'
		  AND created_at < '2026-06-01 00:00:00'
		  AND trade_id = 199999`
)

func BenchmarkMarketTradeQueries(b *testing.B) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	db, err := mysqlstorage.OpenFromEnv(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	setupMarketTradeBenchmark(b, ctx, db)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()
		if _, err := db.ExecContext(cleanupCtx, `DROP TABLE IF EXISTS market_trades_mysql_benchmark`); err != nil {
			b.Errorf("drop benchmark table: %v", err)
		}
	}()

	b.Run("Aggregate", func(b *testing.B) {
		warmupMarketBenchmark(b, ctx, db, benchmarkAggregateQuery, func(row *sql.Row) error {
			var count int64
			var quoteQty string
			return row.Scan(&count, &quoteQty)
		})

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				err := db.QueryRowContext(ctx, benchmarkAggregateQuery).Scan(new(int64), new(string))
				if err != nil {
					b.Error(err)
					return
				}
			}
		})
	})

	b.Run("Point", func(b *testing.B) {
		warmupMarketBenchmark(b, ctx, db, benchmarkPointQuery, func(row *sql.Row) error {
			var tradeID uint64
			var price, qty string
			return row.Scan(&tradeID, &price, &qty)
		})

		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				var tradeID uint64
				var price, qty string
				if err := db.QueryRowContext(ctx, benchmarkPointQuery).Scan(&tradeID, &price, &qty); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}

func setupMarketTradeBenchmark(b *testing.B, ctx context.Context, db *sqlx.DB) {
	b.Helper()

	statements := []string{
		`DROP TABLE IF EXISTS market_trades_mysql_benchmark`,
		`
		CREATE TABLE market_trades_mysql_benchmark (
			trade_id BIGINT UNSIGNED NOT NULL,
			symbol VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			price DECIMAL(38, 8) NOT NULL,
			qty DECIMAL(38, 8) NOT NULL,
			quote_qty DECIMAL(38, 8) NOT NULL,
			maker_order_id BIGINT UNSIGNED NOT NULL,
			taker_order_id BIGINT UNSIGNED NOT NULL,
			aggressor_side ENUM('BUY', 'SELL') NOT NULL,
			created_at DATETIME(6) NOT NULL,
			PRIMARY KEY (trade_id),
			KEY idx_bench_symbol_created_trade_quote (
				symbol,
				created_at,
				trade_id,
				quote_qty
			)
		) ENGINE=InnoDB`,
		`SET SESSION cte_max_recursion_depth = 200000`,
		fmt.Sprintf(`
			INSERT INTO market_trades_mysql_benchmark (
				trade_id,
				symbol,
				price,
				qty,
				quote_qty,
				maker_order_id,
				taker_order_id,
				aggressor_side,
				created_at
			)
			WITH RECURSIVE sequence_numbers (n) AS (
				SELECT 0
				UNION ALL
				SELECT n + 1 FROM sequence_numbers WHERE n < %d
			)
			SELECT
				n + 1,
				IF(MOD(n, 2) = 0, 'BTCUSDT', 'ETHUSDT'),
				100000 + MOD(n, 1000),
				1,
				100000 + MOD(n, 1000),
				n * 2 + 1,
				n * 2 + 2,
				IF(MOD(n, 2) = 0, 'BUY', 'SELL'),
				TIMESTAMP('2026-01-01 00:00:00.000000') + INTERVAL n * 60 SECOND
			FROM sequence_numbers`,
			benchmarkMarketRows-1,
		),
		`ANALYZE TABLE market_trades_mysql_benchmark`,
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			b.Fatalf("setup market trade benchmark: %v", err)
		}
	}
}

func warmupMarketBenchmark(
	b *testing.B,
	ctx context.Context,
	db *sqlx.DB,
	query string,
	scan func(*sql.Row) error,
) {
	b.Helper()
	for i := 0; i < 4; i++ {
		if err := scan(db.QueryRowContext(ctx, query)); err != nil {
			b.Fatalf("warm up benchmark query: %v", err)
		}
	}
}
