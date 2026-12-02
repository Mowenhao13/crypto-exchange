//go:build integration

package mysqlstorage_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

const (
	defaultBenchmarkMarketRows = 200_000
	defaultBenchmarkChunkRows  = 1_000_000
	benchmarkDateSpanSeconds   = 90 * 24 * 60 * 60

	benchmarkAggregateQuery = `
		SELECT COUNT(*), SUM(quote_qty)
		FROM market_trades_mysql_benchmark
		WHERE symbol = 'BTCUSDT'
		  AND created_at >= '2026-01-01 00:00:00'
		  AND created_at < '2026-03-01 00:00:00'`
)

func BenchmarkMarketTradeQueries(b *testing.B) {
	rows, err := intFromEnv("MARKET_BENCHMARK_ROWS", defaultBenchmarkMarketRows)
	if err != nil {
		b.Fatal(err)
	}
	chunkRows, err := intFromEnv("MARKET_BENCHMARK_CHUNK_ROWS", defaultBenchmarkChunkRows)
	if err != nil {
		b.Fatal(err)
	}
	timeout, err := durationFromEnv("MARKET_BENCHMARK_TIMEOUT", 4*time.Hour)
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	db, err := openBenchmarkDB(ctx, timeout)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	setupMarketTradeBenchmark(b, ctx, db, rows, chunkRows)
	defer cleanupMarketTradeBenchmark(b, db)

	pointQuery := fmt.Sprintf(`
		SELECT trade_id, price, qty
		FROM market_trades_mysql_benchmark
		WHERE symbol = 'BTCUSDT'
		  AND created_at >= '2026-01-01 00:00:00'
		  AND created_at < '2026-06-01 00:00:00'
		  AND trade_id = %d`, rows-1)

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
		warmupMarketBenchmark(b, ctx, db, pointQuery, func(row *sql.Row) error {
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
				if err := db.QueryRowContext(ctx, pointQuery).Scan(&tradeID, &price, &qty); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}

func openBenchmarkDB(ctx context.Context, timeout time.Duration) (*sqlx.DB, error) {
	config, err := mysqlstorage.ConfigFromEnv()
	if err != nil {
		return nil, err
	}
	parsed, err := mysql.ParseDSN(config.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse MySQL DSN: %w", err)
	}
	parsed.Timeout = 30 * time.Second
	parsed.ReadTimeout = timeout
	parsed.WriteTimeout = timeout
	db, err := sqlx.ConnectContext(ctx, "mysql", parsed.FormatDSN())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	return db, nil
}

func setupMarketTradeBenchmark(
	b *testing.B,
	ctx context.Context,
	db *sqlx.DB,
	rows int,
	chunkRows int,
) {
	b.Helper()
	if rows < 100 {
		b.Fatalf("benchmark rows must be at least 100")
	}
	if chunkRows < 1 || chunkRows > 1_000_000 {
		b.Fatalf("benchmark chunk rows must be between 1 and 1000000")
	}
	b.Logf("building MySQL benchmark: rows=%d chunk_rows=%d", rows, chunkRows)
	cleanupMarketTradeBenchmark(b, db)

	setupStarted := time.Now()
	for _, statement := range []string{
		`
		CREATE TABLE market_benchmark_digits (
			digit TINYINT PRIMARY KEY
		) ENGINE=InnoDB`,
		`INSERT INTO market_benchmark_digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)`,
		`
		CREATE TABLE market_benchmark_numbers (
			n INT PRIMARY KEY
		) ENGINE=InnoDB`,
		`
		INSERT INTO market_benchmark_numbers (n)
		SELECT
			a.digit +
			b.digit * 10 +
			c.digit * 100 +
			d.digit * 1000 +
			e.digit * 10000 +
			f.digit * 100000
		FROM market_benchmark_digits a
		CROSS JOIN market_benchmark_digits b
		CROSS JOIN market_benchmark_digits c
		CROSS JOIN market_benchmark_digits d
		CROSS JOIN market_benchmark_digits e
		CROSS JOIN market_benchmark_digits f`,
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
			PRIMARY KEY (trade_id)
		) ENGINE=InnoDB`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			b.Fatalf("prepare benchmark helpers: %v", err)
		}
	}
	b.Logf("helper tables ready in %s", time.Since(setupStarted).Round(time.Millisecond))

	loadStarted := time.Now()
	for start := 0; start < rows; start += chunkRows {
		chunk := chunkRows
		if remaining := rows - start; remaining < chunk {
			chunk = remaining
		}
		statement := fmt.Sprintf(`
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
			SELECT
				%d + n + 1,
				IF(MOD(%d + n, 2) = 0, 'BTCUSDT', 'ETHUSDT'),
				100000 + MOD(n, 1000),
				1,
				100000 + MOD(n, 1000),
				(%d + n) * 2 + 1,
				(%d + n) * 2 + 2,
				IF(MOD(%d + n, 2) = 0, 'BUY', 'SELL'),
				TIMESTAMP('2026-01-01 00:00:00.000000') +
					INTERVAL MOD(%d + n, %d) SECOND
			FROM market_benchmark_numbers
			WHERE n < %d`,
			start,
			start,
			start,
			start,
			start,
			start,
			benchmarkDateSpanSeconds,
			chunk,
		)
		if _, err := db.ExecContext(ctx, statement); err != nil {
			b.Fatalf("load benchmark rows at %d: %v", start, err)
		}
		if (start/chunkRows)%10 == 0 || start+chunk >= rows {
			b.Logf(
				"loaded %d/%d rows in %s",
				start+chunk,
				rows,
				time.Since(loadStarted).Round(time.Second),
			)
		}
	}
	b.Logf("data load complete in %s", time.Since(loadStarted).Round(time.Second))

	indexStarted := time.Now()
	if _, err := db.ExecContext(ctx, `
		ALTER TABLE market_trades_mysql_benchmark
		ADD KEY idx_bench_symbol_created_trade_quote (
			symbol,
			created_at,
			trade_id,
			quote_qty
		)`); err != nil {
		b.Fatalf("build covering index: %v", err)
	}
	b.Logf("covering index complete in %s", time.Since(indexStarted).Round(time.Second))
	if _, err := db.ExecContext(ctx, `ANALYZE TABLE market_trades_mysql_benchmark`); err != nil {
		b.Fatalf("analyze benchmark table: %v", err)
	}

	var stats struct {
		TableRows  uint64 `db:"table_rows"`
		DataBytes  uint64 `db:"data_length"`
		IndexBytes uint64 `db:"index_length"`
	}
	if err := db.QueryRowContext(ctx, `
		SELECT
			table_rows,
			data_length,
			index_length
		FROM information_schema.tables
		WHERE table_schema = DATABASE()
		  AND table_name = 'market_trades_mysql_benchmark'`).
		Scan(&stats.TableRows, &stats.DataBytes, &stats.IndexBytes); err != nil {
		b.Fatalf("read benchmark table stats: %v", err)
	}
	b.Logf(
		"table ready: rows=%d data=%s index=%s",
		stats.TableRows,
		humanBytes(stats.DataBytes),
		humanBytes(stats.IndexBytes),
	)
}

func cleanupMarketTradeBenchmark(b *testing.B, db *sqlx.DB) {
	b.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	for _, table := range []string{
		"market_trades_mysql_benchmark",
		"market_benchmark_numbers",
		"market_benchmark_digits",
	} {
		if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
			b.Errorf("drop %s: %v", table, err)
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
	if err := scan(db.QueryRowContext(ctx, query)); err != nil {
		b.Fatalf("warm up benchmark query: %v", err)
	}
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

func humanBytes(bytes uint64) string {
	const mib = 1024 * 1024
	return fmt.Sprintf("%.2f MiB", float64(bytes)/mib)
}
