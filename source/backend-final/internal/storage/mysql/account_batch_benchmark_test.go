//go:build integration

package mysqlstorage_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/jmoiron/sqlx"
)

func BenchmarkAccountHotAccountReserve(b *testing.B) {
	b.Run("legacy-dao", func(b *testing.B) {
		ctx := context.Background()
		db := openIntegrationDB(b, ctx)
		resetDatabase(b, db)
		accounts := account.NewService(mysqlstorage.NewAccountDAO(db))
		seedBenchmarkAccount(b, ctx, accounts)
		before := benchmarkRowLockWaits(b, ctx, db)

		b.ResetTimer()
		runConcurrentReserves(b, ctx, accounts, b.N)
		b.StopTimer()

		after := benchmarkRowLockWaits(b, ctx, db)
		b.ReportMetric(float64(after-before), "row_lock_waits")
	})

	b.Run("single-writer-batch", func(b *testing.B) {
		ctx := context.Background()
		db := openIntegrationDB(b, ctx)
		resetDatabase(b, db)
		store, err := mysqlstorage.NewAccountBatchStore(
			mysqlstorage.NewAccountDAO(db),
			mysqlstorage.AccountBatchOptions{
				QueueDepth:         65_536,
				MaxBatchSize:       512,
				MaxBatchDelay:      250 * time.Microsecond,
				TransactionTimeout: 30 * time.Second,
			},
		)
		if err != nil {
			b.Fatal(err)
		}
		defer func() {
			if closeErr := store.Close(); closeErr != nil {
				b.Error(closeErr)
			}
		}()
		accounts := account.NewService(store)
		seedBenchmarkAccount(b, ctx, accounts)
		before := benchmarkRowLockWaits(b, ctx, db)
		beforeStats := store.AccountStats()

		b.ResetTimer()
		runConcurrentReserves(b, ctx, accounts, b.N)
		b.StopTimer()

		after := benchmarkRowLockWaits(b, ctx, db)
		stats := store.AccountStats()
		b.ReportMetric(float64(after-before), "row_lock_waits")
		b.ReportMetric(float64(stats.Batches-beforeStats.Batches), "account_batches")
		b.ReportMetric(float64(stats.MaxBatch), "max_batch")
	})
}

func BenchmarkAccountTradeSettlement(b *testing.B) {
	b.Run("legacy-dao", func(b *testing.B) {
		ctx := context.Background()
		db := openIntegrationDB(b, ctx)
		resetDatabase(b, db)
		accounts := account.NewService(mysqlstorage.NewAccountDAO(db))
		settlements := prepareBenchmarkTrades(b, ctx, accounts, b.N)
		before := benchmarkRowLockWaits(b, ctx, db)

		b.ResetTimer()
		for _, settlement := range settlements {
			if err := accounts.SettleTrade(ctx, settlement); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		after := benchmarkRowLockWaits(b, ctx, db)
		b.ReportMetric(float64(after-before), "row_lock_waits")
	})

	b.Run("single-writer-batch", func(b *testing.B) {
		ctx := context.Background()
		db := openIntegrationDB(b, ctx)
		resetDatabase(b, db)
		store, err := mysqlstorage.NewAccountBatchStore(
			mysqlstorage.NewAccountDAO(db),
			mysqlstorage.AccountBatchOptions{
				QueueDepth:         65_536,
				MaxBatchSize:       512,
				MaxBatchDelay:      250 * time.Microsecond,
				TransactionTimeout: 30 * time.Second,
			},
		)
		if err != nil {
			b.Fatal(err)
		}
		defer func() {
			if closeErr := store.Close(); closeErr != nil {
				b.Error(closeErr)
			}
		}()
		accounts := account.NewService(store)
		settlements := prepareBenchmarkTrades(b, ctx, accounts, b.N)
		before := benchmarkRowLockWaits(b, ctx, db)
		beforeStats := store.AccountStats()

		b.ResetTimer()
		if err := accounts.SettleTrades(ctx, settlements); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		after := benchmarkRowLockWaits(b, ctx, db)
		stats := store.AccountStats()
		b.ReportMetric(float64(after-before), "row_lock_waits")
		b.ReportMetric(float64(stats.Batches-beforeStats.Batches), "settlement_batches")
		b.ReportMetric(float64(len(settlements)), "trades")
	})
}

func seedBenchmarkAccount(b *testing.B, ctx context.Context, accounts *account.Service) {
	b.Helper()
	if _, err := accounts.EnsureAccount(ctx, 7, "USDT"); err != nil {
		b.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, 7, "USDT", 1<<50); err != nil {
		b.Fatal(err)
	}
}

func prepareBenchmarkTrades(
	b *testing.B,
	ctx context.Context,
	accounts *account.Service,
	total int,
) []account.TradeSettlement {
	b.Helper()
	if _, err := accounts.EnsureAccounts(ctx, 7, "ETH", "USDT"); err != nil {
		b.Fatal(err)
	}
	if _, err := accounts.EnsureAccounts(ctx, 8, "ETH", "USDT"); err != nil {
		b.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, 7, "USDT", account.Amount(total)); err != nil {
		b.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, 8, "ETH", account.Amount(total)); err != nil {
		b.Fatal(err)
	}

	settlements := make([]account.TradeSettlement, total)
	for i := 0; i < total; i++ {
		buyerReservation := fmt.Sprintf("bench-buy-%d", i)
		sellerReservation := fmt.Sprintf("bench-sell-%d", i)
		if err := accounts.Reserve(ctx, buyerReservation, 7, "USDT", 1); err != nil {
			b.Fatal(err)
		}
		if err := accounts.Reserve(ctx, sellerReservation, 8, "ETH", 1); err != nil {
			b.Fatal(err)
		}
		settlements[i] = account.TradeSettlement{
			Reference:               fmt.Sprintf("bench-trade-%d", i),
			BuyerUserID:             7,
			SellerUserID:            8,
			BuyerQuoteReservationID: buyerReservation,
			SellerBaseReservationID: sellerReservation,
			BaseCurrency:            "ETH",
			QuoteCurrency:           "USDT",
			BaseAmount:              1,
			QuoteAmount:             1,
		}
	}
	return settlements
}

func runConcurrentReserves(
	b *testing.B,
	ctx context.Context,
	accounts *account.Service,
	total int,
) {
	b.Helper()
	const workers = 64
	var (
		next atomic.Int64
		wg   sync.WaitGroup
	)
	wg.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer wg.Done()
			for {
				id := int(next.Add(1) - 1)
				if id >= total {
					return
				}
				if err := accounts.Reserve(
					ctx,
					fmt.Sprintf("bench-hot-%d", id),
					7,
					"USDT",
					1,
				); err != nil {
					b.Errorf("reserve %d: %v", id, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func benchmarkRowLockWaits(
	b *testing.B,
	ctx context.Context,
	db *sqlx.DB,
) uint64 {
	b.Helper()
	value, err := rowLockWaits(ctx, db)
	if err != nil {
		b.Fatal(err)
	}
	return value
}
