//go:build integration

package mysqlstorage_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/jmoiron/sqlx"
)

func TestAccountBatchStoreSerializesHotAccount(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	store, err := mysqlstorage.NewAccountBatchStore(
		mysqlstorage.NewAccountDAO(db),
		mysqlstorage.AccountBatchOptions{
			QueueDepth:         4096,
			MaxBatchSize:       128,
			MaxBatchDelay:      2 * time.Millisecond,
			TransactionTimeout: 10 * time.Second,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("close account batch store: %v", closeErr)
		}
	}()

	accounts := account.NewService(store)
	if _, err := accounts.EnsureAccount(ctx, 7, "USDT"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, 7, "USDT", 50); err != nil {
		t.Fatal(err)
	}

	before, err := rowLockWaits(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	const workers = 200
	var (
		wg      sync.WaitGroup
		success atomic.Int64
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(id int) {
			defer wg.Done()
			err := accounts.Reserve(
				ctx,
				fmt.Sprintf("hot-account-%d", id),
				7,
				"USDT",
				1,
			)
			switch {
			case err == nil:
				success.Add(1)
			case errors.Is(err, account.ErrInsufficientFunds):
			default:
				t.Errorf("reserve %d: %v", id, err)
			}
		}(i)
	}
	wg.Wait()

	balance, err := accounts.Balance(ctx, 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 0 || balance.Frozen != 50 {
		t.Fatalf("unexpected balance: %+v", balance)
	}
	if success.Load() != 50 {
		t.Fatalf("successful reservations=%d want=50", success.Load())
	}
	after, err := rowLockWaits(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if delta := after - before; delta != 0 {
		t.Fatalf("account batch path observed %d InnoDB row lock waits", delta)
	}

	stats := store.AccountStats()
	if stats.Commands < workers {
		t.Fatalf("account commands=%d want at least %d", stats.Commands, workers)
	}
	if stats.MaxBatch < 2 {
		t.Fatalf("account commands were not coalesced: max_batch=%d", stats.MaxBatch)
	}
	t.Logf(
		"hot_account_workers=%d success=%d batches=%d max_batch=%d lock_wait_delta=%d",
		workers,
		success.Load(),
		stats.Batches,
		stats.MaxBatch,
		after-before,
	)
}

func rowLockWaits(ctx context.Context, db *sqlx.DB) (uint64, error) {
	rows, err := db.QueryxContext(
		ctx,
		`SHOW GLOBAL STATUS LIKE 'Innodb_row_lock_waits'`,
	)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	if !rows.Next() {
		return 0, rows.Err()
	}
	var name string
	var value string
	if err := rows.Scan(&name, &value); err != nil {
		return 0, err
	}
	var parsed uint64
	if _, err := fmt.Sscanf(value, "%d", &parsed); err != nil {
		return 0, err
	}
	return parsed, nil
}
