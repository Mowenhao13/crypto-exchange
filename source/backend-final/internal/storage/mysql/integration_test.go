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

	"github.com/anthdm/crypto-exchange/internal/account"
	mysqlstorage "github.com/anthdm/crypto-exchange/internal/storage/mysql"
	"github.com/anthdm/crypto-exchange/internal/user"
	"github.com/jmoiron/sqlx"
)

func TestUserAndAccountDAOs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	accounts := account.NewService(mysqlstorage.NewAccountDAO(db))

	buyer, err := users.Register(ctx, user.CreateInput{
		Username: "integration_buyer",
		Email:    "integration-buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := users.SetStatus(ctx, buyer.ID, user.StatusActive); err != nil {
		t.Fatalf("idempotent status update failed: %v", err)
	}
	seller, err := users.Register(ctx, user.CreateInput{
		Username: "integration_seller",
		Email:    "integration-seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := accounts.EnsureAccount(ctx, buyer.ID, "usdt"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.EnsureAccount(ctx, seller.ID, "usdt"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, buyer.ID, "usdt", 1_000); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "order-integration-1", buyer.ID, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	if err := accounts.SettleReservation(ctx, "trade-integration-1", "order-integration-1", seller.ID, 250); err != nil {
		t.Fatal(err)
	}
	if err := accounts.SettleReservation(ctx, "trade-integration-1", "order-integration-1", seller.ID, 250); err != nil {
		t.Fatalf("idempotent settlement failed: %v", err)
	}

	buyerBalance, err := accounts.Balance(ctx, buyer.ID, "usdt")
	if err != nil {
		t.Fatal(err)
	}
	if buyerBalance.Available != 600 || buyerBalance.Frozen != 150 {
		t.Fatalf("unexpected buyer balance: %+v", buyerBalance)
	}
	sellerBalance, err := accounts.Balance(ctx, seller.ID, "usdt")
	if err != nil {
		t.Fatal(err)
	}
	if sellerBalance.Available != 250 || sellerBalance.Frozen != 0 {
		t.Fatalf("unexpected seller balance: %+v", sellerBalance)
	}

	entries, err := accounts.Ledger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 4 {
		t.Fatalf("unexpected ledger entry count: %d", len(entries))
	}
}

func TestConcurrentReservationsNeverOverdrawInMySQL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	accounts := account.NewService(mysqlstorage.NewAccountDAO(db))
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "concurrent_trader",
		Email:    "concurrent-trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.EnsureAccount(ctx, trader.ID, "usdt"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, trader.ID, "usdt", 25); err != nil {
		t.Fatal(err)
	}

	const workers = 50
	var (
		wg      sync.WaitGroup
		success int64
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(id int) {
			defer wg.Done()
			err := accounts.Reserve(ctx, fmt.Sprintf("concurrent-%d", id), trader.ID, "usdt", 1)
			if err == nil {
				atomic.AddInt64(&success, 1)
				return
			}
			if !errors.Is(err, account.ErrInsufficientFunds) {
				t.Errorf("reservation %d failed: %v", id, err)
			}
		}(i)
	}
	wg.Wait()

	if success != 25 {
		t.Fatalf("expected 25 successful reservations, got %d", success)
	}
	balance, err := accounts.Balance(ctx, trader.ID, "usdt")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 0 || balance.Frozen != 25 {
		t.Fatalf("unexpected balance: %+v", balance)
	}
}

func openIntegrationDB(t *testing.T, ctx context.Context) *sqlx.DB {
	t.Helper()
	db, err := mysqlstorage.OpenFromEnv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

func resetDatabase(t *testing.T, db *sqlx.DB) {
	t.Helper()
	if _, err := db.Exec(`SET FOREIGN_KEY_CHECKS = 0`); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{
		"ledger_entries",
		"account_settlements",
		"account_reservations",
		"user_assets",
		"users",
	} {
		if _, err := db.Exec(`TRUNCATE TABLE ` + table); err != nil {
			t.Fatalf("truncate %s: %v", table, err)
		}
	}
	if _, err := db.Exec(`SET FOREIGN_KEY_CHECKS = 1`); err != nil {
		t.Fatal(err)
	}
}
