//go:build integration

package mysqlstorage_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/custody"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
)

func TestFundingStateMachinePersistsAndIsIdempotentInMySQL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	accounts := account.NewService(mysqlstorage.NewAccountDAO(db))
	fundingDAO := mysqlstorage.NewFundingDAO(db)
	fundingService, err := funding.NewService(
		fundingDAO,
		accounts,
		custody.NewMock(),
	)
	if err != nil {
		t.Fatal(err)
	}
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "funding_integration",
		Email:    "funding-integration@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}

	deposit, err := fundingService.Deposit(ctx, funding.DepositInput{
		UserID:         trader.ID,
		Currency:       "USDT",
		Amount:         1_000,
		Network:        "MOCK",
		IdempotencyKey: "persistent-deposit-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if deposit.Status != funding.StatusCompleted {
		t.Fatalf("unexpected deposit status: %s", deposit.Status)
	}
	repeatedDeposit, err := fundingService.Deposit(ctx, funding.DepositInput{
		UserID:         trader.ID,
		Currency:       "USDT",
		Amount:         1_000,
		Network:        "MOCK",
		IdempotencyKey: "persistent-deposit-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if repeatedDeposit.ID != deposit.ID {
		t.Fatalf("deposit idempotency failed: %s != %s", repeatedDeposit.ID, deposit.ID)
	}

	withdrawal, err := fundingService.Withdraw(ctx, funding.WithdrawalInput{
		UserID:         trader.ID,
		Currency:       "USDT",
		Amount:         400,
		Network:        "MOCK",
		Destination:    "mock-wallet-integration",
		IdempotencyKey: "persistent-withdrawal-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if withdrawal.Status != funding.StatusCompleted {
		t.Fatalf("unexpected withdrawal status: %s", withdrawal.Status)
	}

	balance, err := accounts.Balance(ctx, trader.ID, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 600 || balance.Frozen != 0 {
		t.Fatalf("unexpected balance: %+v", balance)
	}

	events, err := fundingService.Events(ctx, withdrawal.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 {
		t.Fatalf("withdrawal event count = %d, want 3", len(events))
	}

	var operationCount int
	if err := db.GetContext(
		ctx,
		&operationCount,
		`SELECT COUNT(*) FROM account_operations WHERE user_id = ?`,
		trader.ID,
	); err != nil {
		t.Fatal(err)
	}
	if operationCount != 2 {
		t.Fatalf("account operation count = %d, want 2", operationCount)
	}

	var requestCount int
	if err := db.GetContext(
		ctx,
		&requestCount,
		`SELECT COUNT(*) FROM funding_requests WHERE user_id = ?`,
		trader.ID,
	); err != nil {
		t.Fatal(err)
	}
	if requestCount != 2 {
		t.Fatalf("funding request count = %d, want 2", requestCount)
	}

	pending, err := fundingDAO.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending request count = %d, want 0", len(pending))
	}
}

func TestConcurrentFundingIdempotencyInMySQL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	accounts := account.NewService(mysqlstorage.NewAccountDAO(db))
	fundingService, err := funding.NewService(
		mysqlstorage.NewFundingDAO(db),
		accounts,
		custody.NewMock(),
	)
	if err != nil {
		t.Fatal(err)
	}
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "funding_concurrent",
		Email:    "funding-concurrent@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 20
	var (
		wg       sync.WaitGroup
		failures int64
		firstID  string
		firstMu  sync.Mutex
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			request, err := fundingService.Deposit(ctx, funding.DepositInput{
				UserID:         trader.ID,
				Currency:       "USDT",
				Amount:         1_000,
				Network:        "MOCK",
				IdempotencyKey: "concurrent-funding-key",
			})
			if err != nil {
				atomic.AddInt64(&failures, 1)
				return
			}
			firstMu.Lock()
			if firstID == "" {
				firstID = request.ID
			} else if request.ID != firstID {
				atomic.AddInt64(&failures, 1)
			}
			firstMu.Unlock()
		}()
	}
	wg.Wait()

	if failures != 0 {
		t.Fatalf("concurrent funding failures = %d", failures)
	}
	balance, err := accounts.Balance(ctx, trader.ID, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 1_000 || balance.Frozen != 0 {
		t.Fatalf("unexpected balance: %+v", balance)
	}

	var requestCount int
	if err := db.GetContext(
		ctx,
		&requestCount,
		`SELECT COUNT(*) FROM funding_requests WHERE user_id = ?`,
		trader.ID,
	); err != nil {
		t.Fatal(err)
	}
	if requestCount != 1 {
		t.Fatalf("funding request count = %d, want 1", requestCount)
	}

	var operationCount int
	if err := db.GetContext(
		ctx,
		&operationCount,
		`SELECT COUNT(*) FROM account_operations WHERE user_id = ?`,
		trader.ID,
	); err != nil {
		t.Fatal(err)
	}
	if operationCount != 1 {
		t.Fatalf("account operation count = %d, want 1", operationCount)
	}
}
