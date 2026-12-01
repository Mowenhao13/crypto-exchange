package account

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

func TestReserveAndRelease(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustDeposit(t, service, 1, "usdt", 1_000)

	if err := service.Reserve(context.Background(), "order-1", 1, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	balance := mustBalance(t, service, 1, "usdt")
	assertBalance(t, balance.Available, 600)
	assertBalance(t, balance.Frozen, 400)

	released, err := service.ReleaseReservation(context.Background(), "order-1")
	if err != nil {
		t.Fatal(err)
	}
	assertBalance(t, released, 400)

	balance = mustBalance(t, service, 1, "usdt")
	assertBalance(t, balance.Available, 1_000)
	assertBalance(t, balance.Frozen, 0)
}

func TestSettleReservationTransfersFrozenFunds(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustEnsureAccount(t, service, 2, "usdt")
	mustDeposit(t, service, 1, "usdt", 1_000)

	if err := service.Reserve(context.Background(), "order-1", 1, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	if err := service.SettleReservation(context.Background(), "trade-1", "order-1", 2, 250); err != nil {
		t.Fatal(err)
	}

	buyer := mustBalance(t, service, 1, "usdt")
	seller := mustBalance(t, service, 2, "usdt")
	assertBalance(t, buyer.Available, 600)
	assertBalance(t, buyer.Frozen, 150)
	assertBalance(t, seller.Available, 250)

	if err := service.SettleReservation(context.Background(), "trade-1", "order-1", 2, 250); err != nil {
		t.Fatalf("idempotent settlement failed: %v", err)
	}
	seller = mustBalance(t, service, 2, "usdt")
	assertBalance(t, seller.Available, 250)

	if err := service.Reserve(context.Background(), "order-1", 1, "usdt", 400); err != nil {
		t.Fatalf("idempotent reservation failed after partial settlement: %v", err)
	}
	buyer = mustBalance(t, service, 1, "usdt")
	assertBalance(t, buyer.Frozen, 150)

	if err := service.SettleReservation(context.Background(), "trade-1", "order-1", 3, 250); !errors.Is(err, ErrSettlementConflict) {
		t.Fatalf("expected settlement conflict, got %v", err)
	}
}

func TestReserveRejectsInsufficientFunds(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "btc")
	mustDeposit(t, service, 1, "btc", 10)

	if err := service.Reserve(context.Background(), "order-1", 1, "btc", 11); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("expected insufficient funds, got %v", err)
	}
	balance := mustBalance(t, service, 1, "btc")
	assertBalance(t, balance.Available, 10)
	assertBalance(t, balance.Frozen, 0)
}

func TestSettleReservationToSameUserMovesFrozenToAvailable(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustDeposit(t, service, 1, "usdt", 100)
	if err := service.Reserve(context.Background(), "order-1", 1, "usdt", 40); err != nil {
		t.Fatal(err)
	}
	if err := service.SettleReservation(context.Background(), "self-trade-1", "order-1", 1, 25); err != nil {
		t.Fatal(err)
	}

	balance := mustBalance(t, service, 1, "usdt")
	assertBalance(t, balance.Available, 85)
	assertBalance(t, balance.Frozen, 15)
}

func TestConcurrentReservationsNeverOverdraw(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustDeposit(t, service, 1, "usdt", 50)

	const workers = 200
	var (
		wg      sync.WaitGroup
		success int64
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(id int) {
			defer wg.Done()
			if err := service.Reserve(context.Background(), reservationID(id), 1, "usdt", 1); err == nil {
				atomic.AddInt64(&success, 1)
			}
		}(i)
	}
	wg.Wait()

	if success != 50 {
		t.Fatalf("expected 50 successful reservations, got %d", success)
	}
	balance := mustBalance(t, service, 1, "usdt")
	assertBalance(t, balance.Available, 0)
	assertBalance(t, balance.Frozen, 50)
}

func TestLedgerIsAppendOnlyAndCopied(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustDeposit(t, service, 1, "usdt", 100)
	if err := service.Reserve(context.Background(), "order-1", 1, "usdt", 25); err != nil {
		t.Fatal(err)
	}

	entries, err := service.Ledger(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 ledger entries, got %d", len(entries))
	}
	entries[0].AvailableDelta = 999

	unchanged, err := service.Ledger(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if unchanged[0].AvailableDelta != 100 {
		t.Fatal("ledger snapshot mutated service state")
	}
}

func mustEnsureAccount(t *testing.T, service *Service, userID int64, currency string) {
	t.Helper()
	if _, err := service.EnsureAccount(context.Background(), userID, currency); err != nil {
		t.Fatal(err)
	}
}

func mustDeposit(t *testing.T, service *Service, userID int64, currency string, amount Amount) {
	t.Helper()
	if _, err := service.Deposit(context.Background(), userID, currency, amount); err != nil {
		t.Fatal(err)
	}
}

func mustBalance(t *testing.T, service *Service, userID int64, currency string) Balance {
	t.Helper()
	balance, err := service.Balance(context.Background(), userID, currency)
	if err != nil {
		t.Fatal(err)
	}
	return balance
}

func assertBalance(t *testing.T, got, want Amount) {
	t.Helper()
	if got != want {
		t.Fatalf("unexpected balance: got %d want %d", got, want)
	}
}

func reservationID(id int) string {
	return "reservation-" + strconv.Itoa(id)
}
