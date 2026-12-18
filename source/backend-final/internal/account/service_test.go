package account

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

func TestBalanceLifecycleOperations(t *testing.T) {
	balance := NewBalance(1, "USDT")
	if err := balance.Credit(1_000); err != nil {
		t.Fatal(err)
	}
	if err := balance.Freeze(400); err != nil {
		t.Fatal(err)
	}
	if err := balance.Unfreeze(100); err != nil {
		t.Fatal(err)
	}
	if err := balance.DeductFrozen(150); err != nil {
		t.Fatal(err)
	}

	snapshot := balance.Snapshot()
	assertBalance(t, snapshot.Available, 700)
	assertBalance(t, snapshot.Frozen, 150)
	assertBalance(t, snapshot.Total(), 850)
}

func TestBalanceRejectsInvalidFreezeAndDeductTransitions(t *testing.T) {
	balance := NewBalance(1, "USDT")
	if err := balance.Credit(100); err != nil {
		t.Fatal(err)
	}
	if err := balance.Freeze(101); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("expected insufficient available balance, got %v", err)
	}
	if err := balance.DeductFrozen(1); !errors.Is(err, ErrInsufficientFrozen) {
		t.Fatalf("expected insufficient frozen balance, got %v", err)
	}
	if err := balance.Freeze(0); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected invalid amount, got %v", err)
	}

	snapshot := balance.Snapshot()
	assertBalance(t, snapshot.Available, 100)
	assertBalance(t, snapshot.Frozen, 0)
}

func TestBalanceConcurrentFreezeNeverOverdraws(t *testing.T) {
	balance := NewBalance(1, "USDT")
	if err := balance.Credit(50); err != nil {
		t.Fatal(err)
	}

	const workers = 200
	var (
		wg      sync.WaitGroup
		success int64
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			if err := balance.Freeze(1); err == nil {
				atomic.AddInt64(&success, 1)
			}
		}()
	}
	wg.Wait()

	if success != 50 {
		t.Fatalf("expected 50 successful freezes, got %d", success)
	}
	snapshot := balance.Snapshot()
	assertBalance(t, snapshot.Available, 0)
	assertBalance(t, snapshot.Frozen, 50)
}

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

func TestSettleTradeConsumesBothReservationsAtomically(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustEnsureAccount(t, service, 1, "eth")
	mustEnsureAccount(t, service, 2, "usdt")
	mustEnsureAccount(t, service, 2, "eth")
	mustDeposit(t, service, 1, "usdt", 1_000)
	mustDeposit(t, service, 2, "eth", 10)

	if err := service.Reserve(context.Background(), "buy-order", 1, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(context.Background(), "sell-order", 2, "eth", 5); err != nil {
		t.Fatal(err)
	}
	settlement := TradeSettlement{
		Reference:               "trade-1",
		BuyerUserID:             1,
		SellerUserID:            2,
		BuyerQuoteReservationID: "buy-order",
		SellerBaseReservationID: "sell-order",
		BaseCurrency:            "eth",
		QuoteCurrency:           "usdt",
		BaseAmount:              2,
		QuoteAmount:             250,
	}
	if err := service.SettleTrade(context.Background(), settlement); err != nil {
		t.Fatal(err)
	}
	if err := service.SettleTrade(context.Background(), settlement); err != nil {
		t.Fatalf("idempotent trade settlement failed: %v", err)
	}

	buyerQuote := mustBalance(t, service, 1, "usdt")
	buyerBase := mustBalance(t, service, 1, "eth")
	sellerQuote := mustBalance(t, service, 2, "usdt")
	sellerBase := mustBalance(t, service, 2, "eth")
	assertBalance(t, buyerQuote.Available, 600)
	assertBalance(t, buyerQuote.Frozen, 150)
	assertBalance(t, buyerBase.Available, 2)
	assertBalance(t, sellerQuote.Available, 250)
	assertBalance(t, sellerBase.Available, 5)
	assertBalance(t, sellerBase.Frozen, 3)
}

func TestSettleTradeRejectsMissingReceivingAccountWithoutMutation(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustEnsureAccount(t, service, 2, "eth")
	mustDeposit(t, service, 1, "usdt", 1_000)
	mustDeposit(t, service, 2, "eth", 10)
	if err := service.Reserve(context.Background(), "buy-order", 1, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(context.Background(), "sell-order", 2, "eth", 5); err != nil {
		t.Fatal(err)
	}

	err := service.SettleTrade(context.Background(), TradeSettlement{
		Reference:               "trade-1",
		BuyerUserID:             1,
		SellerUserID:            2,
		BuyerQuoteReservationID: "buy-order",
		SellerBaseReservationID: "sell-order",
		BaseCurrency:            "eth",
		QuoteCurrency:           "usdt",
		BaseAmount:              2,
		QuoteAmount:             250,
	})
	if !errors.Is(err, ErrAccountNotFound) {
		t.Fatalf("expected missing account error, got %v", err)
	}
	buyerQuote := mustBalance(t, service, 1, "usdt")
	sellerBase := mustBalance(t, service, 2, "eth")
	assertBalance(t, buyerQuote.Available, 600)
	assertBalance(t, buyerQuote.Frozen, 400)
	assertBalance(t, sellerBase.Available, 5)
	assertBalance(t, sellerBase.Frozen, 5)
}

func TestSettleTradesRollsBackWholeBatchOnDomainError(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustEnsureAccount(t, service, 1, "eth")
	mustEnsureAccount(t, service, 2, "usdt")
	mustEnsureAccount(t, service, 2, "eth")
	mustDeposit(t, service, 1, "usdt", 1_000)
	mustDeposit(t, service, 2, "eth", 10)
	if err := service.Reserve(context.Background(), "buy-order", 1, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(context.Background(), "sell-order", 2, "eth", 5); err != nil {
		t.Fatal(err)
	}

	err := service.SettleTrades(context.Background(), []TradeSettlement{
		{
			Reference:               "trade-1",
			BuyerUserID:             1,
			SellerUserID:            2,
			BuyerQuoteReservationID: "buy-order",
			SellerBaseReservationID: "sell-order",
			BaseCurrency:            "eth",
			QuoteCurrency:           "usdt",
			BaseAmount:              2,
			QuoteAmount:             250,
		},
		{
			Reference:               "trade-2",
			BuyerUserID:             1,
			SellerUserID:            2,
			BuyerQuoteReservationID: "buy-order",
			SellerBaseReservationID: "missing-order",
			BaseCurrency:            "eth",
			QuoteCurrency:           "usdt",
			BaseAmount:              1,
			QuoteAmount:             100,
		},
	})
	if !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("expected missing reservation, got %v", err)
	}

	buyerQuote := mustBalance(t, service, 1, "usdt")
	sellerBase := mustBalance(t, service, 2, "eth")
	assertBalance(t, buyerQuote.Available, 600)
	assertBalance(t, buyerQuote.Frozen, 400)
	assertBalance(t, sellerBase.Available, 5)
	assertBalance(t, sellerBase.Frozen, 5)
}

func TestSettleTradesAllocsDoNotScaleWithReservationUniverse(t *testing.T) {
	measure := func(unrelatedReservations int) float64 {
		_, service := seededSettlementStore(t)
		for i := 0; i < unrelatedReservations; i++ {
			if err := service.Reserve(
				context.Background(),
				fmt.Sprintf("unrelated-%d", i),
				7,
				"USDT",
				1,
			); err != nil {
				t.Fatal(err)
			}
		}
		iteration := 0
		return testing.AllocsPerRun(20, func() {
			if err := service.Reserve(context.Background(), "buy", 7, "USDT", 10); err != nil {
				t.Fatal(err)
			}
			if err := service.Reserve(context.Background(), "sell", 8, "ETH", 1); err != nil {
				t.Fatal(err)
			}
			if err := service.SettleTrades(context.Background(), []TradeSettlement{{
				Reference:               fmt.Sprintf("trade-%d", iteration),
				BuyerUserID:             7,
				SellerUserID:            8,
				BuyerQuoteReservationID: "buy",
				SellerBaseReservationID: "sell",
				BaseCurrency:            "ETH",
				QuoteCurrency:           "USDT",
				BaseAmount:              1,
				QuoteAmount:             10,
			}}); err != nil {
				t.Fatal(err)
			}
			iteration++
		})
	}
	small := measure(10)
	large := measure(10_000)
	if large > small*2 {
		t.Fatalf("allocations grew with reservation universe: small=%.1f large=%.1f", small, large)
	}
}

func TestMemoryStoreBoundsIdempotencyHistory(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(MemoryStoreOptions{
		KeepLedger:   true,
		HistoryLimit: 3,
	})
	if _, err := store.EnsureAccounts(ctx, 7, []string{"ETH", "USDT"}, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.EnsureAccounts(ctx, 8, []string{"ETH", "USDT"}, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreditDeposit(ctx, "deposit-7", 7, "USDT", 1_000, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreditDeposit(ctx, "deposit-8", 8, "ETH", 100, 2); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 5; i++ {
		buyID := fmt.Sprintf("buy-%d", i)
		sellID := fmt.Sprintf("sell-%d", i)
		if err := store.Reserve(ctx, buyID, 7, "USDT", 10, int64(i+10)); err != nil {
			t.Fatal(err)
		}
		if err := store.Reserve(ctx, sellID, 8, "ETH", 1, int64(i+10)); err != nil {
			t.Fatal(err)
		}
		if err := store.SettleTrades(ctx, []TradeSettlement{{
			Reference:               fmt.Sprintf("trade-%d", i),
			BuyerUserID:             7,
			SellerUserID:            8,
			BuyerQuoteReservationID: buyID,
			SellerBaseReservationID: sellID,
			BaseCurrency:            "ETH",
			QuoteCurrency:           "USDT",
			BaseAmount:              1,
			QuoteAmount:             10,
		}}, int64(i+20)); err != nil {
			t.Fatal(err)
		}
	}
	if len(store.tradeSettlements) != 3 {
		t.Fatalf("trade settlements=%d want=3", len(store.tradeSettlements))
	}
	if _, ok := store.tradeSettlements["trade-0"]; ok {
		t.Fatal("oldest trade settlement was not evicted")
	}
	if _, ok := store.tradeSettlements["trade-4"]; !ok {
		t.Fatal("newest trade settlement missing")
	}
	if len(store.operations) > 3 {
		t.Fatalf("operation history=%d exceeds limit", len(store.operations))
	}

	state := store.ExportState()
	restored := NewMemoryStore(MemoryStoreOptions{HistoryLimit: 3})
	if err := restored.RestoreState(state); err != nil {
		t.Fatal(err)
	}
	if len(restored.tradeSettlements) != 3 {
		t.Fatalf("restored trade settlements=%d want=3", len(restored.tradeSettlements))
	}
	if _, ok := restored.tradeSettlements["trade-4"]; !ok {
		t.Fatal("restored newest trade settlement missing")
	}
}

func seededSettlementStore(t *testing.T) (*MemoryStore, *Service) {
	t.Helper()
	store := NewMemoryStore()
	service := NewService(store)
	for _, account := range []struct {
		userID   int64
		currency string
	}{
		{userID: 7, currency: "USDT"},
		{userID: 7, currency: "ETH"},
		{userID: 8, currency: "USDT"},
		{userID: 8, currency: "ETH"},
	} {
		if _, err := service.EnsureAccount(context.Background(), account.userID, account.currency); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := service.Deposit(context.Background(), 7, "USDT", 10_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Deposit(context.Background(), 8, "ETH", 10_000_000); err != nil {
		t.Fatal(err)
	}
	return store, service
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

func TestCreditDepositIsIdempotent(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")

	if _, err := service.CreditDeposit(context.Background(), "deposit-1", 1, "usdt", 100); err != nil {
		t.Fatal(err)
	}
	if _, err := service.CreditDeposit(context.Background(), "deposit-1", 1, "usdt", 100); err != nil {
		t.Fatalf("idempotent deposit failed: %v", err)
	}
	if _, err := service.CreditDeposit(context.Background(), "deposit-1", 1, "usdt", 101); !errors.Is(err, ErrOperationConflict) {
		t.Fatalf("expected operation conflict, got %v", err)
	}

	balance := mustBalance(t, service, 1, "usdt")
	assertBalance(t, balance.Available, 100)
	entries, err := service.Ledger(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected one ledger entry, got %d", len(entries))
	}
}

func TestSettleWithdrawalConsumesFrozenFundsIdempotently(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	if _, err := service.CreditDeposit(context.Background(), "deposit-1", 1, "usdt", 100); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(context.Background(), "withdrawal-reservation-1", 1, "usdt", 40); err != nil {
		t.Fatal(err)
	}

	if err := service.SettleWithdrawal(
		context.Background(),
		"withdrawal-settlement-1",
		"withdrawal-reservation-1",
	); err != nil {
		t.Fatal(err)
	}
	if err := service.SettleWithdrawal(
		context.Background(),
		"withdrawal-settlement-1",
		"withdrawal-reservation-1",
	); err != nil {
		t.Fatalf("idempotent withdrawal settlement failed: %v", err)
	}

	balance := mustBalance(t, service, 1, "usdt")
	assertBalance(t, balance.Available, 60)
	assertBalance(t, balance.Frozen, 0)
}

func TestReleaseWithdrawalIsIdempotent(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	if _, err := service.CreditDeposit(context.Background(), "deposit-1", 1, "usdt", 100); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(context.Background(), "withdrawal-reservation-1", 1, "usdt", 40); err != nil {
		t.Fatal(err)
	}

	if err := service.ReleaseWithdrawal(
		context.Background(),
		"withdrawal-release-1",
		"withdrawal-reservation-1",
	); err != nil {
		t.Fatal(err)
	}
	if err := service.ReleaseWithdrawal(
		context.Background(),
		"withdrawal-release-1",
		"withdrawal-reservation-1",
	); err != nil {
		t.Fatalf("idempotent withdrawal release failed: %v", err)
	}

	balance := mustBalance(t, service, 1, "usdt")
	assertBalance(t, balance.Available, 100)
	assertBalance(t, balance.Frozen, 0)
}

type recordingBatchStore struct {
	*MemoryStore
	requests []ReservationRequest
}

func (s *recordingBatchStore) ReserveBatch(
	ctx context.Context,
	requests []ReservationRequest,
	createdAt int64,
) []error {
	s.requests = append(s.requests, requests...)
	results := make([]error, len(requests))
	for i, request := range requests {
		results[i] = s.MemoryStore.Reserve(
			ctx,
			request.ReservationID,
			request.UserID,
			request.Currency,
			request.Amount,
			createdAt,
		)
	}
	return results
}

func TestReserveBatchPreservesOrderAndReportsPerRequestErrors(t *testing.T) {
	store := &recordingBatchStore{MemoryStore: NewMemoryStore()}
	service := NewService(store)
	mustEnsureAccount(t, service, 1, "usdt")
	mustDeposit(t, service, 1, "usdt", 50)

	results := service.ReserveBatch(context.Background(), []ReservationRequest{
		{ReservationID: "r1", UserID: 1, Currency: "USDT", Amount: 10},
		{ReservationID: "r2", UserID: 1, Currency: "USDT", Amount: 100},
		{ReservationID: "r3", UserID: 1, Currency: "USDT", Amount: 20},
	})
	if len(results) != 3 {
		t.Fatalf("results=%d want=3", len(results))
	}
	if results[0] != nil || results[2] != nil {
		t.Fatalf("unexpected reservation errors: %v", results)
	}
	if !errors.Is(results[1], ErrInsufficientFunds) {
		t.Fatalf("second reservation error=%v want=%v", results[1], ErrInsufficientFunds)
	}
	if len(store.requests) != 3 ||
		store.requests[0].ReservationID != "r1" ||
		store.requests[1].ReservationID != "r2" ||
		store.requests[2].ReservationID != "r3" {
		t.Fatalf("reservation order=%+v", store.requests)
	}
	balance := mustBalance(t, service, 1, "usdt")
	assertBalance(t, balance.Available, 20)
	assertBalance(t, balance.Frozen, 30)
}

func TestServiceRoutesUnifiedAccountMutations(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	service := NewService(store)
	var calls []Mutation
	service.SetUnifiedMutationSubmitter(func(ctx context.Context, mutations []Mutation) error {
		for _, mutation := range mutations {
			calls = append(calls, mutation)
			var err error
			switch mutation.Kind {
			case MutationEnsureAccount:
				_, err = store.EnsureAccount(
					ctx,
					mutation.UserID,
					mutation.Currency,
					mutation.UpdatedAt,
				)
			case MutationCreditDeposit:
				_, err = store.CreditDeposit(
					ctx,
					mutation.Reference,
					mutation.UserID,
					mutation.Currency,
					mutation.Amount,
					mutation.CreatedAt,
				)
			case MutationReserve:
				err = store.Reserve(
					ctx,
					mutation.ReservationID,
					mutation.UserID,
					mutation.Currency,
					mutation.Amount,
					mutation.CreatedAt,
				)
			case MutationSettleWithdrawal:
				err = store.SettleWithdrawal(
					ctx,
					mutation.Reference,
					mutation.ReservationID,
					mutation.CreatedAt,
				)
			case MutationReleaseWithdrawal:
				err = store.ReleaseWithdrawal(
					ctx,
					mutation.Reference,
					mutation.ReservationID,
					mutation.CreatedAt,
				)
			default:
				t.Fatalf("unexpected unified mutation kind %d", mutation.Kind)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})

	if _, err := service.EnsureAccount(ctx, 7, "USDT"); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(ctx, "withdraw-settle", 7, "USDT", 30); err != nil {
		t.Fatal(err)
	}
	if err := service.SettleWithdrawal(ctx, "withdraw-settled", "withdraw-settle"); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(ctx, "withdraw-release", 7, "USDT", 40); err != nil {
		t.Fatal(err)
	}
	if err := service.ReleaseWithdrawal(ctx, "withdraw-released", "withdraw-release"); err != nil {
		t.Fatal(err)
	}

	if len(calls) != 6 {
		t.Fatalf("unified callback calls=%d want=6", len(calls))
	}
	for i, mutation := range calls {
		if mutation.Version != MutationVersion {
			t.Fatalf("mutation %d version=%d want=%d", i, mutation.Version, MutationVersion)
		}
	}
	balance := mustBalance(t, service, 7, "USDT")
	assertBalance(t, balance.Available, 70)
	assertBalance(t, balance.Frozen, 0)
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

func mustBalance(t *testing.T, service *Service, userID int64, currency string) BalanceSnapshot {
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

func TestSettleTradeReportsOverflowWithoutMutatingReservations(t *testing.T) {
	service := NewService()
	mustEnsureAccount(t, service, 1, "usdt")
	mustEnsureAccount(t, service, 1, "eth")
	mustEnsureAccount(t, service, 2, "usdt")
	mustEnsureAccount(t, service, 2, "eth")
	mustDeposit(t, service, 1, "usdt", 1_000)
	mustDeposit(t, service, 2, "eth", 10)
	if _, err := service.Deposit(context.Background(), 2, "usdt", Amount(math.MaxInt64-100)); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(context.Background(), "buy-order", 1, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(context.Background(), "sell-order", 2, "eth", 5); err != nil {
		t.Fatal(err)
	}

	err := service.SettleTrade(context.Background(), TradeSettlement{
		Reference:               "trade-overflow",
		BuyerUserID:             1,
		SellerUserID:            2,
		BuyerQuoteReservationID: "buy-order",
		SellerBaseReservationID: "sell-order",
		BaseCurrency:            "eth",
		QuoteCurrency:           "usdt",
		BaseAmount:              2,
		QuoteAmount:             250,
	})
	if !errors.Is(err, ErrAmountOverflow) {
		t.Fatalf("settlement error=%v want %v", err, ErrAmountOverflow)
	}

	buyerQuote := mustBalance(t, service, 1, "usdt")
	sellerBase := mustBalance(t, service, 2, "eth")
	assertBalance(t, buyerQuote.Available, 600)
	assertBalance(t, buyerQuote.Frozen, 400)
	assertBalance(t, sellerBase.Available, 5)
	assertBalance(t, sellerBase.Frozen, 5)
}
