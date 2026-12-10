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

func TestAccountBatchStoreReserveAndReleaseBatchesSetBased(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	store, err := mysqlstorage.NewAccountBatchStore(
		mysqlstorage.NewAccountDAO(db),
		mysqlstorage.AccountBatchOptions{
			QueueDepth:         4096,
			MaxBatchSize:       64,
			MaxBatchDelay:      250 * time.Microsecond,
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
	if _, err := accounts.Deposit(ctx, 7, "USDT", 35); err != nil {
		t.Fatal(err)
	}

	const requestCount = 40
	requests := make([]account.ReservationRequest, requestCount)
	for i := range requests {
		requests[i] = account.ReservationRequest{
			ReservationID: fmt.Sprintf("set-based-%02d", i),
			UserID:        7,
			Currency:      "USDT",
			Amount:        1,
		}
	}
	results := accounts.ReserveBatch(ctx, requests)
	for i, err := range results {
		switch {
		case i < 35 && err != nil:
			t.Fatalf("reserve %d: %v", i, err)
		case i >= 35 && !errors.Is(err, account.ErrInsufficientFunds):
			t.Fatalf("reserve %d error=%v want insufficient funds", i, err)
		}
	}

	balance, err := accounts.Balance(ctx, 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 0 || balance.Frozen != 35 {
		t.Fatalf("unexpected balance after reserve: %+v", balance)
	}
	assertTableCount(t, ctx, db, "account_reservations", 35)
	assertLedgerKindCount(t, ctx, db, string(account.EntryReserve), 35)

	repeated := accounts.ReserveBatch(ctx, requests[:35])
	for i, err := range repeated {
		if err != nil {
			t.Fatalf("repeat reserve %d: %v", i, err)
		}
	}
	assertTableCount(t, ctx, db, "account_reservations", 35)
	assertLedgerKindCount(t, ctx, db, string(account.EntryReserve), 35)

	conflict := accounts.ReserveBatch(ctx, []account.ReservationRequest{{
		ReservationID: requests[0].ReservationID,
		UserID:        7,
		Currency:      "USDT",
		Amount:        2,
	}})
	if len(conflict) != 1 || !errors.Is(conflict[0], account.ErrReservationConflict) {
		t.Fatalf("conflict result=%v", conflict)
	}

	releaseIDs := make([]string, 0, 36)
	for i := 0; i < 35; i++ {
		releaseIDs = append(releaseIDs, requests[i].ReservationID)
	}
	releaseIDs = append(releaseIDs, "missing-reservation")
	amounts, releaseErrs := accounts.ReleaseReservations(ctx, releaseIDs)
	for i := 0; i < 35; i++ {
		if releaseErrs[i] != nil || amounts[i] != 1 {
			t.Fatalf("release %d amount=%d err=%v", i, amounts[i], releaseErrs[i])
		}
	}
	if !errors.Is(releaseErrs[35], account.ErrReservationNotFound) {
		t.Fatalf("missing release error=%v", releaseErrs[35])
	}

	balance, err = accounts.Balance(ctx, 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 35 || balance.Frozen != 0 {
		t.Fatalf("unexpected balance after release: %+v", balance)
	}
	assertTableCount(t, ctx, db, "account_reservations", 0)
	assertLedgerKindCount(t, ctx, db, string(account.EntryRelease), 35)
}

func TestAccountBatchStoreAppliesMutationsInOrderWithSavepoints(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)
	store, err := mysqlstorage.NewAccountBatchStore(
		mysqlstorage.NewAccountDAO(db),
		mysqlstorage.AccountBatchOptions{
			QueueDepth:         256,
			MaxBatchSize:       16,
			MaxBatchDelay:      250 * time.Microsecond,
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

	results := store.ApplyMutations(ctx, []account.Mutation{
		{
			Kind:      account.MutationEnsureAccount,
			UserID:    7,
			Currency:  "USDT",
			UpdatedAt: 1,
		},
		{
			Kind:      account.MutationCreditDeposit,
			Reference: "deposit",
			UserID:    7,
			Currency:  "USDT",
			Amount:    10,
			CreatedAt: 2,
		},
		{
			Kind: account.MutationReserveBatch,
			Reservations: []account.ReservationRequest{
				{ReservationID: "r1", UserID: 7, Currency: "USDT", Amount: 4},
				{ReservationID: "r2", UserID: 7, Currency: "USDT", Amount: 20},
			},
			CreatedAt: 3,
		},
		{
			Kind:          account.MutationReleaseReservation,
			ReservationID: "missing",
			CreatedAt:     4,
		},
		{
			Kind:          account.MutationReserve,
			ReservationID: "r3",
			UserID:        7,
			Currency:      "USDT",
			Amount:        3,
			CreatedAt:     5,
		},
	})
	for i, result := range results {
		switch i {
		case 3:
			if !errors.Is(result, account.ErrReservationNotFound) {
				t.Fatalf("mutation %d error=%v", i, result)
			}
		default:
			if result != nil {
				t.Fatalf("mutation %d: %v", i, result)
			}
		}
	}

	accounts := account.NewService(store)
	balance, err := accounts.Balance(ctx, 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 3 || balance.Frozen != 7 {
		t.Fatalf("unexpected balance: %+v", balance)
	}
	assertTableCount(t, ctx, db, "account_reservations", 2)
}

func TestAccountBatchStoreRollsBackPartialSettleTradesMutation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)
	store, err := mysqlstorage.NewAccountBatchStore(
		mysqlstorage.NewAccountDAO(db),
		mysqlstorage.AccountBatchOptions{
			QueueDepth:         256,
			MaxBatchSize:       16,
			MaxBatchDelay:      250 * time.Microsecond,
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
	for _, accountSetup := range []struct {
		userID   int64
		currency string
	}{
		{userID: 7, currency: "USDT"},
		{userID: 7, currency: "ETH"},
		{userID: 8, currency: "USDT"},
		{userID: 8, currency: "ETH"},
	} {
		if _, err := accounts.EnsureAccount(ctx, accountSetup.userID, accountSetup.currency); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := accounts.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, 8, "ETH", 5); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "buy", 7, "USDT", 40); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "sell", 8, "ETH", 2); err != nil {
		t.Fatal(err)
	}

	results := store.ApplyMutations(ctx, []account.Mutation{{
		Kind: account.MutationSettleTrades,
		Settlements: []account.TradeSettlement{
			{
				Reference:               "trade-1",
				BuyerUserID:             7,
				SellerUserID:            8,
				BuyerQuoteReservationID: "buy",
				SellerBaseReservationID: "sell",
				BaseCurrency:            "ETH",
				QuoteCurrency:           "USDT",
				BaseAmount:              2,
				QuoteAmount:             40,
			},
			{
				Reference:               "trade-2",
				BuyerUserID:             7,
				SellerUserID:            8,
				BuyerQuoteReservationID: "missing",
				SellerBaseReservationID: "sell",
				BaseCurrency:            "ETH",
				QuoteCurrency:           "USDT",
				BaseAmount:              1,
				QuoteAmount:             20,
			},
		},
		CreatedAt: 10,
	}})
	if len(results) != 1 || !errors.Is(results[0], account.ErrReservationNotFound) {
		t.Fatalf("unexpected results: %v", results)
	}
	assertDurableMySQLBalance(t, ctx, accounts, 7, "USDT", 60, 40)
	assertDurableMySQLBalance(t, ctx, accounts, 8, "ETH", 3, 2)
	assertTableCount(t, ctx, db, "trade_settlements", 0)
	assertTableCount(t, ctx, db, "account_reservations", 2)
}

func TestAccountBatchStoreProjectsCompactBalancesWithoutHotLedgerRows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)
	store, err := mysqlstorage.NewAccountBatchStore(
		mysqlstorage.NewAccountDAO(db),
		mysqlstorage.AccountBatchOptions{
			QueueDepth:         256,
			MaxBatchSize:       16,
			MaxBatchDelay:      250 * time.Microsecond,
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

	balances := []account.BalanceSnapshot{
		{UserID: 7, Currency: "BTC", Available: 11, Frozen: 2, UpdatedAt: 1},
		{UserID: 7, Currency: "USDT", Available: 1_000, Frozen: 25, UpdatedAt: 2},
	}
	if err := store.ProjectBalances(ctx, balances); err != nil {
		t.Fatal(err)
	}
	balances[0].Available = 9
	balances[0].Frozen = 4
	balances[0].UpdatedAt = 3
	if err := store.ProjectBalances(ctx, balances); err != nil {
		t.Fatal(err)
	}

	var btc struct {
		UserID    int64  `db:"user_id"`
		Currency  string `db:"currency"`
		Available int64  `db:"available"`
		Frozen    int64  `db:"frozen"`
		UpdatedAt int64  `db:"updated_at"`
	}
	if err := db.GetContext(ctx, &btc, `
		SELECT user_id, currency, available, frozen, updated_at
		FROM user_assets
		WHERE user_id = 7 AND currency = 'BTC'`,
	); err != nil {
		t.Fatal(err)
	}
	if btc.UserID != 7 || btc.Currency != "BTC" ||
		btc.Available != 9 || btc.Frozen != 4 || btc.UpdatedAt != 3 {
		t.Fatalf("BTC balance=%+v", btc)
	}
	assertTableCount(t, ctx, db, "account_reservations", 0)
	assertTableCount(t, ctx, db, "ledger_entries", 0)
}

func assertTableCount(t *testing.T, ctx context.Context, db *sqlx.DB, table string, want int) {
	t.Helper()
	var count int
	if err := db.GetContext(ctx, &count, `SELECT COUNT(*) FROM `+table); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("%s count=%d want=%d", table, count, want)
	}
}

func assertLedgerKindCount(
	t *testing.T,
	ctx context.Context,
	db *sqlx.DB,
	kind string,
	want int,
) {
	t.Helper()
	var count int
	if err := db.GetContext(
		ctx,
		&count,
		`SELECT COUNT(*) FROM ledger_entries WHERE kind = ?`,
		kind,
	); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("ledger kind %s count=%d want=%d", kind, count, want)
	}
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
