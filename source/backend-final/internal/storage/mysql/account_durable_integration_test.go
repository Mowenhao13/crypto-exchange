//go:build integration

package mysqlstorage_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	accountdurable "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account/durable"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
)

func TestDurableAccountStoreProjectsToMySQLAndRecovers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)
	projection, err := mysqlstorage.NewAccountBatchStore(
		mysqlstorage.NewAccountDAO(db),
		mysqlstorage.AccountBatchOptions{
			QueueDepth:         4_096,
			MaxBatchSize:       64,
			MaxBatchDelay:      250 * time.Microsecond,
			TransactionTimeout: 10 * time.Second,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := projection.Close(); closeErr != nil {
			t.Errorf("close projection: %v", closeErr)
		}
	}()

	config := accountdurable.Config{
		Directory:                 filepath.Join(t.TempDir(), "account"),
		Projection:                projection,
		QueueDepth:                1_024,
		MaxBatchSize:              64,
		MaxBatchDelay:             time.Millisecond,
		SnapshotInterval:          time.Hour,
		ProjectionCursorInterval:  10 * time.Millisecond,
		MaxProjectionLag:          1_024,
		ProjectionDrainTimeout:    10 * time.Second,
		SnapshotProjectionTimeout: 10 * time.Second,
		WALAppendTimeout:          5 * time.Second,
		WALOptions:                wal.Options{MaxSegmentBytes: 64 << 10},
	}
	store, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	accounts := account.NewService(store)
	if _, err := accounts.EnsureAccount(ctx, 7, "USDT"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.EnsureAccount(ctx, 8, "USDT"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}
	results := accounts.ReserveBatch(ctx, []account.ReservationRequest{
		{ReservationID: "durable-order-1", UserID: 7, Currency: "USDT", Amount: 40},
		{ReservationID: "durable-order-2", UserID: 7, Currency: "USDT", Amount: 20},
	})
	for i, result := range results {
		if result != nil {
			t.Fatalf("reserve %d: %v", i, result)
		}
	}
	if _, releaseErrs := accounts.ReleaseReservations(
		ctx,
		[]string{"durable-order-2"},
	); releaseErrs[0] != nil {
		t.Fatal(releaseErrs[0])
	}
	if err := accounts.SettleReservation(
		ctx,
		"durable-fill",
		"durable-order-1",
		8,
		10,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Ledger(ctx); err != nil {
		t.Fatal(err)
	}
	assertDurableMySQLBalance(t, ctx, accounts, 7, "USDT", 60, 30)
	assertDurableMySQLBalance(t, ctx, accounts, 8, "USDT", 10, 0)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	reopenedAccounts := account.NewService(reopened)
	assertDurableMySQLBalance(t, ctx, reopenedAccounts, 7, "USDT", 60, 30)
	assertDurableMySQLBalance(t, ctx, reopenedAccounts, 8, "USDT", 10, 0)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func assertDurableMySQLBalance(
	t *testing.T,
	ctx context.Context,
	accounts *account.Service,
	userID int64,
	currency string,
	available account.Amount,
	frozen account.Amount,
) {
	t.Helper()
	balance, err := accounts.Balance(ctx, userID, currency)
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != available || balance.Frozen != frozen {
		t.Fatalf(
			"balance user=%d available=%d frozen=%d want=%d/%d",
			userID,
			balance.Available,
			balance.Frozen,
			available,
			frozen,
		)
	}
}
