package account

import (
	"context"
	"testing"
)

func TestMemoryStoreStateRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(MemoryStoreOptions{KeepLedger: false})
	if _, err := store.EnsureAccounts(ctx, 7, []string{"ETH", "USDT"}, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreditDeposit(ctx, "deposit", 7, "USDT", 100, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Reserve(ctx, "order-1", 7, "USDT", 40, 3); err != nil {
		t.Fatal(err)
	}
	if err := store.SettleReservation(ctx, "fill", "order-1", 8, 10, 4); err == nil {
		t.Fatal("expected missing destination account")
	}
	if _, err := store.EnsureAccount(ctx, 8, "USDT", 5); err != nil {
		t.Fatal(err)
	}
	if err := store.SettleReservation(ctx, "fill", "order-1", 8, 10, 6); err != nil {
		t.Fatal(err)
	}

	state := store.ExportState()
	restored := NewMemoryStore(MemoryStoreOptions{KeepLedger: false})
	if err := restored.RestoreState(state); err != nil {
		t.Fatal(err)
	}
	balance, err := restored.Balance(ctx, 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 60 || balance.Frozen != 30 {
		t.Fatalf("unexpected restored balance: %+v", balance)
	}
	if _, err := restored.ReleaseReservation(ctx, "order-1", 7); err != nil {
		t.Fatal(err)
	}
	balance, err = restored.Balance(ctx, 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 90 || balance.Frozen != 0 {
		t.Fatalf("unexpected released balance: %+v", balance)
	}
	ledger, err := restored.Ledger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(ledger) != 0 {
		t.Fatalf("ledger retained in hot state: %d", len(ledger))
	}
}
