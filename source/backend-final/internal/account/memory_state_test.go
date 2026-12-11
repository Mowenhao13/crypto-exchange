package account

import (
	"context"
	"errors"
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

func TestMemoryStoreTracksChangedBalancesByVersion(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if _, err := store.EnsureAccount(ctx, 7, "USDT", 1); err != nil {
		t.Fatal(err)
	}
	balances, firstVersion := store.ChangedBalances()
	if len(balances) != 1 || balances[0].UserID != 7 || balances[0].Currency != "USDT" {
		t.Fatalf("first changed balances=%+v", balances)
	}
	if _, err := store.CreditDeposit(ctx, "deposit", 7, "USDT", 10, 2); err != nil {
		t.Fatal(err)
	}
	store.AckChangedBalances(firstVersion)
	balances, secondVersion := store.ChangedBalances()
	if secondVersion <= firstVersion {
		t.Fatalf("versions first=%d second=%d", firstVersion, secondVersion)
	}
	if len(balances) != 1 || balances[0].Available != 10 {
		t.Fatalf("second changed balances=%+v", balances)
	}
	store.AckChangedBalances(secondVersion)
	if balances, _ := store.ChangedBalances(); len(balances) != 0 {
		t.Fatalf("changed balances after ack=%+v", balances)
	}
	all, _ := store.AllBalances()
	if len(all) != 1 || all[0].Available != 10 {
		t.Fatalf("all balances=%+v", all)
	}
}

func TestMemoryStoreReleasesReservationsInOneBatch(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if _, err := store.EnsureAccount(ctx, 7, "USDT", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreditDeposit(ctx, "deposit", 7, "USDT", 100, 2); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"r1", "r2"} {
		if err := store.Reserve(ctx, id, 7, "USDT", 30, 3); err != nil {
			t.Fatal(err)
		}
	}
	amounts, errs := store.ReleaseReservations(
		ctx,
		[]string{"r1", "r2", "r1", "missing"},
		4,
	)
	if amounts[0] != 30 || amounts[1] != 30 || amounts[2] != 0 || amounts[3] != 0 {
		t.Fatalf("amounts=%v", amounts)
	}
	if errs[0] != nil || errs[1] != nil ||
		!errors.Is(errs[2], ErrReservationNotFound) ||
		!errors.Is(errs[3], ErrReservationNotFound) {
		t.Fatalf("errors=%v", errs)
	}
	balance, err := store.Balance(ctx, 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 100 || balance.Frozen != 0 {
		t.Fatalf("balance=%+v", balance)
	}
}

func TestMemoryStoreKeepsInflightBalanceChangesUntilAck(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if _, err := store.EnsureAccount(ctx, 7, "USDT", 1); err != nil {
		t.Fatal(err)
	}
	first := store.TakeChangedBalances()
	firstSnapshots := first.Snapshots()
	if len(firstSnapshots) != 1 || firstSnapshots[0].Available != 0 {
		t.Fatalf("first snapshots=%+v", firstSnapshots)
	}
	if _, err := store.CreditDeposit(ctx, "deposit", 7, "USDT", 10, 2); err != nil {
		t.Fatal(err)
	}
	retry := store.TakeChangedBalances()
	if retry != first {
		t.Fatal("unacknowledged changes were not retained as the in-flight batch")
	}
	if got := retry.Snapshots(); len(got) != 1 || got[0].Available != 0 {
		t.Fatalf("retry snapshots=%+v", got)
	}
	first.Ack()
	second := store.TakeChangedBalances()
	secondSnapshots := second.Snapshots()
	if second.Version() <= first.Version() {
		t.Fatalf("versions first=%d second=%d", first.Version(), second.Version())
	}
	if len(secondSnapshots) != 1 || secondSnapshots[0].Available != 10 {
		t.Fatalf("second snapshots=%+v", secondSnapshots)
	}
	second.Ack()
	if third := store.TakeChangedBalances(); len(third.Snapshots()) != 0 {
		t.Fatalf("unexpected third snapshots=%+v", third.Snapshots())
	}
}

func TestMemoryStoreUsesNumericOrderReservationIndex(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	if _, err := store.EnsureAccount(ctx, 7, "USDT", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreditDeposit(ctx, "deposit", 7, "USDT", 100, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Reserve(ctx, "order:9001", 7, "USDT", 30, 3); err != nil {
		t.Fatal(err)
	}
	if len(store.orderReservations) != 1 || len(store.reservations) != 0 {
		t.Fatalf("reservation indexes order=%d string=%d", len(store.orderReservations), len(store.reservations))
	}
	if _, err := store.ReleaseReservation(ctx, "order:9001", 4); err != nil {
		t.Fatal(err)
	}
	if len(store.orderReservations) != 0 {
		t.Fatalf("order reservations after release=%d", len(store.orderReservations))
	}
	if err := store.Reserve(ctx, "external-reservation", 7, "USDT", 10, 5); err != nil {
		t.Fatal(err)
	}
	if len(store.reservations) != 1 {
		t.Fatalf("string reservations=%d want=1", len(store.reservations))
	}
}

func TestMemoryStoreReserveOrderUsesNumericFastPath(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore(MemoryStoreOptions{KeepLedger: false})
	if _, err := store.EnsureAccount(ctx, 7, "USDT", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreditDeposit(ctx, "deposit", 7, "USDT", 100, 2); err != nil {
		t.Fatal(err)
	}
	if err := store.ReserveOrder(ctx, 9001, 7, "USDT", 30, 3); err != nil {
		t.Fatal(err)
	}
	if len(store.orderReservations) != 1 || len(store.reservations) != 0 {
		t.Fatalf("reservation indexes order=%d string=%d", len(store.orderReservations), len(store.reservations))
	}
	if released, err := store.ReleaseReservationOrder(ctx, 9001, 4); err != nil || released != 30 {
		t.Fatalf("release=%d err=%v", released, err)
	}
	if len(store.orderReservations) != 0 {
		t.Fatalf("order reservations after release=%d", len(store.orderReservations))
	}
}
