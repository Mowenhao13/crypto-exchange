package durable

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestStoreBootstrapsSnapshotsAndSealsRuntimeMutations(t *testing.T) {
	ctx := context.Background()
	config := testConfig(t, newRecordingProjection())
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	service := account.NewService(store)
	ensureDurableAccount(t, service, 7, "USDT")
	if _, err := service.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}
	results := service.ReserveBatch(ctx, []account.ReservationRequest{
		{ReservationID: "order-1", UserID: 7, Currency: "USDT", Amount: 30},
		{ReservationID: "order-2", UserID: 7, Currency: "USDT", Amount: 20},
	})
	for i, result := range results {
		if result != nil {
			t.Fatalf("reserve %d: %v", i, result)
		}
	}
	if _, releaseErrs := service.ReleaseReservations(ctx, []string{"order-2"}); releaseErrs[0] != nil {
		t.Fatal(releaseErrs[0])
	}
	assertDurableBalance(t, service, 7, "USDT", 70, 30)
	if err := store.CaptureSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(config.Directory, "wal")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("runtime account WAL exists: %v", err)
	}
	if err := store.SealBootstrap(); err != nil {
		t.Fatal(err)
	}
	if err := store.Reserve(ctx, "sealed", 7, "USDT", 1, time.Now().UnixMilli()); !errors.Is(err, ErrUnifiedMutationRequired) {
		t.Fatalf("reserve after seal error=%v want=%v", err, ErrUnifiedMutationRequired)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertDurableBalance(t, account.NewService(reopened), 7, "USDT", 70, 30)
}

func TestUnifiedTransactionsRestoreFromSingleCommandIndex(t *testing.T) {
	ctx := context.Background()
	projection := newRecordingProjection()
	config := testConfig(t, projection)
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	service := account.NewService(store)
	ensureDurableAccount(t, service, 7, "USDT")
	if _, err := service.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}

	manager, ok := service.UnifiedTransactions()
	if !ok {
		t.Fatal("durable store does not expose unified transactions")
	}
	if err := manager.BeginUnifiedTransaction(1); err != nil {
		t.Fatal(err)
	}
	mutationErrors := manager.ApplyUnifiedMutations(ctx, []account.Mutation{{
		Kind:          account.MutationReserve,
		UserID:        7,
		Currency:      "USDT",
		ReservationID: "order-1",
		Amount:        30,
		CreatedAt:     100,
	}})
	if mutationErrors[0] != nil {
		t.Fatal(mutationErrors[0])
	}
	if err := manager.FinishUnifiedTransaction(1); err != nil {
		t.Fatal(err)
	}
	if got := manager.UnifiedCommandIndex(); got != 1 {
		t.Fatalf("unified command index=%d want=1", got)
	}
	assertDurableBalance(t, service, 7, "USDT", 70, 30)
	if err := store.projectCompactBalances(ctx, true); err != nil {
		t.Fatal(err)
	}
	stats := store.AccountStats()
	if stats.UnifiedCommandIndex != 1 || stats.ProjectionIndex != 1 || stats.ProjectionLag != 0 {
		t.Fatalf("unexpected account stats: %+v", stats)
	}
	if err := store.CaptureSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedService := account.NewService(reopened)
	reopenedManager, ok := reopenedService.UnifiedTransactions()
	if !ok {
		t.Fatal("reopened store does not expose unified transactions")
	}
	if got := reopenedManager.UnifiedCommandIndex(); got != 1 {
		t.Fatalf("recovered unified command index=%d want=1", got)
	}
	assertDurableBalance(t, reopenedService, 7, "USDT", 70, 30)
}

func TestStoreMigratesLegacyAccountWALOnce(t *testing.T) {
	config := testConfig(t, newRecordingProjection())
	if err := os.MkdirAll(config.Directory, 0o750); err != nil {
		t.Fatal(err)
	}
	walDir := filepath.Join(config.Directory, "wal")
	journal, err := wal.Open(walDir, config.LegacyWALOptions)
	if err != nil {
		t.Fatal(err)
	}
	operations := []operation{
		{
			Kind:      account.MutationEnsureAccount,
			UserID:    7,
			Currency:  "USDT",
			UpdatedAt: 1,
		},
		{
			Kind:      account.MutationCreditDeposit,
			Reference: "legacy-deposit",
			UserID:    7,
			Currency:  "USDT",
			Amount:    100,
			CreatedAt: 2,
		},
		{
			Kind:          account.MutationReserve,
			ReservationID: "legacy-order",
			UserID:        7,
			Currency:      "USDT",
			Amount:        30,
			CreatedAt:     3,
		},
	}
	for i := range operations {
		payload, err := encodeOperation(operations[i])
		if err != nil {
			t.Fatal(err)
		}
		future, err := journal.Append(context.Background(), payload)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	assertDurableBalance(t, account.NewService(store), 7, "USDT", 70, 30)
	if _, err := os.Stat(walDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("legacy WAL still active: %v", err)
	}
	if _, err := os.Stat(walDir + ".migrated"); err != nil {
		t.Fatalf("migrated WAL archive: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertDurableBalance(t, account.NewService(reopened), 7, "USDT", 70, 30)
}

func TestCompactProjectionDoesNotBlockUnifiedHotPath(t *testing.T) {
	projection := newRecordingProjection()
	projection.blockNext = make(chan struct{})
	projection.release = make(chan struct{})
	config := testConfig(t, projection)
	config.BalanceProjectionInterval = 5 * time.Millisecond
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		select {
		case <-projection.release:
		default:
			close(projection.release)
		}
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("close store: %v", closeErr)
		}
	}()
	service := account.NewService(store)
	ensureDurableAccount(t, service, 7, "USDT")
	select {
	case <-projection.blockNext:
	case <-time.After(time.Second):
		t.Fatal("compact projection did not block")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	if _, err := service.Deposit(ctx, 7, "USDT", 10); err != nil {
		t.Fatalf("bootstrap mutation blocked on compact projection: %v", err)
	}
}

type recordingProjection struct {
	*account.MemoryStore
	mu        sync.Mutex
	calls     int
	blockNext chan struct{}
	release   chan struct{}
	once      sync.Once
}

func newRecordingProjection() *recordingProjection {
	return &recordingProjection{MemoryStore: account.NewMemoryStore()}
}

func (p *recordingProjection) ProjectBalances(
	ctx context.Context,
	_ []account.BalanceSnapshot,
) error {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	if p.blockNext != nil {
		p.once.Do(func() { close(p.blockNext) })
		select {
		case <-p.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func testConfig(t *testing.T, projection account.Store) Config {
	t.Helper()
	return Config{
		Directory:                 filepath.Join(t.TempDir(), "account"),
		Projection:                projection,
		SnapshotInterval:          time.Hour,
		HistoryLimit:              1_024,
		ProjectionDrainTimeout:    5 * time.Second,
		BalanceProjectionInterval: 5 * time.Millisecond,
		LegacyWALOptions:          wal.Options{MaxSegmentBytes: 64 << 10},
	}
}

func ensureDurableAccount(
	t *testing.T,
	service *account.Service,
	userID int64,
	currency string,
) {
	t.Helper()
	if _, err := service.EnsureAccount(context.Background(), userID, currency); err != nil {
		t.Fatal(err)
	}
}

func assertDurableBalance(
	t *testing.T,
	service *account.Service,
	userID int64,
	currency string,
	available account.Amount,
	frozen account.Amount,
) {
	t.Helper()
	balance, err := service.Balance(context.Background(), userID, currency)
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != available || balance.Frozen != frozen {
		t.Fatalf(
			"balance user=%d currency=%s available=%d frozen=%d want=%d/%d",
			userID,
			currency,
			balance.Available,
			balance.Frozen,
			available,
			frozen,
		)
	}
}

func TestConcurrentCaptureSnapshotsSerializesPublish(t *testing.T) {
	ctx := context.Background()
	config := testConfig(t, newRecordingProjection())
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	service := account.NewService(store)
	ensureDurableAccount(t, service, 7, "USDT")
	if _, err := service.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}

	const publishers = 16
	start := make(chan struct{})
	errs := make(chan error, publishers)
	var wg sync.WaitGroup
	wg.Add(publishers)
	for i := 0; i < publishers; i++ {
		go func() {
			defer wg.Done()
			<-start
			// Force every publisher through the write path instead of letting
			// later callers short-circuit on an unchanged snapshot.
			store.changeVersion.Add(1)
			errs <- store.CaptureSnapshot(ctx)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent snapshot: %v", err)
		}
	}

	if _, ok, err := loadSnapshot(store.snapshotPath); err != nil {
		t.Fatalf("load published snapshot: %v", err)
	} else if !ok {
		t.Fatal("snapshot was not published")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestUnifiedTransactionWaitersAdvanceByIndex(t *testing.T) {
	config := testConfig(t, newRecordingProjection())
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	manager, ok := account.NewService(store).UnifiedTransactions()
	if !ok {
		t.Fatal("durable store does not expose unified transactions")
	}

	if err := manager.BeginUnifiedTransaction(1); err != nil {
		t.Fatal(err)
	}
	secondDone := make(chan error, 1)
	go func() {
		if err := manager.BeginUnifiedTransaction(2); err != nil {
			secondDone <- err
			return
		}
		secondDone <- manager.FinishUnifiedTransaction(2)
	}()

	deadline := time.Now().Add(time.Second)
	for {
		store.unifiedOrderMu.Lock()
		_, waiting := store.unifiedWaiters[2]
		store.unifiedOrderMu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second unified transaction did not register a waiter")
		}
		time.Sleep(time.Millisecond)
	}

	if err := manager.FinishUnifiedTransaction(1); err != nil {
		t.Fatal(err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second unified transaction: %v", err)
	}
	if got := manager.UnifiedCommandIndex(); got != 2 {
		t.Fatalf("unified command index=%d want=2", got)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAccountStatsReportsProjectionLagByAge(t *testing.T) {
	store := &Store{}
	store.unifiedIndex.Store(10)
	store.projectedIndex.Store(9)
	store.projectionBacklogSinceNano.Store(time.Now().Add(-1500 * time.Millisecond).UnixNano())

	stats := store.AccountStats()
	if stats.ProjectionLag != 1 {
		t.Fatalf("projection lag=%d want=1", stats.ProjectionLag)
	}
	if stats.ProjectionLagSeconds < 1 {
		t.Fatalf("projection lag seconds=%f want >= 1", stats.ProjectionLagSeconds)
	}

	store.projectedIndex.Store(10)
	stats = store.AccountStats()
	if stats.ProjectionLag != 0 || stats.ProjectionLagSeconds != 0 {
		t.Fatalf("caught-up projection stats=%+v", stats)
	}
}

func TestAccountStatsUsesOldestUnprojectedCommandTime(t *testing.T) {
	store := &Store{unifiedCommandTimes: make([]int64, 8)}
	store.unifiedIndex.Store(10)
	store.projectedIndex.Store(7)
	store.unifiedCommandTimes[8%8] = time.Now().Add(-2 * time.Second).UnixNano()
	store.unifiedCommandTimes[9%8] = time.Now().Add(-1 * time.Second).UnixNano()
	store.unifiedCommandTimes[10%8] = time.Now().UnixNano()
	store.projectionBacklogSinceNano.Store(time.Now().Add(-10 * time.Second).UnixNano())

	stats := store.AccountStats()
	if stats.ProjectionLag != 3 {
		t.Fatalf("projection lag=%d want=3", stats.ProjectionLag)
	}
	if stats.ProjectionLagSeconds < 1.5 || stats.ProjectionLagSeconds > 3 {
		t.Fatalf("projection lag seconds=%f want oldest command age near 2s", stats.ProjectionLagSeconds)
	}
}

func TestPipelinedTransactionsAllowSpeculativeReservationsAndOrderedFinish(t *testing.T) {
	ctx := context.Background()
	store, err := Open(testConfig(t, newRecordingProjection()))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	service := account.NewService(store)
	ensureDurableAccount(t, service, 7, "USDT")
	if _, err := service.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}
	pipeline, ok := service.PipelinedTransactions()
	if !ok {
		t.Fatal("durable store does not expose pipelined transactions")
	}
	pipeline.EnablePipelinedTransactions()
	if err := pipeline.BeginPipelinedTransaction(1); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.ApplyPipelinedMutation(ctx, 1, account.Mutation{
		Kind:          account.MutationReserve,
		UserID:        7,
		Currency:      "USDT",
		ReservationID: "command-1",
		Amount:        80,
		CreatedAt:     1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.BeginPipelinedTransaction(2); err != nil {
		t.Fatal(err)
	}
	err = pipeline.ApplyPipelinedMutation(ctx, 2, account.Mutation{
		Kind:          account.MutationReserve,
		UserID:        7,
		Currency:      "USDT",
		ReservationID: "command-2",
		Amount:        50,
		CreatedAt:     2,
	})
	if !errors.Is(err, account.ErrInsufficientFunds) {
		t.Fatalf("speculative reserve error=%v want insufficient funds", err)
	}
	if err := pipeline.ApplyPipelinedMutation(ctx, 1, account.Mutation{
		Kind:          account.MutationReleaseReservation,
		ReservationID: "command-1",
		CreatedAt:     3,
	}); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.ApplyPipelinedMutation(ctx, 2, account.Mutation{
		Kind:          account.MutationReserve,
		UserID:        7,
		Currency:      "USDT",
		ReservationID: "command-2",
		Amount:        50,
		CreatedAt:     4,
	}); err != nil {
		t.Fatalf("retry reserve after earlier release: %v", err)
	}
	if err := pipeline.FinishPipelinedTransaction(2); err == nil {
		t.Fatal("finish pipelined transaction accepted an out-of-order index")
	}
	if err := pipeline.FinishPipelinedTransaction(1); err != nil {
		t.Fatal(err)
	}
	if err := pipeline.FinishPipelinedTransaction(2); err != nil {
		t.Fatal(err)
	}
	if got := pipeline.PreparedCommandIndex(); got != 2 {
		t.Fatalf("prepared index=%d want=2", got)
	}
	if got := pipeline.UnifiedCommandIndex(); got != 2 {
		t.Fatalf("unified index=%d want=2", got)
	}
	assertDurableBalance(t, service, 7, "USDT", 50, 50)
}

func TestPipelinedTransactionsBatchBeginApplyAndFinish(t *testing.T) {
	ctx := context.Background()
	store, err := Open(testConfig(t, newRecordingProjection()))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	service := account.NewService(store)
	ensureDurableAccount(t, service, 7, "USDT")
	if _, err := service.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}
	manager, ok := any(store).(account.BatchPipelinedTransactionManager)
	if !ok {
		t.Fatal("durable store does not expose batch pipelined transactions")
	}
	pipeline := account.PipelinedTransactionManager(store)
	pipeline.EnablePipelinedTransactions()
	indexes := []uint64{1, 2, 3}
	if err := manager.BeginPipelinedTransactions(indexes); err != nil {
		t.Fatal(err)
	}
	results := store.ApplyPipelinedMutations(ctx, []account.Mutation{
		{Kind: account.MutationReserve, ReservationOrderID: 101, UserID: 7, Currency: "USDT", Amount: 10, CreatedAt: 1},
		{Kind: account.MutationReserve, ReservationOrderID: 102, UserID: 7, Currency: "USDT", Amount: 20, CreatedAt: 2},
		{Kind: account.MutationReleaseReservation, ReservationOrderID: 101, CreatedAt: 3},
	})
	for i, result := range results {
		if result != nil {
			t.Fatalf("batch mutation %d: %v", i, result)
		}
	}
	if err := manager.FinishPipelinedTransactions(indexes); err != nil {
		t.Fatal(err)
	}
	if got := pipeline.UnifiedCommandIndex(); got != 3 {
		t.Fatalf("unified index=%d want=3", got)
	}
	assertDurableBalance(t, service, 7, "USDT", 80, 20)
}
