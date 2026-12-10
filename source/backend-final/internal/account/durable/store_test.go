package durable

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestStoreRecoversFromSnapshotAndWAL(t *testing.T) {
	ctx := context.Background()
	projection := account.NewMemoryStore()
	config := testConfig(t, projection)

	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	service := account.NewService(store)
	ensureDurableAccount(t, service, 7, "USDT")
	ensureDurableAccount(t, service, 8, "USDT")
	if _, err := service.Deposit(ctx, 7, "USDT", 100); err != nil {
		t.Fatal(err)
	}
	results := service.ReserveBatch(ctx, []account.ReservationRequest{
		{ReservationID: "order-1", UserID: 7, Currency: "USDT", Amount: 30},
		{ReservationID: "order-2", UserID: 7, Currency: "USDT", Amount: 40},
	})
	for i, result := range results {
		if result != nil {
			t.Fatalf("reserve %d: %v", i, result)
		}
	}
	_, releaseErrs := service.ReleaseReservations(ctx, []string{"order-2"})
	if releaseErrs[0] != nil {
		t.Fatal(releaseErrs[0])
	}
	if err := service.SettleReservation(ctx, "fill-1", "order-1", 8, 10); err != nil {
		t.Fatal(err)
	}
	assertDurableBalance(t, service, 7, "USDT", 70, 20)
	assertDurableBalance(t, service, 8, "USDT", 10, 0)

	if err := store.captureAndPublishSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	base, err := store.journal.BaseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if base <= 1 {
		t.Fatalf("WAL base=%d, want snapshot truncation", base)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	reopenedService := account.NewService(reopened)
	assertDurableBalance(t, reopenedService, 7, "USDT", 70, 20)
	assertDurableBalance(t, reopenedService, 8, "USDT", 10, 0)
	assertDurableBalance(t, account.NewService(projection), 7, "USDT", 70, 20)
	released, err := reopenedService.ReleaseReservation(ctx, "order-1")
	if err != nil {
		t.Fatal(err)
	}
	if released != 20 {
		t.Fatalf("released=%d want=20", released)
	}
	assertDurableBalance(t, reopenedService, 7, "USDT", 90, 0)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestUnifiedTransactionsBypassAccountWALAndPersistCommandIndex(t *testing.T) {
	ctx := context.Background()
	projection := account.NewMemoryStore()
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
	journalBefore := store.journal.DurableIndex()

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
	if got := store.journal.DurableIndex(); got != journalBefore {
		t.Fatalf("account WAL advanced from %d to %d for unified transaction", journalBefore, got)
	}
	assertDurableBalance(t, service, 7, "USDT", 70, 30)

	if err := service.CaptureSnapshot(ctx); err != nil {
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
	reopenedManager, ok := account.NewService(reopened).UnifiedTransactions()
	if !ok {
		t.Fatal("reopened store does not expose unified transactions")
	}
	if got := reopenedManager.UnifiedCommandIndex(); got != 1 {
		t.Fatalf("unified command index=%d want=1", got)
	}
	assertDurableBalance(t, account.NewService(reopened), 7, "USDT", 70, 30)
}

func TestStoreCoalescesConcurrentReservations(t *testing.T) {
	ctx := context.Background()
	projection := account.NewMemoryStore()
	config := testConfig(t, projection)
	config.MaxProjectionLag = 1_024
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("close store: %v", closeErr)
		}
	}()
	service := account.NewService(store)
	ensureDurableAccount(t, service, 7, "USDT")
	if _, err := service.Deposit(ctx, 7, "USDT", 1_000); err != nil {
		t.Fatal(err)
	}

	const reservations = 128
	done := make(chan error, reservations)
	for i := 0; i < reservations; i++ {
		go func(index int) {
			done <- service.Reserve(
				ctx,
				"concurrent-"+time.Unix(int64(index), 0).Format("150405"),
				7,
				"USDT",
				1,
			)
		}(i)
	}
	for i := 0; i < reservations; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	stats := store.AccountStats()
	if stats.MaxBatch < 2 {
		t.Fatalf("writer did not coalesce requests: max_batch=%d", stats.MaxBatch)
	}
	balance, err := service.Balance(ctx, 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 872 || balance.Frozen != 128 {
		t.Fatalf("unexpected balance: %+v", balance)
	}
}

func TestStoreRecoversWALTailAfterAbruptStop(t *testing.T) {
	ctx := context.Background()
	projection := account.NewMemoryStore()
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
	if err := store.captureAndPublishSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if err := service.Reserve(ctx, "tail-order", 7, "USDT", 25); err != nil {
		t.Fatal(err)
	}
	crashForTest(t, store)

	reopened, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	reopenedService := account.NewService(reopened)
	assertDurableBalance(t, reopenedService, 7, "USDT", 75, 25)
	if released, err := reopenedService.ReleaseReservation(ctx, "tail-order"); err != nil {
		t.Fatal(err)
	} else if released != 25 {
		t.Fatalf("released=%d want=25", released)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStoreAppliesProjectionLagBackpressure(t *testing.T) {
	ctx := context.Background()
	projection := &blockingProjection{
		MemoryStore: account.NewMemoryStore(),
		blocked:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	config := testConfig(t, projection)
	config.MaxProjectionLag = 1
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("close store: %v", closeErr)
		}
	}()

	if _, err := store.EnsureAccount(ctx, 7, "USDT", 1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-projection.blocked:
	case <-time.After(time.Second):
		t.Fatal("projection did not block")
	}

	if _, err := store.EnsureAccount(ctx, 8, "USDT", 2); err != nil {
		t.Fatalf("completion-class write blocked on projection: %v", err)
	}
	if _, err := store.CreditDeposit(ctx, "deposit-8", 8, "USDT", 100, 3); err != nil {
		t.Fatalf("deposit blocked on projection: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- store.Reserve(ctx, "admission-8", 8, "USDT", 10, 4)
	}()
	select {
	case err := <-done:
		t.Fatalf("admission write bypassed projection backpressure: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(projection.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second write did not resume after projection advanced")
	}
}

func TestStoreProjectionWakeBroadcastsToAllWaiters(t *testing.T) {
	store := &Store{wake: make(chan struct{})}
	first := store.waitChannel()
	second := store.waitChannel()
	store.signalWake()
	for i, channel := range []<-chan struct{}{first, second} {
		select {
		case <-channel:
		default:
			t.Fatalf("waiter %d was not awakened", i)
		}
	}
}

func TestStoreRejectsAdmissionWhenProjectionOverloaded(t *testing.T) {
	ctx := context.Background()
	projection := &blockingProjection{
		MemoryStore: account.NewMemoryStore(),
		blocked:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	config := testConfig(t, projection)
	config.MaxProjectionLag = 1
	config.RejectProjectionOverload = true
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(projection.release)
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("close store: %v", closeErr)
		}
	}()
	if _, err := store.EnsureAccount(ctx, 7, "USDT", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreditDeposit(ctx, "deposit", 7, "USDT", 100, 2); err != nil {
		t.Fatal(err)
	}
	select {
	case <-projection.blocked:
	case <-time.After(time.Second):
		t.Fatal("projection did not block")
	}
	started := time.Now()
	err = store.Reserve(ctx, "overloaded", 7, "USDT", 10, 3)
	if !errors.Is(err, ErrProjectionOverloaded) {
		t.Fatalf("reserve error=%v", err)
	}
	if elapsed := time.Since(started); elapsed > 100*time.Millisecond {
		t.Fatalf("overload rejection took %s", elapsed)
	}
}

func TestStoreProjectsMultipleWALRecordsPerMutationBatch(t *testing.T) {
	ctx := context.Background()
	projection := &recordingBatchProjection{MemoryStore: account.NewMemoryStore()}
	config := testConfig(t, projection)
	config.ProjectionBatchSize = 32
	store, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("close store: %v", closeErr)
		}
	}()

	const accounts = 128
	done := make(chan error, accounts)
	for i := 0; i < accounts; i++ {
		go func(userID int64) {
			_, err := store.EnsureAccount(ctx, userID, "USDT", userID)
			done <- err
		}(int64(i + 100))
	}
	for i := 0; i < accounts; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Ledger(ctx); err != nil {
		t.Fatal(err)
	}
	projection.mu.Lock()
	batches := projection.batches
	maxBatch := projection.maxBatch
	projection.mu.Unlock()
	if batches == 0 || maxBatch < 2 {
		t.Fatalf("projection batches=%d max_batch=%d", batches, maxBatch)
	}
}

type blockingBalanceProjector struct {
	*account.MemoryStore
	blocked chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *blockingBalanceProjector) ProjectBalances(
	ctx context.Context,
	_ []account.BalanceSnapshot,
) error {
	p.once.Do(func() { close(p.blocked) })
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestStoreCompactProjectionBypassesProjectionBackpressure(t *testing.T) {
	projection := &blockingBalanceProjector{
		MemoryStore: account.NewMemoryStore(),
		blocked:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	config := testConfig(t, projection)
	config.CompactBalanceProjection = true
	config.BalanceProjectionInterval = 5 * time.Millisecond
	config.MaxProjectionLag = 1
	config.RejectProjectionOverload = true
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

	ctx := context.Background()
	if _, err := store.EnsureAccount(ctx, 7, "USDT", 1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-projection.blocked:
	case <-time.After(time.Second):
		t.Fatal("compact projection did not block")
	}

	writeCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	if _, err := store.CreditDeposit(writeCtx, "deposit", 7, "USDT", 10, 2); err != nil {
		t.Fatalf("hot-path write blocked on compact projection: %v", err)
	}
}

type blockingProjection struct {
	*account.MemoryStore
	blocked chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *blockingProjection) EnsureAccount(
	ctx context.Context,
	userID int64,
	currency string,
	updatedAt int64,
) (account.BalanceSnapshot, error) {
	p.once.Do(func() { close(p.blocked) })
	<-p.release
	return p.MemoryStore.EnsureAccount(ctx, userID, currency, updatedAt)
}

type recordingBatchProjection struct {
	*account.MemoryStore
	mu       sync.Mutex
	batches  int
	maxBatch int
}

func (p *recordingBatchProjection) ApplyMutations(
	ctx context.Context,
	mutations []account.Mutation,
) []error {
	p.mu.Lock()
	p.batches++
	if len(mutations) > p.maxBatch {
		p.maxBatch = len(mutations)
	}
	p.mu.Unlock()
	results := make([]error, len(mutations))
	for i, mutation := range mutations {
		_, err := operation(mutation).applyMemory(ctx, p.MemoryStore)
		if err != nil && !account.IsDomainError(err) {
			results[i] = err
		}
	}
	return results
}

func crashForTest(t *testing.T, store *Store) {
	t.Helper()
	store.stateMu.Lock()
	if !store.closed {
		store.closed = true
		close(store.stop)
		close(store.queue)
	}
	store.stateMu.Unlock()
	<-store.writerDone
	<-store.snapshotDone
	store.cancel()
	<-store.projectorDone
	if err := store.journal.Close(); err != nil {
		t.Fatal(err)
	}
}

func testConfig(t *testing.T, projection account.Store) Config {
	t.Helper()
	return Config{
		Directory:                 filepath.Join(t.TempDir(), "account"),
		Projection:                projection,
		QueueDepth:                1_024,
		MaxBatchSize:              64,
		MaxBatchDelay:             time.Millisecond,
		SnapshotInterval:          time.Hour,
		ProjectionCursorInterval:  10 * time.Millisecond,
		MaxProjectionLag:          1_024,
		ProjectionDrainTimeout:    5 * time.Second,
		SnapshotProjectionTimeout: 5 * time.Second,
		WALAppendTimeout:          5 * time.Second,
		WALOptions:                wal.Options{MaxSegmentBytes: 64 << 10},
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
