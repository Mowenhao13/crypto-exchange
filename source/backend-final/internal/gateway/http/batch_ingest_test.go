package httpapi

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	accountdurable "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account/durable"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
)

func TestAppendBatchPreservesOrderAndSettlesMatchingCommands(t *testing.T) {
	exchange := newBatchIngestTestExchange(t, []int64{7, 8})

	commands := []command.Command{
		{
			Kind:      command.KindPlaceLimit,
			Market:    string(MarketETH),
			OrderID:   1,
			UserID:    7,
			Size:      1_000_000,
			Price:     100_000_000,
			Bid:       true,
			Timestamp: 1,
		},
		{
			Kind:      command.KindPlaceLimit,
			Market:    string(MarketETH),
			OrderID:   2,
			UserID:    8,
			Size:      1_000_000,
			Price:     100_000_000,
			Bid:       false,
			Timestamp: 2,
		},
	}
	payloads := make([][]byte, len(commands))
	for i := range commands {
		var err error
		payloads[i], err = command.Encode(commands[i])
		if err != nil {
			t.Fatal(err)
		}
	}

	results, err := exchange.AppendBatch(context.Background(), payloads)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(payloads) {
		t.Fatalf("results=%d want=%d", len(results), len(payloads))
	}
	for i := range results {
		if results[i].Err != nil {
			t.Fatalf("result %d: %v", i, results[i].Err)
		}
		if results[i].Index != uint64(i+1) {
			t.Fatalf("result %d index=%d want=%d", i, results[i].Index, i+1)
		}
	}
	book := exchange.orderbooks[MarketETH]
	if book.ActiveOrderCount() != 0 {
		t.Fatalf("active orders=%d want=0", book.ActiveOrderCount())
	}
	if trades := exchange.tradeCount.Load(); trades != 1 {
		t.Fatalf("trade count=%d want=1", trades)
	}
}

func TestAppendBatchHandlesHotMarketBatchAbove1024Commands(t *testing.T) {
	exchange := newBatchIngestTestExchange(t, []int64{7})

	const batchSize = 1_500
	commands := make([]command.Command, batchSize)
	payloads := make([][]byte, batchSize)
	for i := 0; i < batchSize; i++ {
		commands[i] = command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    string(MarketETH),
			OrderID:   engine.OrderID(i + 1),
			UserID:    7,
			Size:      1_000_000,
			Price:     engine.PriceTicks(100_000_000 + i),
			Bid:       true,
			Timestamp: int64(i + 1),
		}
		var err error
		payloads[i], err = command.Encode(commands[i])
		if err != nil {
			t.Fatal(err)
		}
	}

	results, err := exchange.AppendBatch(context.Background(), payloads)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != batchSize {
		t.Fatalf("results=%d want=%d", len(results), batchSize)
	}
	for i := range results {
		if results[i].Err != nil {
			t.Fatalf("result %d: %v", i, results[i].Err)
		}
		if results[i].Index != uint64(i+1) {
			t.Fatalf("result %d index=%d want=%d", i, results[i].Index, i+1)
		}
	}
	if active := exchange.orderbooks[MarketETH].ActiveOrderCount(); active != batchSize {
		t.Fatalf("active orders=%d want=%d", active, batchSize)
	}
}

type releaseCountingStore struct {
	*account.MemoryStore

	mu           sync.Mutex
	releaseCalls int
	released     []string
}

type ensureCountingStore struct {
	*account.MemoryStore

	mu    sync.Mutex
	calls int
}

type overloadToggleStore struct {
	*account.MemoryStore
	overload bool
}

func (s *overloadToggleStore) ReserveBatch(
	ctx context.Context,
	requests []account.ReservationRequest,
	createdAt int64,
) []error {
	results := make([]error, len(requests))
	if s.overload {
		for i := range results {
			results[i] = accountdurable.ErrProjectionOverloaded
		}
		return results
	}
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

func (s *ensureCountingStore) EnsureAccounts(
	ctx context.Context,
	userID int64,
	currencies []string,
	updatedAt int64,
) ([]account.BalanceSnapshot, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return s.MemoryStore.EnsureAccounts(ctx, userID, currencies, updatedAt)
}

func TestEnsureAssetsCachedSkipsRepeatedAccountBatches(t *testing.T) {
	store := &ensureCountingStore{MemoryStore: account.NewMemoryStore()}
	exchange := newBatchIngestTestExchange(t, []int64{7}, store)

	for i := 0; i < 3; i++ {
		if err := exchange.ensureAssetsCached(context.Background(), 7, "ETH", "USDT"); err != nil {
			t.Fatal(err)
		}
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.calls != 1 {
		t.Fatalf("EnsureAccounts calls=%d want=1", store.calls)
	}
}

func (s *releaseCountingStore) ReleaseReservations(
	ctx context.Context,
	reservationIDs []string,
	createdAt int64,
) ([]account.Amount, []error) {
	s.mu.Lock()
	s.releaseCalls++
	s.released = append(s.released, reservationIDs...)
	s.mu.Unlock()
	amounts := make([]account.Amount, len(reservationIDs))
	errs := make([]error, len(reservationIDs))
	for i, reservationID := range reservationIDs {
		amounts[i], errs[i] = s.MemoryStore.ReleaseReservation(
			ctx,
			reservationID,
			createdAt,
		)
	}
	return amounts, errs
}

func TestAppendBatchReleasesCanceledReservationsAsOneOrderedBatch(t *testing.T) {
	store := &releaseCountingStore{MemoryStore: account.NewMemoryStore()}
	exchange := newBatchIngestTestExchange(t, []int64{7}, store)

	placePayloads := make([][]byte, 2)
	for i := range placePayloads {
		payload, err := command.Encode(command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    string(MarketETH),
			OrderID:   engine.OrderID(i + 1),
			UserID:    7,
			Size:      1_000_000,
			Price:     engine.PriceTicks(100_000_000 + i),
			Bid:       true,
			Timestamp: int64(i + 1),
		})
		if err != nil {
			t.Fatal(err)
		}
		placePayloads[i] = payload
	}
	if results, err := exchange.AppendBatch(context.Background(), placePayloads); err != nil {
		t.Fatal(err)
	} else {
		for i := range results {
			if results[i].Err != nil {
				t.Fatalf("place %d: %v", i, results[i].Err)
			}
		}
	}

	cancelPayloads := make([][]byte, 2)
	for i := range cancelPayloads {
		payload, err := command.Encode(command.Command{
			Kind:      command.KindCancel,
			Market:    string(MarketETH),
			OrderID:   engine.OrderID(i + 1),
			UserID:    7,
			Timestamp: int64(i + 3),
		})
		if err != nil {
			t.Fatal(err)
		}
		cancelPayloads[i] = payload
	}
	if results, err := exchange.AppendBatch(context.Background(), cancelPayloads); err != nil {
		t.Fatal(err)
	} else {
		for i := range results {
			if results[i].Err != nil {
				t.Fatalf("cancel %d: %v", i, results[i].Err)
			}
		}
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if store.releaseCalls != 1 {
		t.Fatalf("release calls=%d want=1", store.releaseCalls)
	}
	if len(store.released) != 2 ||
		store.released[0] != orderReservationID(1) ||
		store.released[1] != orderReservationID(2) {
		t.Fatalf("released reservations=%v", store.released)
	}
	if active := exchange.orderbooks[MarketETH].ActiveOrderCount(); active != 0 {
		t.Fatalf("active orders=%d want=0", active)
	}
}

func TestAppendBatchRejectsMixedBatchAtomicallyOnProjectionOverload(t *testing.T) {
	store := &overloadToggleStore{MemoryStore: account.NewMemoryStore()}
	exchange := newBatchIngestTestExchange(t, []int64{7}, store)

	place := func(orderID engine.OrderID) []byte {
		payload, err := command.Encode(command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    string(MarketETH),
			OrderID:   orderID,
			UserID:    7,
			Size:      1_000_000,
			Price:     engine.PriceTicks(100_000_000 + int64(orderID)),
			Bid:       true,
			Timestamp: int64(orderID),
		})
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}
	results, err := exchange.AppendBatch(context.Background(), [][]byte{place(1)})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Err != nil {
		t.Fatalf("initial place results=%+v", results)
	}

	cancelPayload, err := command.Encode(command.Command{
		Kind:      command.KindCancel,
		Market:    string(MarketETH),
		OrderID:   1,
		UserID:    7,
		Timestamp: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	store.overload = true
	results, err = exchange.AppendBatch(context.Background(), [][]byte{
		cancelPayload,
		place(2),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("mixed batch results=%d want=2", len(results))
	}
	for i, result := range results {
		if !errors.Is(result.Err, accountdurable.ErrProjectionOverloaded) {
			t.Fatalf("result %d error=%v", i, result.Err)
		}
	}
	if active := exchange.orderbooks[MarketETH].ActiveOrderCount(); active != 1 {
		t.Fatalf("active orders=%d want existing order retained", active)
	}
	if _, ok := exchange.orderbooks[MarketETH].OpenOrder(1); !ok {
		t.Fatal("existing order was canceled by a rejected mixed batch")
	}
	if _, ok := exchange.orderbooks[MarketETH].OpenOrder(2); ok {
		t.Fatal("new order from a rejected mixed batch was accepted")
	}
}

func newBatchIngestTestExchange(t *testing.T, userIDs []int64, stores ...account.Store) *Exchange {
	t.Helper()
	t.Setenv("EXCHANGE_DATA_DIR", t.TempDir())
	t.Setenv("EXCHANGE_INGEST_SOCKET", "off")
	t.Setenv("EXCHANGE_SNAPSHOT_INTERVAL", "1h")
	t.Setenv("SEQUENCER_NODE_ID", "3")
	t.Setenv("EXCHANGE_BATCH_POOL_WORKERS", "64")
	t.Setenv("EXCHANGE_BATCH_POOL_BURST_WORKERS", "64")

	users := userservice.NewService(userservice.NewMemoryStore())
	var store account.Store
	if len(stores) > 0 {
		store = stores[0]
	}
	accounts := account.NewService(store)
	for _, userID := range userIDs {
		if err := users.EnsureSystemUser(context.Background(), userID, "batch"); err != nil {
			t.Fatal(err)
		}
		for _, currency := range []string{"ETH", "USDT"} {
			if _, err := accounts.EnsureAccount(context.Background(), userID, currency); err != nil {
				t.Fatal(err)
			}
			if _, err := accounts.Deposit(
				context.Background(),
				userID,
				currency,
				account.Amount(1_000_000_000_000),
			); err != nil {
				t.Fatal(err)
			}
		}
	}
	authService := newHTTPTestAuthService(t, users)
	exchange, err := NewExchange(exchangePrivateKey, nil, users, accounts, authService)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := exchange.Close(); err != nil {
			t.Errorf("close exchange: %v", err)
		}
	})

	return exchange
}
