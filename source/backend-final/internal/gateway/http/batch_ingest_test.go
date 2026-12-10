package httpapi

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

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

func TestAppendBatchUsesOneUnifiedCommandTransactionWAL(t *testing.T) {
	t.Setenv("EXCHANGE_UNIFIED_COMMAND_WAL", "true")
	projection := account.NewMemoryStore()
	store, err := accountdurable.Open(accountdurable.Config{
		Directory:        t.TempDir(),
		Projection:       projection,
		SnapshotInterval: time.Hour,
		MaxBatchSize:     64,
		MaxBatchDelay:    time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close durable store: %v", err)
		}
	})
	exchange := newBatchIngestTestExchange(t, []int64{7, 8}, store)
	exchange.rememberEnsuredAssets(7, []string{"ETH", "USDT"})
	exchange.rememberEnsuredAssets(8, []string{"ETH", "USDT"})
	accountWALBefore := store.AccountStats().DurableIndex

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
		payloads[i], err = command.Encode(commands[i])
		if err != nil {
			t.Fatal(err)
		}
	}
	results, err := exchange.AppendBatch(context.Background(), payloads)
	if err != nil {
		t.Fatal(err)
	}
	for i := range results {
		if results[i].Err != nil {
			t.Fatalf("result %d: %v", i, results[i].Err)
		}
	}
	if got := store.AccountStats().DurableIndex; got != accountWALBefore {
		t.Fatalf("account WAL advanced from %d to %d for unified commands", accountWALBefore, got)
	}
	manager, ok := exchange.accounts.UnifiedTransactions()
	if !ok {
		t.Fatal("account manager unavailable")
	}
	if got := manager.UnifiedCommandIndex(); got != uint64(len(commands)) {
		t.Fatalf("unified command index=%d want=%d", got, len(commands))
	}
	var transactions int
	if err := exchange.runtime.journal.ReplayTransactionsFrom(1, func(_ uint64, _ command.Transaction) error {
		transactions++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if transactions != len(commands) {
		t.Fatalf("transaction WAL records=%d want=%d", transactions, len(commands))
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		var outboxEvents []engine.Event
		for _, shard := range exchange.runtime.shards {
			records, readErr := shard.outbox.ReadAfter(0, 100)
			if readErr != nil {
				t.Fatal(readErr)
			}
			for _, record := range records {
				outboxEvents = append(outboxEvents, record.Event)
			}
		}
		if len(outboxEvents) > 0 {
			for _, event := range outboxEvents {
				if event.Kind != engine.EventKindTrade {
					t.Fatalf("unified outbox persisted non-trade event: %s", event.Kind)
				}
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("unified outbox did not persist the trade event")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestUnifiedAccountOnlyDepositRecoversBeforeOrder(t *testing.T) {
	t.Setenv("EXCHANGE_UNIFIED_COMMAND_WAL", "true")
	dataDir := t.TempDir()
	config := accountdurable.Config{
		Directory:        filepath.Join(dataDir, "account"),
		Projection:       account.NewMemoryStore(),
		SnapshotInterval: time.Hour,
		MaxBatchSize:     64,
		MaxBatchDelay:    time.Millisecond,
	}
	store1, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	exchange1 := newBatchIngestTestExchangeAt(t, dataDir, []int64{7}, store1)
	accountWALBefore := store1.AccountStats().DurableIndex
	const depositAmount = account.Amount(1_000_000_000_000)
	if _, err := exchange1.accounts.Deposit(
		context.Background(),
		7,
		"USDT",
		depositAmount,
	); err != nil {
		t.Fatal(err)
	}
	if got := store1.AccountStats().DurableIndex; got != accountWALBefore {
		t.Fatalf("account WAL advanced from %d to %d for deposit", accountWALBefore, got)
	}

	const reservationAmount = account.Amount(2_000_000_000_000)
	orderRules := exchange1.orderbooks[MarketETH].MarketRules()
	results, err := exchange1.runtime.sequencer.SubmitTransactions(
		context.Background(),
		[]command.Transaction{{
			Command: command.Command{
				Kind:    command.KindPlaceLimit,
				Market:  string(MarketETH),
				OrderID: 101,
				UserID:  7,
				Size:    engine.QtyLots(reservationAmount),
				Price:   1,
				Bid:     true,
				PriceScale:   orderRules.PriceScale,
				QtyScale:     orderRules.QtyScale,
				QuoteScale:   orderRules.QuoteScale,
				ScaleVersion: orderRules.ScaleVersion,
			},
			Reservation: &command.ReservationEffect{
				ReservationID: "order:101",
				UserID:        7,
				Currency:      "USDT",
				Amount:        int64(reservationAmount),
				CreatedAt:     time.Now().UnixMilli(),
			},
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Err != nil {
		t.Fatalf("place result=%+v", results)
	}
	manager1, _ := exchange1.accounts.UnifiedTransactions()
	if got := manager1.UnifiedCommandIndex(); got != 2 {
		t.Fatalf("unified command index=%d want=2", got)
	}
	balanceBefore, err := exchange1.accounts.Balance(context.Background(), 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balanceBefore.Available != 0 || balanceBefore.Frozen != reservationAmount {
		t.Fatalf("balance before restart=%+v", balanceBefore)
	}
	if err := exchange1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store1.Close(); err != nil {
		t.Fatal(err)
	}

	config.Projection = account.NewMemoryStore()
	store2, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store2.Close(); err != nil {
			t.Errorf("close second durable store: %v", err)
		}
	})
	exchange2 := newBatchIngestTestExchangeAtWithFunding(t, dataDir, []int64{7}, false, store2)
	balanceAfter, err := exchange2.accounts.Balance(context.Background(), 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if balanceAfter.Available != 0 || balanceAfter.Frozen != reservationAmount {
		t.Fatalf("recovered balance=%+v", balanceAfter)
	}
	if _, ok := exchange2.orderbooks[MarketETH].OpenOrder(101); !ok {
		t.Fatal("recovered order is missing")
	}
	manager2, _ := exchange2.accounts.UnifiedTransactions()
	if got := manager2.UnifiedCommandIndex(); got != 2 {
		t.Fatalf("recovered unified command index=%d want=2", got)
	}
}

func TestUnifiedTradeThenWithdrawalRecoversInCommandOrder(t *testing.T) {
	t.Setenv("EXCHANGE_UNIFIED_COMMAND_WAL", "true")
	dataDir := t.TempDir()
	config := accountdurable.Config{
		Directory:        filepath.Join(dataDir, "account"),
		Projection:       account.NewMemoryStore(),
		SnapshotInterval: time.Hour,
		MaxBatchSize:     64,
		MaxBatchDelay:    time.Millisecond,
	}
	store1, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	exchange1 := newBatchIngestTestExchangeAt(t, dataDir, []int64{7, 8}, store1)
	createdAt := time.Now().UnixMilli()
	orderRules := exchange1.orderbooks[MarketETH].MarketRules()
	results, err := exchange1.runtime.sequencer.SubmitTransactions(
		context.Background(),
		[]command.Transaction{
			{
				Command: command.Command{
					Kind:    command.KindPlaceLimit,
					Market:  string(MarketETH),
					OrderID: 201,
					UserID:  7,
					Size:    1_000_000,
					Price:   100_000_000,
					Bid:     false,
					PriceScale:   orderRules.PriceScale,
					QtyScale:     orderRules.QtyScale,
					QuoteScale:   orderRules.QuoteScale,
					ScaleVersion: orderRules.ScaleVersion,
				},
				Reservation: &command.ReservationEffect{
					ReservationID: "order:201",
					UserID:        7,
					Currency:      "ETH",
					Amount:        1_000_000,
					CreatedAt:     createdAt,
				},
			},
			{
				Command: command.Command{
					Kind:    command.KindPlaceLimit,
					Market:  string(MarketETH),
					OrderID: 202,
					UserID:  8,
					Size:    1_000_000,
					Price:   100_000_000,
					Bid:     true,
					PriceScale:   orderRules.PriceScale,
					QtyScale:     orderRules.QtyScale,
					QuoteScale:   orderRules.QuoteScale,
					ScaleVersion: orderRules.ScaleVersion,
				},
				Reservation: &command.ReservationEffect{
					ReservationID: "order:202",
					UserID:        8,
					Currency:      "USDT",
					Amount:        1_000_000,
					CreatedAt:     createdAt,
				},
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	for i := range results {
		if results[i].Err != nil {
			t.Fatalf("trade command %d: %v", i, results[i].Err)
		}
	}
	if active := exchange1.orderbooks[MarketETH].ActiveOrderCount(); active != 0 {
		t.Fatalf("active orders after trade=%d want=0", active)
	}
	sellerBalance, err := exchange1.accounts.Balance(context.Background(), 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if sellerBalance.Available <= 1_000_000_000_000 {
		t.Fatalf("trade did not increase seller quote balance: %+v", sellerBalance)
	}
	if err := exchange1.accounts.Reserve(
		context.Background(),
		"withdraw-after-trade",
		7,
		"USDT",
		sellerBalance.Available,
	); err != nil {
		t.Fatal(err)
	}
	if err := exchange1.accounts.SettleWithdrawal(
		context.Background(),
		"withdraw-after-trade-settled",
		"withdraw-after-trade",
	); err != nil {
		t.Fatal(err)
	}
	manager1, _ := exchange1.accounts.UnifiedTransactions()
	if got := manager1.UnifiedCommandIndex(); got != 4 {
		t.Fatalf("unified command index=%d want=4", got)
	}
	if err := exchange1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store1.Close(); err != nil {
		t.Fatal(err)
	}

	config.Projection = account.NewMemoryStore()
	store2, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store2.Close(); err != nil {
			t.Errorf("close second durable store: %v", err)
		}
	})
	exchange2 := newBatchIngestTestExchangeAtWithFunding(
		t,
		dataDir,
		[]int64{7, 8},
		false,
		store2,
	)
	recoveredBalance, err := exchange2.accounts.Balance(context.Background(), 7, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if recoveredBalance.Available != 0 || recoveredBalance.Frozen != 0 {
		t.Fatalf("recovered withdrawal balance=%+v", recoveredBalance)
	}
	if active := exchange2.orderbooks[MarketETH].ActiveOrderCount(); active != 0 {
		t.Fatalf("recovered active orders=%d want=0", active)
	}
	manager2, _ := exchange2.accounts.UnifiedTransactions()
	if got := manager2.UnifiedCommandIndex(); got != 4 {
		t.Fatalf("recovered unified command index=%d want=4", got)
	}
}

func TestUnifiedCommandWALRecoversAccountAndOrderbookTogether(t *testing.T) {
	t.Setenv("EXCHANGE_UNIFIED_COMMAND_WAL", "true")
	dataDir := t.TempDir()
	config := accountdurable.Config{
		Directory:        filepath.Join(dataDir, "account"),
		Projection:       account.NewMemoryStore(),
		SnapshotInterval: time.Hour,
		MaxBatchSize:     64,
		MaxBatchDelay:    time.Millisecond,
	}
	store1, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store1.Close(); err != nil {
			t.Errorf("close first durable store: %v", err)
		}
	})
	exchange1 := newBatchIngestTestExchangeAt(t, dataDir, []int64{7, 8}, store1)
	exchange1.rememberEnsuredAssets(7, []string{"ETH", "USDT"})
	exchange1.rememberEnsuredAssets(8, []string{"ETH", "USDT"})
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
		payloads[i], err = command.Encode(commands[i])
		if err != nil {
			t.Fatal(err)
		}
	}
	if results, err := exchange1.AppendBatch(context.Background(), payloads); err != nil {
		t.Fatal(err)
	} else {
		for i := range results {
			if results[i].Err != nil {
				t.Fatalf("first run result %d: %v", i, results[i].Err)
			}
		}
	}
	if err := exchange1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store1.Close(); err != nil {
		t.Fatal(err)
	}

	config.Projection = account.NewMemoryStore()
	store2, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store2.Close(); err != nil {
			t.Errorf("close second durable store: %v", err)
		}
	})
	exchange2 := newBatchIngestTestExchangeAt(t, dataDir, []int64{7, 8}, store2)
	manager, ok := exchange2.accounts.UnifiedTransactions()
	if !ok {
		t.Fatal("recovered account manager unavailable")
	}
	if got := manager.UnifiedCommandIndex(); got != uint64(len(commands)) {
		t.Fatalf("recovered unified command index=%d want=%d", got, len(commands))
	}
	if active := exchange2.orderbooks[MarketETH].ActiveOrderCount(); active != 0 {
		t.Fatalf("recovered active orders=%d want=0", active)
	}
	var replayed int
	if err := exchange2.runtime.journal.ReplayTransactionsFrom(1, func(_ uint64, _ command.Transaction) error {
		replayed++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if replayed != len(commands) {
		t.Fatalf("replayed transaction WAL records=%d want=%d", replayed, len(commands))
	}
}

func TestUnifiedCommandWALReplaysTailAfterAlignedSnapshot(t *testing.T) {
	t.Setenv("EXCHANGE_UNIFIED_COMMAND_WAL", "true")
	t.Setenv("EXCHANGE_SEQUENCER_SKIP_IDLE_ADVANCE", "false")
	dataDir := t.TempDir()
	config := accountdurable.Config{
		Directory:        filepath.Join(dataDir, "account"),
		Projection:       account.NewMemoryStore(),
		SnapshotInterval: time.Hour,
		MaxBatchSize:     64,
		MaxBatchDelay:    time.Millisecond,
	}
	store1, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store1.Close(); err != nil {
			t.Errorf("close first durable store: %v", err)
		}
	})
	exchange1 := newBatchIngestTestExchangeAt(t, dataDir, []int64{7, 8}, store1)
	exchange1.rememberEnsuredAssets(7, []string{"ETH", "USDT"})
	exchange1.rememberEnsuredAssets(8, []string{"ETH", "USDT"})

	appendOne := func(cmd command.Command) {
		t.Helper()
		payload, err := command.Encode(cmd)
		if err != nil {
			t.Fatal(err)
		}
		results, err := exchange1.AppendBatch(context.Background(), [][]byte{payload})
		if err != nil {
			t.Fatal(err)
		}
		if len(results) != 1 || results[0].Err != nil {
			t.Fatalf("append result=%+v", results)
		}
	}
	appendOne(command.Command{
		Kind:      command.KindPlaceLimit,
		Market:    string(MarketETH),
		OrderID:   1,
		UserID:    7,
		Size:      1_000_000,
		Price:     100_000_000,
		Bid:       true,
		Timestamp: 1,
	})
	if exchange1.runtime.shardedSnapshot == nil {
		t.Fatal("sharded snapshotter is not configured")
	}
	if err := exchange1.runtime.shardedSnapshot.Capture(context.Background()); err != nil {
		t.Fatal(err)
	}
	appendOne(command.Command{
		Kind:      command.KindPlaceLimit,
		Market:    string(MarketETH),
		OrderID:   2,
		UserID:    8,
		Size:      1_000_000,
		Price:     100_000_000,
		Bid:       false,
		Timestamp: 2,
	})
	if err := exchange1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store1.Close(); err != nil {
		t.Fatal(err)
	}

	config.Projection = account.NewMemoryStore()
	store2, err := accountdurable.Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store2.Close(); err != nil {
			t.Errorf("close second durable store: %v", err)
		}
	})
	exchange2 := newBatchIngestTestExchangeAt(t, dataDir, []int64{7, 8}, store2)
	manager, _ := exchange2.accounts.UnifiedTransactions()
	if got := manager.UnifiedCommandIndex(); got != 2 {
		t.Fatalf("recovered unified command index=%d want=2", got)
	}
	if active := exchange2.orderbooks[MarketETH].ActiveOrderCount(); active != 0 {
		t.Fatalf("recovered active orders=%d want=0", active)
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
	return newBatchIngestTestExchangeAt(t, t.TempDir(), userIDs, stores...)
}

func newBatchIngestTestExchangeAt(
	t *testing.T,
	dataDir string,
	userIDs []int64,
	stores ...account.Store,
) *Exchange {
	t.Helper()
	return newBatchIngestTestExchangeAtWithFunding(
		t,
		dataDir,
		userIDs,
		true,
		stores...,
	)
}

func newBatchIngestTestExchangeAtWithFunding(
	t *testing.T,
	dataDir string,
	userIDs []int64,
	fundAccounts bool,
	stores ...account.Store,
) *Exchange {
	t.Helper()
	t.Setenv("EXCHANGE_DATA_DIR", dataDir)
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
		if !fundAccounts {
			continue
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
