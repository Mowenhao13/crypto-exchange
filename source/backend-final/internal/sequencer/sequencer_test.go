package sequencer

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestSequencerOrdersWALBeforeParallelMarketApply(t *testing.T) {
	journalDir := t.TempDir()
	journal, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	books := map[string]*engine.Orderbook{
		"ETH-USDT": engine.NewOrderbook(),
		"BTC-USDT": engine.NewOrderbook(),
	}
	sequencer, err := New(journal, books, Options{MaxBatch: 32, MaxDelay: 2 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	const perMarket = 32
	indexes := make(chan uint64, perMarket*2)
	var waitGroup sync.WaitGroup
	waitGroup.Add(perMarket * 2)
	for i := 0; i < perMarket; i++ {
		for j, market := range []string{"ETH-USDT", "BTC-USDT"} {
			i := i
			j := j
			market := market
			go func() {
				defer waitGroup.Done()
				id := engine.OrderID(j*1_000 + i + 1)
				result, err := sequencer.Submit(context.Background(), command.Command{
					Kind:      command.KindPlaceLimit,
					Market:    market,
					OrderID:   id,
					UserID:    int64(j + 1),
					Size:      1,
					Price:     engine.PriceTicks(9_000 + i),
					Bid:       true,
					Timestamp: int64(id),
				})
				if err != nil {
					t.Errorf("submit: %v", err)
					return
				}
				indexes <- result.Index
			}()
		}
	}
	waitGroup.Wait()
	close(indexes)

	seen := make(map[uint64]bool, perMarket*2)
	for index := range indexes {
		if seen[index] {
			t.Fatalf("duplicate WAL index %d", index)
		}
		seen[index] = true
	}
	if len(seen) != perMarket*2 {
		t.Fatalf("got %d indexes", len(seen))
	}
	for market, book := range books {
		if book.ActiveOrderCount() != perMarket {
			t.Fatalf("%s active orders = %d", market, book.ActiveOrderCount())
		}
	}
	for _, market := range []string{"ETH-USDT", "BTC-USDT"} {
		worker, ok := sequencer.Market(market)
		if !ok {
			t.Fatalf("market %s missing", market)
		}
		last, err := worker.LastIndex()
		if err != nil {
			t.Fatal(err)
		}
		if last == 0 {
			t.Fatalf("%s did not record an applied WAL index", market)
		}
	}
	eth, _ := sequencer.Market("ETH-USDT")
	btc, _ := sequencer.Market("BTC-USDT")
	if eth.Gate() == btc.Gate() {
		t.Fatal("markets must not share an execution gate")
	}
	stats := sequencer.Stats()
	if stats.Accepted != perMarket*2 || stats.WALRecords != perMarket*2 || stats.RejectedOverload != 0 {
		t.Fatalf("unexpected sequencer stats: %+v", stats)
	}
	if stats.MaxObservedBatch == 0 {
		t.Fatal("expected the WAL pipeline to record a non-empty batch")
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, market := range []string{"ETH-USDT", "BTC-USDT"} {
		book := engine.NewOrderbook()
		if err := reopened.ReplayMarketFrom(1, market, book, nil); err != nil {
			t.Fatal(err)
		}
		if book.ActiveOrderCount() != perMarket {
			t.Fatalf("replayed %s active orders = %d", market, book.ActiveOrderCount())
		}
	}
}

func TestSequencerExecutesAccountOnlyTransaction(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	applier := &recordingTransactionApplier{}
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": engine.NewOrderbook()},
		Options{
			MaxBatch:           16,
			MaxDelay:           time.Millisecond,
			CommitDelay:        time.Millisecond,
			TransactionApplier: applier,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	tx := command.Transaction{AccountEffects: []byte(`[{"version":1,"kind":3}]`)}
	results, err := sequencer.SubmitTransactions(context.Background(), []command.Transaction{tx})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].Err != nil {
		t.Fatalf("account-only result=%+v", results)
	}
	if results[0].Result.Index != 1 {
		t.Fatalf("account-only index=%d want=1", results[0].Result.Index)
	}
	if got := applier.indexes(); !reflect.DeepEqual(got, []uint64{1, 1}) {
		t.Fatalf("applier indexes=%v want=[1 1]", got)
	}

	var transactions int
	if err := journal.ReplayTransactionsFrom(1, func(index uint64, tx command.Transaction) error {
		transactions++
		if index != 1 || !command.IsAccountOnlyTransaction(tx) {
			t.Fatalf("replayed index=%d tx=%+v", index, tx)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if transactions != 1 {
		t.Fatalf("replayed transactions=%d want=1", transactions)
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSequencerStopsAfterAccountOnlyInfrastructureError(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	expected := errors.New("account state unavailable")
	applier := &recordingTransactionApplier{prepareErr: expected}
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": engine.NewOrderbook()},
		Options{TransactionApplier: applier},
	)
	if err != nil {
		t.Fatal(err)
	}

	results, err := sequencer.SubmitTransactions(context.Background(), []command.Transaction{{
		AccountEffects: []byte(`[{"version":1,"kind":3}]`),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || !errors.Is(results[0].Err, expected) {
		t.Fatalf("account-only result=%+v want error %v", results, expected)
	}
	select {
	case <-sequencer.failed:
	case <-time.After(time.Second):
		t.Fatal("sequencer did not stop after infrastructure error")
	}
	if _, err := sequencer.SubmitTransactions(context.Background(), []command.Transaction{{
		AccountEffects: []byte(`[{"version":1,"kind":3}]`),
	}}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("submit after infrastructure error=%v want %v", err, ErrUnavailable)
	}
	if err := sequencer.Close(); err == nil {
		t.Fatal("close did not report the account infrastructure error")
	}
}

func TestSequencerReportsAccountOnlyDomainErrorWithoutStopping(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	expected := errors.New("insufficient funds")
	applier := &recordingTransactionApplier{
		prepareErr: MarkTransactionDomainError(expected),
	}
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": engine.NewOrderbook()},
		Options{TransactionApplier: applier},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()

	results, err := sequencer.SubmitTransactions(context.Background(), []command.Transaction{{
		AccountEffects: []byte(`[{"version":1,"kind":3}]`),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 ||
		!errors.Is(results[0].Err, expected) ||
		!IsTransactionDomainError(results[0].Err) {
		t.Fatalf("account-only result=%+v", results)
	}
	applier.setPrepareErr(nil)
	if _, err := sequencer.SubmitTransactions(context.Background(), []command.Transaction{{
		AccountEffects: []byte(`[{"version":1,"kind":3}]`),
	}}); err != nil {
		t.Fatalf("sequencer stopped after domain error: %v", err)
	}
}

func TestSequencerBarrierAdvancesIdleMarkets(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{
			"ETH-USDT": engine.NewOrderbook(),
			"BTC-USDT": engine.NewOrderbook(),
		},
		Options{SkipIdleMarketAdvance: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()
	result, err := sequencer.Submit(context.Background(), command.Command{
		Kind:      command.KindPlaceLimit,
		Market:    "ETH-USDT",
		OrderID:   1,
		UserID:    1,
		Size:      1,
		Price:     100,
		Bid:       true,
		Timestamp: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	target, err := sequencer.Barrier(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if target != result.Index {
		t.Fatalf("barrier target=%d want=%d", target, result.Index)
	}
	for _, market := range []string{"ETH-USDT", "BTC-USDT"} {
		worker, _ := sequencer.Market(market)
		last, err := worker.LastIndex()
		if err != nil {
			t.Fatal(err)
		}
		if last < target {
			t.Fatalf("%s last=%d target=%d", market, last, target)
		}
	}
}

type recordingTransactionApplier struct {
	mu          sync.Mutex
	prepares    []uint64
	finalizes   []uint64
	prepareErr  error
	finalizeErr error
}

func (a *recordingTransactionApplier) Prepare(
	_ context.Context,
	index uint64,
	_ command.Transaction,
) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.prepares = append(a.prepares, index)
	return a.prepareErr
}

func (a *recordingTransactionApplier) Finalize(
	_ context.Context,
	index uint64,
	_ command.Transaction,
	_ []engine.TradeEvent,
	_ error,
) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.finalizes = append(a.finalizes, index)
	return a.finalizeErr
}

func (a *recordingTransactionApplier) indexes() []uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	indexes := append([]uint64(nil), a.prepares...)
	indexes = append(indexes, a.finalizes...)
	return indexes
}

func (a *recordingTransactionApplier) setPrepareErr(err error) {
	a.mu.Lock()
	a.prepareErr = err
	a.mu.Unlock()
}

func TestSequencerSubmitBatchPreservesContiguousCommandOrder(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": book},
		Options{
			MaxBatch:     16,
			CollectBatch: 16,
			MaxDelay:     time.Millisecond,
			CommitDelay:  time.Millisecond,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()

	commands := []command.Command{
		{
			Kind:    command.KindPlaceLimit,
			Market:  "ETH-USDT",
			OrderID: 1,
			UserID:  1,
			Size:    1,
			Price:   100,
			Bid:     false,
		},
		{
			Kind:    command.KindPlaceLimit,
			Market:  "ETH-USDT",
			OrderID: 2,
			UserID:  2,
			Size:    1,
			Price:   100,
			Bid:     false,
		},
		{
			Kind:    command.KindCancel,
			Market:  "ETH-USDT",
			OrderID: 1,
			UserID:  1,
		},
		{
			Kind:    command.KindPlaceLimit,
			Market:  "ETH-USDT",
			OrderID: 3,
			UserID:  3,
			Size:    1,
			Price:   100,
			Bid:     false,
		},
	}
	results, err := sequencer.SubmitBatch(context.Background(), commands)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(commands) {
		t.Fatalf("results=%d want=%d", len(results), len(commands))
	}
	for i := range results {
		if results[i].Err != nil {
			t.Fatalf("result %d: %v", i, results[i].Err)
		}
		if results[i].Result.Index != uint64(i+1) {
			t.Fatalf("result %d index=%d want=%d", i, results[i].Result.Index, i+1)
		}
	}
	asks := book.Asks()
	if len(asks) != 1 || len(asks[0].Orders) != 2 {
		t.Fatalf("unexpected ask book: %+v", asks)
	}
	if asks[0].Orders[0].ID != 2 || asks[0].Orders[1].ID != 3 {
		t.Fatalf("FIFO order=%d,%d want=2,3", asks[0].Orders[0].ID, asks[0].Orders[1].ID)
	}
	stats := sequencer.Stats()
	if stats.Accepted != uint64(len(commands)) ||
		stats.Sequenced != uint64(len(commands)) ||
		stats.WALRecords != uint64(len(commands)) {
		t.Fatalf("unexpected batch stats: %+v", stats)
	}
}

func TestSequencerCanSkipIdleMarketAdvanceForLargeMarketSets(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	sequencer, err := New(journal, map[string]*engine.Orderbook{
		"AAPL-USDT": engine.NewOrderbook(),
		"MSFT-USDT": engine.NewOrderbook(),
	}, Options{
		MaxBatch:              8,
		CollectBatch:          8,
		ApplyQueueDepth:       2,
		SkipIdleMarketAdvance: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()

	result, err := sequencer.Submit(context.Background(), command.Command{
		Kind:      command.KindPlaceLimit,
		Market:    "AAPL-USDT",
		OrderID:   engine.OrderID(1),
		UserID:    1,
		Size:      1,
		Price:     100,
		Bid:       true,
		Timestamp: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	aapl, _ := sequencer.Market("AAPL-USDT")
	msft, _ := sequencer.Market("MSFT-USDT")
	if applied, _ := aapl.LastIndex(); applied != result.Index {
		t.Fatalf("AAPL last index=%d want=%d", applied, result.Index)
	}
	if applied, _ := msft.LastIndex(); applied != 0 {
		t.Fatalf("MSFT idle last index=%d want=0", applied)
	}
}

func TestSequencerUsesManagedOrderPoolAcrossApplyAndReplay(t *testing.T) {
	journalDir := t.TempDir()
	journal, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbookWithOptions(engine.OrderbookOptions{OrderPoolCapacity: 1})
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": book},
		Options{MaxBatch: 1},
	)
	if err != nil {
		t.Fatal(err)
	}

	place := func(id engine.OrderID) error {
		_, err := sequencer.Submit(context.Background(), command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   id,
			UserID:    1,
			Size:      1,
			Price:     engine.PriceTicks(9_000 + id),
			Bid:       true,
			Timestamp: int64(id),
		})
		return err
	}
	if err := place(1); err != nil {
		t.Fatal(err)
	}
	if err := place(2); !errors.Is(err, engine.ErrOrderPoolExhausted) {
		t.Fatalf("second place error = %v, want %v", err, engine.ErrOrderPoolExhausted)
	}
	if _, err := sequencer.Submit(context.Background(), command.Command{
		Kind:      command.KindCancel,
		Market:    "ETH-USDT",
		OrderID:   1,
		UserID:    1,
		Timestamp: 3,
	}); err != nil {
		t.Fatal(err)
	}
	if err := place(3); err != nil {
		t.Fatalf("place after cancel: %v", err)
	}
	if got := book.ActiveOrderCount(); got != 1 {
		t.Fatalf("active orders = %d, want 1", got)
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	replayed := engine.NewOrderbookWithOptions(engine.OrderbookOptions{OrderPoolCapacity: 1})
	if err := reopened.ReplayMarketFrom(
		1,
		"ETH-USDT",
		replayed,
		func(_ uint64, _ command.Command, applyErr error) error {
			if applyErr != nil && !errors.Is(applyErr, engine.ErrOrderPoolExhausted) {
				return applyErr
			}
			return nil
		},
	); err != nil {
		t.Fatal(err)
	}
	if got := replayed.ActiveOrderCount(); got != 1 {
		t.Fatalf("replayed active orders = %d, want 1", got)
	}
}

func TestSequencerAssignsMonotonicAuthoritativeTimestamps(t *testing.T) {
	journalDir := t.TempDir()
	journal, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	clockValues := []int64{2_000, 1_500}
	var clockIndex int
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": book},
		Options{
			Now: func() time.Time {
				value := clockValues[clockIndex%len(clockValues)]
				clockIndex++
				return time.Unix(0, value)
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	for _, order := range []command.Command{
		{
			Kind:      command.KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   1,
			UserID:    10,
			Size:      1,
			Price:     100,
			Bid:       false,
			Timestamp: 9_999,
		},
		{
			Kind:    command.KindPlaceLimit,
			Market:  "ETH-USDT",
			OrderID: 2,
			UserID:  11,
			Size:    1,
			Price:   100,
			Bid:     false,
		},
	} {
		if _, err := sequencer.Submit(context.Background(), order); err != nil {
			t.Fatal(err)
		}
	}

	levels := book.Asks()
	if len(levels) != 1 || len(levels[0].Orders) != 2 {
		t.Fatalf("unexpected ask book: %+v", levels)
	}
	if levels[0].Orders[0].ID != 1 || levels[0].Orders[1].ID != 2 {
		t.Fatalf("FIFO order = %d,%d, want 1,2", levels[0].Orders[0].ID, levels[0].Orders[1].ID)
	}
	if levels[0].Orders[0].Timestamp != 2_000 || levels[0].Orders[1].Timestamp != 2_001 {
		t.Fatalf(
			"sequencer timestamps = %d,%d, want 2000,2001",
			levels[0].Orders[0].Timestamp,
			levels[0].Orders[1].Timestamp,
		)
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	replayed := engine.NewOrderbook()
	if err := reopened.ReplayMarketFrom(1, "ETH-USDT", replayed, nil); err != nil {
		t.Fatal(err)
	}
	replayedOrders := replayed.Asks()[0].Orders
	if replayedOrders[0].ID != 1 || replayedOrders[1].ID != 2 {
		t.Fatalf("replayed FIFO order = %+v", replayedOrders)
	}
	if replayedOrders[0].Timestamp != 2_000 || replayedOrders[1].Timestamp != 2_001 {
		t.Fatalf("replayed timestamps = %+v", replayedOrders)
	}
}

func TestSequencerUDSIngressUsesCommandWAL(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": book},
		Options{MaxBatch: 16, MaxDelay: time.Millisecond},
	)
	if err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(t.TempDir(), "commands.sock")
	server, err := ingest.NewServer(socketPath, sequencer)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()

	payload, err := command.EncodeIngress(command.Command{
		Kind:    command.KindPlaceLimit,
		Market:  "ETH-USDT",
		OrderID: engine.OrderID(1),
		UserID:  7,
		Size:    2,
		Price:   10_000,
		Bid:     false,
	})
	if err != nil {
		t.Fatal(err)
	}
	client := &ingest.Client{Path: socketPath}
	index, err := client.Append(context.Background(), payload)
	if err != nil {
		t.Fatal(err)
	}
	if index != 1 {
		t.Fatalf("index = %d", index)
	}
	if book.ActiveOrderCount() != 1 {
		t.Fatalf("active orders = %d", book.ActiveOrderCount())
	}
	applied, ok := book.OpenOrder(1)
	if !ok || applied.Timestamp <= 0 {
		t.Fatalf("sequencer did not assign an ingress timestamp: %+v", applied)
	}
	_ = client.Close()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSequencerRejectedCommandStillAdvancesAppliedIndex(t *testing.T) {
	journalDir := t.TempDir()
	journal, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": book},
		Options{},
	)
	if err != nil {
		t.Fatal(err)
	}
	first := command.Command{
		Kind:      command.KindPlaceLimit,
		Market:    "ETH-USDT",
		OrderID:   engine.OrderID(1),
		UserID:    1,
		Size:      1,
		Price:     10_000,
		Bid:       false,
		Timestamp: 1,
	}
	if _, err := sequencer.Submit(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	duplicate := first
	duplicate.Timestamp = 2
	result, err := sequencer.Submit(context.Background(), duplicate)
	if err == nil {
		t.Fatal("expected duplicate order rejection")
	}
	if result.Index != 2 {
		t.Fatalf("rejected command index = %d", result.Index)
	}
	worker, _ := sequencer.Market("ETH-USDT")
	last, err := worker.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 2 {
		t.Fatalf("last applied index = %d", last)
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	recovered := engine.NewOrderbook()
	var rejected []uint64
	if err := reopened.ReplayMarketFrom(1, "ETH-USDT", recovered, func(index uint64, _ command.Command, applyErr error) error {
		if applyErr != nil {
			rejected = append(rejected, index)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(rejected) != 1 || rejected[0] != 2 {
		t.Fatalf("rejected indexes = %v", rejected)
	}
	if recovered.ActiveOrderCount() != 1 {
		t.Fatalf("recovered active orders = %d", recovered.ActiveOrderCount())
	}
}

func TestSequencerClosed(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": engine.NewOrderbook()},
		Options{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = sequencer.Submit(context.Background(), command.Command{
		Kind:      command.KindPlaceMarket,
		Market:    "ETH-USDT",
		OrderID:   engine.OrderID(1),
		UserID:    1,
		Size:      1,
		Timestamp: 1,
	})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected closed error, got %v", err)
	}
}

func TestSequencerRejectsWhenInFlightIsFull(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": engine.NewOrderbook()},
		Options{
			MaxBatch:     2,
			CollectBatch: 1,
			MaxDelay:     100 * time.Millisecond,
			CommitDelay:  100 * time.Millisecond,
			MaxInFlight:  1,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	firstDone := make(chan error, 1)
	go func() {
		_, err := sequencer.Submit(context.Background(), command.Command{
			Kind:    command.KindPlaceLimit,
			Market:  "ETH-USDT",
			OrderID: 1,
			UserID:  1,
			Size:    1,
			Price:   100,
			Bid:     true,
		})
		firstDone <- err
	}()
	deadline := time.Now().Add(time.Second)
	for sequencer.Stats().InFlight != 1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if sequencer.Stats().InFlight != 1 {
		t.Fatal("first request was not admitted")
	}

	_, err = sequencer.Submit(context.Background(), command.Command{
		Kind:    command.KindPlaceLimit,
		Market:  "ETH-USDT",
		OrderID: 2,
		UserID:  1,
		Size:    1,
		Price:   101,
		Bid:     true,
	})
	if !errors.Is(err, ErrOverloaded) {
		t.Fatalf("second submit error = %v, want ErrOverloaded", err)
	}
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	stats := sequencer.Stats()
	if stats.Accepted != 1 || stats.RejectedOverload != 1 ||
		stats.RejectedInFlight != 1 || stats.RejectedIngressFull != 0 {
		t.Fatalf("unexpected admission stats: %+v", stats)
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSequencerAcceptedCommandIgnoresCallerCancellation(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": book},
		Options{
			MaxBatch:     1,
			CollectBatch: 1,
			MaxDelay:     50 * time.Millisecond,
			CommitDelay:  10 * time.Millisecond,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	submitDone := make(chan error, 1)
	go func() {
		_, err := sequencer.Submit(ctx, command.Command{
			Kind:    command.KindPlaceLimit,
			Market:  "ETH-USDT",
			OrderID: 1,
			UserID:  1,
			Size:    1,
			Price:   100,
			Bid:     true,
		})
		submitDone <- err
	}()
	deadline := time.Now().Add(time.Second)
	for sequencer.Stats().Sequenced != 1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if sequencer.Stats().Sequenced != 1 {
		t.Fatal("request was not sequenced")
	}
	cancel()
	if err := <-submitDone; err != nil {
		t.Fatalf("submit error = %v, want successful completion", err)
	}

	deadline = time.Now().Add(time.Second)
	for book.ActiveOrderCount() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if book.ActiveOrderCount() != 1 {
		t.Fatal("accepted command was not applied after caller cancellation")
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSequencerHonorsWALByteWatermark(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": book},
		Options{
			MaxBatch:          16,
			CollectBatch:      1,
			MaxBatchBytes:     1,
			MaxDelay:          time.Millisecond,
			CommitDelay:       10 * time.Millisecond,
			RequestQueueDepth: 16,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	const requests = 8
	for i := 0; i < requests; i++ {
		_, err := sequencer.Submit(context.Background(), command.Command{
			Kind:    command.KindPlaceLimit,
			Market:  "ETH-USDT",
			OrderID: engine.OrderID(i + 1),
			UserID:  1,
			Size:    1,
			Price:   engine.PriceTicks(100 + i),
			Bid:     true,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	stats := sequencer.Stats()
	if stats.WALBatches != requests {
		t.Fatalf("WAL batches = %d, want %d", stats.WALBatches, requests)
	}
	if stats.MaxObservedBatchBytes == 0 {
		t.Fatal("expected WAL batch byte statistics")
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSequencerCloseDrainsIngressRing(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{"ETH-USDT": book},
		Options{
			MaxBatch:          16,
			CollectBatch:      16,
			MaxInFlight:       256,
			RequestQueueDepth: 64,
			MaxDelay:          100 * time.Millisecond,
			CommitDelay:       20 * time.Millisecond,
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	const requests = 32
	results := make(chan error, requests)
	for i := 0; i < requests; i++ {
		go func(i int) {
			_, err := sequencer.Submit(context.Background(), command.Command{
				Kind:    command.KindPlaceLimit,
				Market:  "ETH-USDT",
				OrderID: engine.OrderID(i + 1),
				UserID:  1,
				Size:    1,
				Price:   engine.PriceTicks(100 + i),
				Bid:     true,
			})
			results <- err
		}(i)
	}

	deadline := time.Now().Add(5 * time.Second)
	for sequencer.Stats().Accepted != requests && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if sequencer.Stats().Accepted != requests {
		t.Fatalf("accepted = %d, want %d", sequencer.Stats().Accepted, requests)
	}
	if err := sequencer.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < requests; i++ {
		if err := <-results; err != nil {
			t.Fatalf("submit completed with %v", err)
		}
	}
	if book.ActiveOrderCount() != requests {
		t.Fatalf("active orders = %d, want %d", book.ActiveOrderCount(), requests)
	}
}

func BenchmarkSequencerSubmit(b *testing.B) {
	journal, err := command.Open(b.TempDir(), wal.Options{MaxSegmentBytes: 64 << 20})
	if err != nil {
		b.Fatal(err)
	}
	sequencer, err := New(
		journal,
		map[string]*engine.Orderbook{
			"ETH-USDT": engine.NewOrderbook(),
			"BTC-USDT": engine.NewOrderbook(),
		},
		Options{
			MaxBatch:          4_096,
			CollectBatch:      4_096,
			MaxDelay:          time.Millisecond,
			CommitDelay:       time.Millisecond,
			RequestQueueDepth: 16_384,
			MaxInFlight:       10_000,
		},
	)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	var nextID uint64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			sequence := atomic.AddUint64(&nextID, 1)
			id := engine.OrderID(sequence)
			market := "ETH-USDT"
			if sequence%2 == 0 {
				market = "BTC-USDT"
			}
			_, err := sequencer.Submit(context.Background(), command.Command{
				Kind:      command.KindPlaceLimit,
				Market:    market,
				OrderID:   id,
				UserID:    1,
				Size:      1,
				Price:     engine.PriceTicks(10_000 + sequence%1_000),
				Bid:       true,
				Timestamp: int64(sequence),
			})
			if err != nil {
				b.Error(err)
				return
			}
			_, err = sequencer.Submit(context.Background(), command.Command{
				Kind:      command.KindCancel,
				Market:    market,
				OrderID:   id,
				UserID:    1,
				Timestamp: int64(sequence),
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	if err := sequencer.Close(); err != nil {
		b.Fatal(err)
	}
}

func TestSequencerSequentialApplyPreservesGlobalOrder(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	applier := &recordingTransactionApplier{}
	books := map[string]*engine.Orderbook{
		"ETH-USDT": engine.NewOrderbook(),
		"BTC-USDT": engine.NewOrderbook(),
	}
	sequencer, err := New(journal, books, Options{
		MaxBatch:           32,
		MaxDelay:           2 * time.Millisecond,
		TransactionApplier: applier,
		SequentialApply:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()

	const commands = 64
	results := make(chan error, commands)
	for i := 0; i < commands; i++ {
		i := i
		go func() {
			market := "ETH-USDT"
			if i%2 == 1 {
				market = "BTC-USDT"
			}
			_, err := sequencer.Submit(context.Background(), command.Command{
				Kind:      command.KindPlaceLimit,
				Market:    market,
				OrderID:   engine.OrderID(i + 1),
				UserID:    1,
				Size:      1,
				Price:     engine.PriceTicks(10_000 + i),
				Bid:       true,
				Timestamp: int64(i + 1),
			})
			results <- err
		}()
	}
	for i := 0; i < commands; i++ {
		if err := <-results; err != nil {
			t.Fatalf("submit: %v", err)
		}
	}
	if total := books["ETH-USDT"].ActiveOrderCount() + books["BTC-USDT"].ActiveOrderCount(); total != commands {
		t.Fatalf("active orders=%d want=%d", total, commands)
	}
	indexes := applier.indexes()
	if len(indexes) != commands*2 {
		t.Fatalf("applier indexes=%d want=%d", len(indexes), commands*2)
	}
	for i := 0; i < commands; i++ {
		want := uint64(i + 1)
		if indexes[i] != want || indexes[commands+i] != want {
			t.Fatalf("prepare[%d]=%d finalize[%d]=%d want=%d", i, indexes[i], i, indexes[commands+i], want)
		}
	}
	target, err := sequencer.Barrier(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	eth, _ := sequencer.Market("ETH-USDT")
	if last, _ := eth.LastIndex(); last != target {
		t.Fatalf("ETH last index=%d want=%d", last, target)
	}
}

type stagedRecordingApplier struct {
	mu            sync.Mutex
	prepareCalls  []uint64
	finalizeCalls []uint64
	rejectCalls   []uint64
	batchPrepare  []int
	batchFinalize []int
	prepareErrAt  map[uint64]int
	prepareErr    error
}

func (a *stagedRecordingApplier) Prepare(_ context.Context, _ uint64, _ command.Transaction) error {
	return nil
}

func (a *stagedRecordingApplier) Finalize(
	_ context.Context,
	_ uint64,
	_ command.Transaction,
	_ []engine.TradeEvent,
	_ error,
) error {
	return nil
}

func (a *stagedRecordingApplier) PrepareStage(_ context.Context, index uint64, _ command.Transaction) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.prepareCalls = append(a.prepareCalls, index)
	if a.prepareErrAt != nil && a.prepareErrAt[index] > 0 {
		a.prepareErrAt[index]--
		return MarkTransactionDomainError(a.prepareErr)
	}
	return nil
}

func (a *stagedRecordingApplier) FinalizeStage(
	_ context.Context,
	index uint64,
	_ command.Transaction,
	_ []engine.TradeEvent,
	_ error,
	_ bool,
	_ bool,
) error {
	a.mu.Lock()
	a.finalizeCalls = append(a.finalizeCalls, index)
	a.mu.Unlock()
	return nil
}

func (a *stagedRecordingApplier) PrepareStages(
	ctx context.Context,
	indexes []uint64,
	txs []command.Transaction,
) []error {
	a.mu.Lock()
	a.batchPrepare = append(a.batchPrepare, len(indexes))
	a.mu.Unlock()
	results := make([]error, len(indexes))
	for i := range indexes {
		results[i] = a.PrepareStage(ctx, indexes[i], txs[i])
		if results[i] != nil {
			break
		}
	}
	return results
}

func (a *stagedRecordingApplier) FinalizeStages(
	ctx context.Context,
	indexes []uint64,
	txs []command.Transaction,
	results []StagedMatchResult,
) []error {
	a.mu.Lock()
	a.batchFinalize = append(a.batchFinalize, len(indexes))
	a.mu.Unlock()
	errs := make([]error, len(indexes))
	for i := range indexes {
		errs[i] = a.FinalizeStage(
			ctx,
			indexes[i],
			txs[i],
			results[i].Trades,
			results[i].Err,
			results[i].OrderOpen,
			results[i].OrderStateKnown,
		)
		if errs[i] != nil {
			break
		}
	}
	return errs
}

func (a *stagedRecordingApplier) RejectStage(_ context.Context, index uint64, _ command.Transaction, _ error) error {
	a.mu.Lock()
	a.rejectCalls = append(a.rejectCalls, index)
	a.mu.Unlock()
	return nil
}

func (a *stagedRecordingApplier) AbortStage(_ uint64) {}

func (a *stagedRecordingApplier) calls() (prepare, finalize, reject []uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]uint64(nil), a.prepareCalls...),
		append([]uint64(nil), a.finalizeCalls...),
		append([]uint64(nil), a.rejectCalls...)
}

func (a *stagedRecordingApplier) batchSizes() (prepare, finalize []int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]int(nil), a.batchPrepare...), append([]int(nil), a.batchFinalize...)
}

func TestSequencerShardedApplyPreservesWALAndFinalizeOrder(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	applier := &stagedRecordingApplier{}
	books := map[string]*engine.Orderbook{
		"ETH-USDT": engine.NewOrderbook(),
		"BTC-USDT": engine.NewOrderbook(),
	}
	sequencer, err := New(journal, books, Options{
		MaxBatch:           32,
		MaxDelay:           2 * time.Millisecond,
		TransactionApplier: applier,
		ShardedApply:       true,
		ApplyShards:        2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()

	const commands = 64
	for i := 0; i < commands; i++ {
		market := "ETH-USDT"
		if i%2 == 1 {
			market = "BTC-USDT"
		}
		if _, err := sequencer.Submit(context.Background(), command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    market,
			OrderID:   engine.OrderID(i + 1),
			UserID:    1,
			Size:      1,
			Price:     engine.PriceTicks(10_000 + i),
			Bid:       true,
			Timestamp: int64(i + 1),
		}); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}
	prepare, finalize, reject := applier.calls()
	if len(reject) != 0 {
		t.Fatalf("unexpected rejects=%v", reject)
	}
	if len(prepare) != commands || len(finalize) != commands {
		t.Fatalf("prepare=%d finalize=%d want=%d", len(prepare), len(finalize), commands)
	}
	for i := 0; i < commands; i++ {
		if prepare[i] != uint64(i+1) || finalize[i] != uint64(i+1) {
			t.Fatalf("index order prepare[%d]=%d finalize[%d]=%d", i, prepare[i], i, finalize[i])
		}
	}
	if total := books["ETH-USDT"].ActiveOrderCount() + books["BTC-USDT"].ActiveOrderCount(); total != commands {
		t.Fatalf("active orders=%d want=%d", total, commands)
	}
}

func TestSequencerShardedBatchApplyUsesChunkedFinalize(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	applier := &stagedRecordingApplier{}
	books := map[string]*engine.Orderbook{
		"ETH-USDT": engine.NewOrderbook(),
		"BTC-USDT": engine.NewOrderbook(),
	}
	sequencer, err := New(journal, books, Options{
		MaxBatch:           2048,
		MaxDelay:           5 * time.Millisecond,
		TransactionApplier: applier,
		ShardedApply:       true,
		AccountBatch:       true,
		ApplyShards:        2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()

	commands := make([]command.Command, 600)
	for i := range commands {
		market := "ETH-USDT"
		if i%2 == 1 {
			market = "BTC-USDT"
		}
		commands[i] = command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    market,
			OrderID:   engine.OrderID(i + 1),
			UserID:    1,
			Size:      1,
			Price:     engine.PriceTicks(10_000 + i),
			Bid:       true,
			Timestamp: int64(i + 1),
		}
	}
	results, err := sequencer.SubmitBatch(context.Background(), commands)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != len(commands) {
		t.Fatalf("results=%d want=%d", len(results), len(commands))
	}
	for i, result := range results {
		if result.Err != nil {
			t.Fatalf("result[%d]: %v", i, result.Err)
		}
	}
	batchPrepare, batchFinalize := applier.batchSizes()
	if len(batchPrepare) != 1 || batchPrepare[0] != len(commands) {
		t.Fatalf("prepare batches=%v", batchPrepare)
	}
	if len(batchFinalize) != 3 ||
		batchFinalize[0] != accountFinalizeChunk ||
		batchFinalize[1] != accountFinalizeChunk ||
		batchFinalize[2] != len(commands)-2*accountFinalizeChunk {
		t.Fatalf("finalize chunks=%v", batchFinalize)
	}
	prepare, finalize, reject := applier.calls()
	if len(reject) != 0 || len(prepare) != len(commands) || len(finalize) != len(commands) {
		t.Fatalf("prepare=%d finalize=%d reject=%d", len(prepare), len(finalize), len(reject))
	}
	for i := 0; i < len(commands); i++ {
		want := uint64(i + 1)
		if prepare[i] != want || finalize[i] != want {
			t.Fatalf("index order prepare[%d]=%d finalize[%d]=%d want=%d", i, prepare[i], i, finalize[i], want)
		}
	}
}

func TestSequencerShardedApplyRetriesDeferredPrepare(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	applier := &stagedRecordingApplier{
		prepareErrAt: map[uint64]int{2: 1},
		prepareErr:   account.ErrInsufficientFunds,
	}
	sequencer, err := New(journal, map[string]*engine.Orderbook{
		"ETH-USDT": engine.NewOrderbook(),
	}, Options{
		MaxBatch:           16,
		MaxDelay:           time.Millisecond,
		TransactionApplier: applier,
		ShardedApply:       true,
		ApplyShards:        2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()
	for i := 0; i < 4; i++ {
		if _, err := sequencer.Submit(context.Background(), command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(i + 1),
			UserID:    1,
			Size:      1,
			Price:     engine.PriceTicks(10_000 + i),
			Bid:       true,
			Timestamp: int64(i + 1),
		}); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}
	_, finalize, reject := applier.calls()
	if len(finalize) != 4 || len(reject) != 0 {
		t.Fatalf("finalize=%v reject=%v", finalize, reject)
	}
}

func TestSequencerDedicatedMarketApplyWorker(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	applier := &stagedRecordingApplier{}
	sequencer, err := New(journal, map[string]*engine.Orderbook{
		"NVDA-USDT": engine.NewOrderbook(),
		"ETH-USDT":  engine.NewOrderbook(),
		"BTC-USDT":  engine.NewOrderbook(),
	}, Options{
		MaxBatch:           16,
		MaxDelay:           time.Millisecond,
		TransactionApplier: applier,
		ShardedApply:       true,
		ApplyShards:        4,
		DedicatedMarkets:   []string{"NVDA-USDT"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sequencer.Close()

	if got := sequencer.workerForMarket("NVDA-USDT"); got != 0 {
		t.Fatalf("NVDA-USDT worker=%d want=0", got)
	}
	for _, market := range []string{"ETH-USDT", "BTC-USDT"} {
		if got := sequencer.workerForMarket(market); got == 0 || got >= 4 {
			t.Fatalf("%s worker=%d want in [1,3]", market, got)
		}
	}
}
