package mysqlstorage

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/jmoiron/sqlx"
)

func TestAccountBatchStoreCoalescesAndDrainsCommands(t *testing.T) {
	const commandCount = 512
	var (
		executed atomic.Int64
		mu       sync.Mutex
		maxBatch int
	)
	store := newAccountBatchStore(AccountBatchOptions{
		QueueDepth:         1024,
		MaxBatchSize:       64,
		MaxBatchDelay:      10 * time.Millisecond,
		TransactionTimeout: time.Second,
	}, func(_ context.Context, requests []*accountBatchRequest) []error {
		mu.Lock()
		if len(requests) > maxBatch {
			maxBatch = len(requests)
		}
		mu.Unlock()
		for _, request := range requests {
			if err := request.apply(context.Background(), nil); err != nil {
				return makeErrors(len(requests), err)
			}
			executed.Add(1)
		}
		return make([]error, len(requests))
	})
	go store.run()

	var wg sync.WaitGroup
	wg.Add(commandCount)
	for i := 0; i < commandCount; i++ {
		go func() {
			defer wg.Done()
			if err := store.submit(context.Background(), func(context.Context, *sqlx.Tx) error {
				return nil
			}); err != nil {
				t.Errorf("submit: %v", err)
			}
		}()
	}
	wg.Wait()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	if executed.Load() != commandCount {
		t.Fatalf("executed=%d want=%d", executed.Load(), commandCount)
	}
	stats := store.AccountStats()
	if stats.Commands != commandCount {
		t.Fatalf("commands=%d want=%d", stats.Commands, commandCount)
	}
	if stats.Batches == 0 || stats.MaxBatch < 2 {
		t.Fatalf("expected coalesced batches, got batches=%d max_batch=%d", stats.Batches, stats.MaxBatch)
	}
	if maxBatch < 2 {
		t.Fatalf("executor did not observe coalescing: max=%d", maxBatch)
	}
}

func TestAccountBatchStoreHonorsCanceledCommand(t *testing.T) {
	var applied atomic.Int64
	store := newAccountBatchStore(AccountBatchOptions{
		QueueDepth:         8,
		MaxBatchSize:       8,
		MaxBatchDelay:      time.Millisecond,
		TransactionTimeout: time.Second,
	}, func(_ context.Context, requests []*accountBatchRequest) []error {
		results := make([]error, len(requests))
		for i, request := range requests {
			if err := request.ctx.Err(); err != nil {
				results[i] = err
				continue
			}
			applied.Add(1)
		}
		return results
	})
	go store.run()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := store.submit(ctx, func(context.Context, *sqlx.Tx) error {
		applied.Add(1)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("submit error=%v want context canceled", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if applied.Load() != 0 {
		t.Fatalf("canceled command applied %d times", applied.Load())
	}
}

func TestAccountBatchStoreSubmitGroupEnqueuesBeforeWaiting(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	var releaseOnce sync.Once
	unblock := func() {
		releaseOnce.Do(func() { close(release) })
	}
	store := newAccountBatchStore(AccountBatchOptions{
		QueueDepth:         16,
		MaxBatchSize:       1,
		MaxBatchDelay:      time.Millisecond,
		TransactionTimeout: time.Second,
	}, func(_ context.Context, requests []*accountBatchRequest) []error {
		startedOnce.Do(func() { close(started) })
		<-release
		results := make([]error, len(requests))
		for i, request := range requests {
			results[i] = request.apply(context.Background(), nil)
		}
		return results
	})
	go store.run()
	defer store.Close()
	defer unblock()

	const groupSize = 4
	applies := make([]accountBatchApply, groupSize)
	for i := range applies {
		applies[i] = func(context.Context, *sqlx.Tx) error { return nil }
	}
	done := make(chan []error, 1)
	go func() {
		done <- store.submitGroup(context.Background(), applies)
	}()

	<-started
	deadline := time.Now().Add(time.Second)
	for store.queuedTotal.Load() < groupSize && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := store.queuedTotal.Load(); got != groupSize {
		t.Fatalf("queued requests=%d want=%d before first waits", got, groupSize)
	}
	unblock()
	for i, err := range <-done {
		if err != nil {
			t.Fatalf("group result %d: %v", i, err)
		}
	}
}

func TestCollectReleaseMutationsMergesSinglesAndBatchesAcrossTimestamps(t *testing.T) {
	mutations := []account.Mutation{
		{
			Kind:          account.MutationReleaseReservation,
			ReservationID: "order:1",
			CreatedAt:     10,
		},
		{
			Kind:                  account.MutationReleaseReservations,
			ReleaseReservationIDs: []string{"order:2", "order:3"},
			CreatedAt:             11,
		},
		{
			Kind:          account.MutationReleaseReservation,
			ReservationID: "order:4",
			CreatedAt:     12,
		},
		{
			Kind:          account.MutationReserve,
			ReservationID: "stop",
			CreatedAt:     13,
		},
	}
	ids, spans, end := collectReleaseMutations(mutations, 0)
	if end != 3 {
		t.Fatalf("end=%d want=3", end)
	}
	if want := []string{"order:1", "order:2", "order:3", "order:4"}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("ids=%v want=%v", ids, want)
	}
	if len(spans) != 3 {
		t.Fatalf("spans=%d want=3", len(spans))
	}
	if spans[0] != (releaseMutationSpan{mutationIndex: 0, start: 0, end: 1, single: true}) ||
		spans[1] != (releaseMutationSpan{mutationIndex: 1, start: 1, end: 3}) ||
		spans[2] != (releaseMutationSpan{mutationIndex: 2, start: 3, end: 4, single: true}) {
		t.Fatalf("unexpected spans: %+v", spans)
	}
}

func TestBalanceUpsertDeduplicatesAndKeepsLatestSnapshot(t *testing.T) {
	balances := []account.BalanceSnapshot{
		{UserID: 2, Currency: "USDT", Available: 20, UpdatedAt: 2},
		{UserID: 1, Currency: "BTC", Available: 1, Frozen: 2, UpdatedAt: 1},
		{UserID: 2, Currency: "USDT", Available: 30, UpdatedAt: 3},
	}
	normalized := normalizeBalanceSnapshots(balances)
	if len(normalized) != 2 {
		t.Fatalf("normalized=%d want=2", len(normalized))
	}
	if normalized[0].UserID != 1 || normalized[0].Currency != "BTC" ||
		normalized[1].UserID != 2 || normalized[1].Currency != "USDT" ||
		normalized[1].Available != 30 {
		t.Fatalf("unexpected normalized balances: %+v", normalized)
	}

	query, args := balanceUpsertStatement(normalized)
	if strings.Count(query, "(?,?,?,?,?)") != 2 {
		t.Fatalf("unexpected placeholders: %s", query)
	}
	if len(args) != 10 {
		t.Fatalf("args=%d want=10", len(args))
	}
}

func makeErrors(count int, err error) []error {
	results := make([]error, count)
	for i := range results {
		results[i] = err
	}
	return results
}
