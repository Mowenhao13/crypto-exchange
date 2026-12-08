package mysqlstorage

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

func makeErrors(count int, err error) []error {
	results := make([]error, count)
	for i := range results {
		results[i] = err
	}
	return results
}
