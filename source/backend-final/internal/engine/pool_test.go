package engine

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestOrderPoolAcquireRelease(t *testing.T) {
	pool := NewOrderPool(2, 2)
	order := pool.Acquire(0, 1, 2, 3, true, 4)
	if order == nil {
		t.Fatal("expected order")
	}
	assert(t, order.ID, OrderID(1))
	assert(t, order.UserID, int64(2))
	assert(t, order.Size, 3.0)
	assert(t, order.Bid, true)
	assert(t, order.Timestamp, int64(4))

	if !pool.Release(order) {
		t.Fatal("expected release to succeed")
	}
	if pool.Release(order) {
		t.Fatal("double release must be rejected")
	}

	reused := pool.Acquire(0, 5, 6, 7, false, 8)
	if reused != order {
		t.Fatal("expected the released object to be reused")
	}
	assert(t, reused.ID, OrderID(5))
	assert(t, reused.Status, OrderStatusNew)
}

func TestOrderPoolExhaustionAndForeignRelease(t *testing.T) {
	pool := NewOrderPool(1, 1)
	order := pool.Acquire(0, 1, 1, 1, true, 1)
	if order == nil {
		t.Fatal("expected order")
	}
	assert(t, pool.Acquire(0, 2, 1, 1, true, 2), (*Order)(nil))
	assert(t, pool.Release(&Order{}), false)
}

func TestOrderPoolZeroAllocations(t *testing.T) {
	pool := NewOrderPool(2, 1)
	allocs := testing.AllocsPerRun(10_000, func() {
		order := pool.Acquire(0, 1, 1, 1, true, 1)
		if order == nil {
			panic("pool exhausted")
		}
		pool.Release(order)
	})
	assert(t, allocs, 0.0)
}

func TestOrderPoolParallelShards(t *testing.T) {
	const workers = 64
	pool := NewOrderPool(workers, workers)

	var wg sync.WaitGroup
	wg.Add(workers)
	for shard := 0; shard < workers; shard++ {
		shard := shard
		go func() {
			defer wg.Done()
			for i := 0; i < 10_000; i++ {
				order := pool.Acquire(shard, OrderID(i+1), int64(shard), 1, true, int64(i))
				if order == nil || !pool.Release(order) {
					t.Errorf("shard %d failed at iteration %d", shard, i)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkOrderPoolParallel(b *testing.B) {
	const shardCount = 4096
	pool := NewOrderPool(shardCount*2, shardCount)
	var nextShard uint64

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		shard := int(atomic.AddUint64(&nextShard, 1)-1) % shardCount
		var id OrderID
		for pb.Next() {
			id++
			order := pool.Acquire(shard, id, 1, 1, true, int64(id))
			if order == nil {
				b.Fatal("pool exhausted")
			}
			pool.Release(order)
		}
	})
}

func BenchmarkSyncOrderPoolParallel(b *testing.B) {
	pool := NewSyncOrderPool()

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		var id OrderID
		for pb.Next() {
			id++
			order := pool.Acquire(0, id, 1, 1, true, int64(id))
			pool.Release(order)
		}
	})
}
