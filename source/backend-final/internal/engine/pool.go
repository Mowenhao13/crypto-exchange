package engine

import (
	"errors"
	"sync"
)

var ErrOrderPoolExhausted = errors.New("engine: order pool exhausted")

// OrderPool is a preallocated, sharded pool for the single-writer execution
// model. A shard must only be acquired and released by its owning goroutine.
// Different shards can be used concurrently without shared atomics or locks.
type OrderPool struct {
	shards []orderPoolShard
}

type orderPoolShard struct {
	_ [64]byte

	arena orderArena

	_ [64]byte
}

func NewOrderPool(capacity, shards int) *OrderPool {
	if capacity < 1 {
		panic("engine: order pool capacity must be positive")
	}
	if shards < 1 {
		panic("engine: order pool shard count must be positive")
	}

	perShard := (capacity + shards - 1) / shards
	if uint64(perShard) > uint64(invalidIdx) {
		panic("engine: order pool shard capacity exceeds uint32 index range")
	}
	p := &OrderPool{shards: make([]orderPoolShard, shards)}
	for shard := range p.shards {
		s := &p.shards[shard]
		s.arena = newFixedOrderArena(uint32(perShard))
	}
	return p
}

// Capacity returns the total number of preallocated order slots.
func (p *OrderPool) Capacity() int {
	if p == nil {
		return 0
	}
	var capacity int
	for i := range p.shards {
		capacity += int(p.shards[i].arena.capacity)
	}
	return capacity
}

// Acquire returns nil when the selected shard is exhausted. The caller must
// never retain an acquired object after Release.
func (p *OrderPool) Acquire(shard int, id OrderID, userID int64, size float64, bid bool, timestamp int64) *Order {
	o := p.acquire(shard)
	if o == nil {
		return nil
	}
	o.prepare(id, userID, size, bid, timestamp)
	return o
}

func (p *OrderPool) acquire(shard int) *Order {
	_, o, ok := p.acquireIndexed(shard)
	if !ok {
		return nil
	}
	return o
}

func (p *OrderPool) acquireIndexed(shard int) (uint32, *Order, bool) {
	if len(p.shards) == 1 {
		shard = 0
	} else if shard < 0 || shard >= len(p.shards) {
		shard = normalizeShard(shard, len(p.shards))
	}
	return p.shards[shard].arena.acquire(shard)
}

// Release returns an object to its owning shard. It reports false for objects
// that do not belong to this pool or that have already been released.
func (p *OrderPool) Release(o *Order) bool {
	if o == nil || o.pooled || int(o.poolShard) >= len(p.shards) {
		return false
	}
	return p.shards[o.poolShard].arena.releaseObject(o)
}

func (p *OrderPool) arena(shard int) *orderArena {
	if len(p.shards) == 1 {
		shard = 0
	} else {
		shard = normalizeShard(shard, len(p.shards))
	}
	return &p.shards[shard].arena
}

func normalizeShard(shard, shardCount int) int {
	shard %= shardCount
	if shard < 0 {
		shard += shardCount
	}
	return shard
}

// SyncOrderPool is the sync.Pool baseline. It is safe for concurrent use, but
// its cached objects are discardable by the garbage collector.
type SyncOrderPool struct {
	pool sync.Pool
}

func NewSyncOrderPool() *SyncOrderPool {
	p := &SyncOrderPool{}
	p.pool.New = func() any { return &Order{} }
	return p
}

func (p *SyncOrderPool) Acquire(_ int, id OrderID, userID int64, size float64, bid bool, timestamp int64) *Order {
	o := p.pool.Get().(*Order)
	o.prepare(id, userID, size, bid, timestamp)
	return o
}

func (p *SyncOrderPool) Release(o *Order) bool {
	if o == nil || o.pooled {
		return false
	}
	o.reset()
	o.pooled = true
	p.pool.Put(o)
	return true
}
