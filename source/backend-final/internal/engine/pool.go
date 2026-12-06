package engine

import (
	"errors"
	"fmt"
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

	orders []Order
	free   []uint32
	top    int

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
	p := &OrderPool{shards: make([]orderPoolShard, shards)}
	for shard := range p.shards {
		s := &p.shards[shard]
		s.orders = make([]Order, perShard)
		s.free = make([]uint32, perShard)
		for slot := 0; slot < perShard; slot++ {
			s.free[slot] = uint32(slot)
			s.orders[slot].poolShard = uint32(shard)
			s.orders[slot].poolSlot = uint32(slot)
		}
		s.top = perShard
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
		capacity += len(p.shards[i].orders)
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
	if len(p.shards) == 1 {
		shard = 0
	} else if shard < 0 || shard >= len(p.shards) {
		shard = normalizeShard(shard, len(p.shards))
	}
	s := &p.shards[shard]
	if s.top == 0 {
		return nil
	}

	s.top--
	slot := s.free[s.top]
	o := &s.orders[slot]
	o.poolShard = uint32(shard)
	o.poolSlot = slot
	return o
}

func (p *OrderPool) acquireSpec(shard int, spec OrderSpec) (*Order, error) {
	o := p.acquire(shard)
	if o == nil {
		return nil, fmt.Errorf("%w: capacity=%d", ErrOrderPoolExhausted, p.Capacity())
	}
	applyOrderSpec(o, spec)
	return o, nil
}

// Release returns an object to its owning shard. It reports false for objects
// that do not belong to this pool or that have already been released.
func (p *OrderPool) Release(o *Order) bool {
	if o == nil || o.pooled || int(o.poolShard) >= len(p.shards) {
		return false
	}

	s := &p.shards[o.poolShard]
	if int(o.poolSlot) >= len(s.orders) || &s.orders[o.poolSlot] != o {
		return false
	}
	if s.top == len(s.free) {
		return false
	}

	shard, slot := o.poolShard, o.poolSlot
	o.reset()
	o.poolShard = shard
	o.poolSlot = slot
	o.pooled = true
	s.free[s.top] = slot
	s.top++
	return true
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
