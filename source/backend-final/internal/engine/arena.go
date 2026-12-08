package engine

const (
	invalidIdx uint32 = ^uint32(0)

	// Shared worker pools are fully preallocated. Per-book growable arenas use
	// smaller chunks so thousands of mostly empty books do not reserve 64K slots.
	growOrderArenaChunkShift = 8
	growOrderArenaChunkSize  = 1 << growOrderArenaChunkShift

	limitArenaChunkShift = 6
	limitArenaChunkSize  = 1 << limitArenaChunkShift
)

// orderArena stores pointer-free Order values either in one fixed allocation
// or stable growable chunks. A uint32 slot remains valid for the arena lifetime.
type orderArena struct {
	fixed      []Order
	chunks     [][]Order
	capacity   uint32
	allocated  uint32
	freeHead   uint32
	freeCount  int
	growable   bool
	chunkSize  uint32
	chunkMask  uint32
	chunkShift uint32
}

func newGrowableOrderArena() orderArena {
	return orderArena{
		capacity:   invalidIdx,
		freeHead:   invalidIdx,
		growable:   true,
		chunkSize:  growOrderArenaChunkSize,
		chunkMask:  growOrderArenaChunkSize - 1,
		chunkShift: growOrderArenaChunkShift,
	}
}

func newFixedOrderArena(capacity uint32) orderArena {
	a := orderArena{
		capacity: capacity,
		freeHead: invalidIdx,
	}
	a.fixed = make([]Order, int(capacity))
	for i := range a.fixed {
		idx := uint32(i)
		order := &a.fixed[i]
		order.limitIdx = invalidIdx
		order.prevIdx = invalidIdx
		order.nextIdx = idx + 1
		order.poolSlot = idx
		order.pooled = true
	}
	if len(a.fixed) > 0 {
		a.fixed[len(a.fixed)-1].nextIdx = invalidIdx
		a.freeHead = 0
	}
	a.allocated = capacity
	a.freeCount = len(a.fixed)
	return a
}

func (a *orderArena) slot(idx uint32) *Order {
	if idx >= a.allocated {
		return nil
	}
	if a.fixed != nil {
		return &a.fixed[idx]
	}
	chunk := int(idx >> a.chunkShift)
	offset := int(idx & a.chunkMask)
	if chunk >= len(a.chunks) || offset >= len(a.chunks[chunk]) {
		return nil
	}
	return &a.chunks[chunk][offset]
}

func (a *orderArena) acquire(shard int) (uint32, *Order, bool) {
	if a.freeHead == invalidIdx && !a.grow(shard) {
		return invalidIdx, nil, false
	}

	idx := a.freeHead
	o := a.slot(idx)
	if o == nil {
		return invalidIdx, nil, false
	}
	a.freeHead = o.nextIdx
	a.freeCount--
	o.nextIdx = invalidIdx
	o.poolShard = uint32(shard)
	o.poolSlot = idx
	o.pooled = false
	return idx, o, true
}

func (a *orderArena) acquireSpec(shard int, spec OrderSpec) (uint32, *Order, bool) {
	idx, order, ok := a.acquire(shard)
	if !ok {
		return invalidIdx, nil, false
	}
	applyOrderSpec(order, spec)
	return idx, order, true
}

func (a *orderArena) release(idx uint32) bool {
	o := a.slot(idx)
	if o == nil || o.pooled {
		return false
	}
	shard := o.poolShard
	*o = Order{
		limitIdx:  invalidIdx,
		prevIdx:   invalidIdx,
		nextIdx:   a.freeHead,
		poolShard: shard,
		poolSlot:  idx,
		pooled:    true,
	}
	a.freeHead = idx
	a.freeCount++
	return true
}

func (a *orderArena) releaseObject(o *Order) bool {
	if o == nil || o.poolSlot >= a.allocated || a.slot(o.poolSlot) != o {
		return false
	}
	return a.release(o.poolSlot)
}

func (a *orderArena) grow(shard int) bool {
	if a.fixed != nil {
		return false
	}
	if !a.growable && a.allocated >= a.capacity {
		return false
	}
	return a.addChunk(shard)
}

// addChunk links a newly allocated no-scan chunk into the free list. Appending
// to a.chunks can move slice headers, but never moves any Order value.
func (a *orderArena) addChunk(shard int) bool {
	if a.fixed != nil {
		return false
	}
	size := a.chunkSize
	nextAllocated := uint64(a.allocated) + uint64(size)
	if nextAllocated > uint64(a.capacity) {
		size = a.capacity - a.allocated
		nextAllocated = uint64(a.allocated) + uint64(size)
	}
	if size == 0 || nextAllocated > uint64(invalidIdx) {
		return false
	}

	chunk := make([]Order, int(size))
	start := a.allocated
	for i := range chunk {
		idx := start + uint32(i)
		order := &chunk[i]
		order.limitIdx = invalidIdx
		order.prevIdx = invalidIdx
		order.nextIdx = idx + 1
		order.poolShard = uint32(shard)
		order.poolSlot = idx
		order.pooled = true
	}
	chunk[len(chunk)-1].nextIdx = a.freeHead
	a.freeHead = start
	a.freeCount += len(chunk)
	a.allocated += size
	a.chunks = append(a.chunks, chunk)
	return true
}

// limitArena is the pointer-free counterpart for price levels. Limits are
// always recycled because chunks remain address-stable for the book lifetime.
type limitArena struct {
	chunks     [][]Limit
	allocated  uint32
	freeHead   uint32
	freeCount  int
	chunkSize  uint32
	chunkMask  uint32
	chunkShift uint32
}

func newLimitArena() limitArena {
	return limitArena{
		freeHead:   invalidIdx,
		chunkSize:  limitArenaChunkSize,
		chunkMask:  limitArenaChunkSize - 1,
		chunkShift: limitArenaChunkShift,
	}
}

func (a *limitArena) slot(idx uint32) *Limit {
	if idx >= a.allocated {
		return nil
	}
	chunk := int(idx >> a.chunkShift)
	offset := int(idx & a.chunkMask)
	if chunk >= len(a.chunks) || offset >= len(a.chunks[chunk]) {
		return nil
	}
	return &a.chunks[chunk][offset]
}

func (a *limitArena) acquire(price PriceTicks) uint32 {
	if a.freeHead == invalidIdx && !a.grow() {
		panic("engine: limit arena exhausted")
	}
	idx := a.freeHead
	limit := a.slot(idx)
	if limit == nil {
		panic("engine: invalid limit arena slot")
	}
	a.freeHead = limit.freeNextIdx
	a.freeCount--
	limit.reset(price)
	limit.inUse = true
	return idx
}

func (a *limitArena) release(idx uint32) bool {
	limit := a.slot(idx)
	if limit == nil || !limit.inUse {
		return false
	}
	limit.reset(0)
	limit.inUse = false
	limit.freeNextIdx = a.freeHead
	a.freeHead = idx
	a.freeCount++
	return true
}

func (a *limitArena) grow() bool {
	nextAllocated := uint64(a.allocated) + uint64(a.chunkSize)
	if nextAllocated > uint64(invalidIdx) {
		return false
	}
	chunk := make([]Limit, int(a.chunkSize))
	start := a.allocated
	for i := range chunk {
		idx := start + uint32(i)
		limit := &chunk[i]
		limit.headIdx = invalidIdx
		limit.tailIdx = invalidIdx
		limit.freeNextIdx = idx + 1
	}
	chunk[len(chunk)-1].freeNextIdx = a.freeHead
	a.freeHead = start
	a.freeCount += len(chunk)
	a.allocated += a.chunkSize
	a.chunks = append(a.chunks, chunk)
	return true
}
