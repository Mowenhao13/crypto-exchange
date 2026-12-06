package engine

import (
	"reflect"
	"testing"
	"unsafe"
)

func TestOrderAndLimitTypesContainOnlyValues(t *testing.T) {
	assertValueOnlyType(t, reflect.TypeOf(Order{}), make(map[reflect.Type]bool))
	assertValueOnlyType(t, reflect.TypeOf(Limit{}), make(map[reflect.Type]bool))
	if size := unsafe.Sizeof(Order{}); size > 112 {
		t.Fatalf("Order=%d bytes, want at most 112", size)
	}
	if size := unsafe.Sizeof(Limit{}); size > 40 {
		t.Fatalf("Limit=%d bytes, want at most 40", size)
	}
	t.Logf(
		"Order=%d bytes Limit=%d bytes OrderSnapshot=%d bytes",
		unsafe.Sizeof(Order{}),
		unsafe.Sizeof(Limit{}),
		unsafe.Sizeof(OrderSnapshot{}),
	)
}

func TestOrderbookIndexMapContainsNoPointers(t *testing.T) {
	book := NewOrderbook()
	typ := reflect.TypeOf(book.orders)
	if typ.Kind() != reflect.Map {
		t.Fatalf("orders index kind=%s, want map", typ.Kind())
	}
	if typ.Key().Kind() != reflect.Uint64 {
		t.Fatalf("orders key kind=%s, want uint64", typ.Key().Kind())
	}
	if typ.Elem().Kind() != reflect.Uint32 {
		t.Fatalf("orders value kind=%s, want uint32", typ.Elem().Kind())
	}
	assertValueOnlyType(t, typ.Key(), make(map[reflect.Type]bool))
	assertValueOnlyType(t, typ.Elem(), make(map[reflect.Type]bool))

	limitsType := reflect.TypeOf(priceNode{}.limits)
	if limitsType.Kind() != reflect.Array || limitsType.Elem().Kind() != reflect.Uint32 {
		t.Fatalf("price node limits type=%s, want [N]uint32", limitsType)
	}
}

func TestOrderArenaChunksNeverRelocate(t *testing.T) {
	arena := newGrowableOrderArena()
	if !arena.addChunk(0) {
		t.Fatal("failed to allocate first order chunk")
	}
	idx, order, ok := arena.acquireSpec(0, OrderSpec{
		ID:        1,
		UserID:    10,
		Size:      5,
		Bid:       true,
		Timestamp: 100,
	})
	if !ok {
		t.Fatal("failed to acquire order")
	}
	first := arena.slot(idx)
	if first != order {
		t.Fatal("acquired order is not in the arena")
	}
	before := *first

	if !arena.addChunk(0) {
		t.Fatal("failed to allocate second order chunk")
	}
	after := arena.slot(idx)
	if after != first {
		t.Fatal("appending an order chunk moved an existing slot")
	}
	if *after != before {
		t.Fatalf("order changed after chunk growth: got=%+v want=%+v", *after, before)
	}
	if len(arena.chunks) != 2 {
		t.Fatalf("chunk count=%d, want 2", len(arena.chunks))
	}
}

func TestLimitArenaChunksNeverRelocate(t *testing.T) {
	limits := newLimitArena()
	if !limits.grow() {
		t.Fatal("failed to allocate first limit chunk")
	}
	idx := limits.acquire(100)
	first := limits.slot(idx)
	before := *first

	if !limits.grow() {
		t.Fatal("failed to allocate second limit chunk")
	}
	after := limits.slot(idx)
	if after != first {
		t.Fatal("appending a limit chunk moved an existing slot")
	}
	if *after != before {
		t.Fatalf("limit changed after chunk growth: got=%+v want=%+v", *after, before)
	}
	if len(limits.chunks) != 2 {
		t.Fatalf("chunk count=%d, want 2", len(limits.chunks))
	}
}

func TestOrderAndLimitArenaReleaseReusesSlots(t *testing.T) {
	orders := newGrowableOrderArena()
	orderIdx, order, ok := orders.acquireSpec(0, OrderSpec{
		ID:        1,
		UserID:    1,
		Size:      1,
		Bid:       true,
		Timestamp: 1,
	})
	if !ok || !orders.release(orderIdx) {
		t.Fatal("failed to acquire and release order slot")
	}
	reusedIdx, reused, ok := orders.acquireSpec(0, OrderSpec{
		ID:        2,
		UserID:    2,
		Size:      2,
		Bid:       false,
		Timestamp: 2,
	})
	if !ok || reusedIdx != orderIdx || reused != order {
		t.Fatal("released order slot was not reused")
	}

	limits := newLimitArena()
	limitIdx := limits.acquire(100)
	if !limits.release(limitIdx) {
		t.Fatal("failed to release limit slot")
	}
	reusedLimitIdx := limits.acquire(200)
	if reusedLimitIdx != limitIdx {
		t.Fatal("released limit slot was not reused")
	}
}
