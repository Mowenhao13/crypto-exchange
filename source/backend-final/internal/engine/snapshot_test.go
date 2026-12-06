package engine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"reflect"
	"testing"
)

func TestOrderbookSnapshotRestoresAtomicState(t *testing.T) {
	book := NewOrderbook()
	for _, order := range []*Order{
		NewOrderWithID(1, 10, 2, false, 100),
		NewOrderWithID(2, 11, 3, false, 101),
		NewOrderWithID(3, 12, 1, false, 102),
		NewOrderWithID(4, 20, 4, true, 103),
		NewOrderWithID(5, 21, 2, true, 104),
	} {
		price := 10_000.0
		switch order.ID {
		case 3:
			price = 10_001
		case 4:
			price = 9_999
		case 5:
			price = 9_998
		}
		placeLimit(t, book, price, order)
	}

	snapshot := book.Snapshot()
	assert(t, len(snapshot.Asks), 2)
	assert(t, len(snapshot.Bids), 2)
	assert(t, snapshot.Asks[0].Orders[0].ID, OrderID(1))
	assert(t, snapshot.Asks[0].Orders[1].ID, OrderID(2))
	assert(t, snapshot.Bids[0].Orders[0].ID, OrderID(4))

	restored := NewOrderbook()
	if err := restored.Restore(snapshot); err != nil {
		t.Fatal(err)
	}
	if got := restored.Snapshot(); !reflect.DeepEqual(got, snapshot) {
		t.Fatalf("restored snapshot %+v, want %+v", got, snapshot)
	}
	assert(t, restored.ActiveOrderCount(), book.ActiveOrderCount())
	assert(t, restored.AskTotalVolume(), book.AskTotalVolume())
	assert(t, restored.BidTotalVolume(), book.BidTotalVolume())

	validated := NewOrderbook()
	if err := validated.RestoreValidated(snapshot); err != nil {
		t.Fatal(err)
	}
	if got := validated.Snapshot(); !reflect.DeepEqual(got, snapshot) {
		t.Fatalf("validated restore snapshot %+v, want %+v", got, snapshot)
	}
}

func TestOrderbookSnapshotIsDetached(t *testing.T) {
	book := NewOrderbook()
	placeLimit(t, book, 10_000, NewOrderWithID(1, 10, 5, false, 100))
	snapshot := book.Snapshot()

	snapshot.Asks[0].Orders[0].Size = 1_000
	snapshot.Asks[0].TotalVolume = 1_000

	current, ok := book.OpenOrder(1)
	if !ok {
		t.Fatal("expected order")
	}
	assert(t, current.Size, 5.0)
	assert(t, book.AskTotalVolume(), 5.0)
}

func TestOrderbookRestoreRejectsNonEmptyBook(t *testing.T) {
	book := NewOrderbook()
	placeLimit(t, book, 10_000, NewOrderWithID(1, 10, 5, false, 100))
	if err := book.Restore(BookSnapshot{}); !errors.Is(err, ErrBookNotEmpty) {
		t.Fatalf("expected non-empty error, got %v", err)
	}
}

func TestOrderbookRestoreRejectsInvalidSnapshot(t *testing.T) {
	tests := []struct {
		name     string
		snapshot BookSnapshot
	}{
		{
			name: "crossed",
			snapshot: BookSnapshot{
				Asks: []BookLevel{snapshotLevel(1, 10_000, 1, false)},
				Bids: []BookLevel{snapshotLevel(2, 10_000, 1, true)},
			},
		},
		{
			name: "wrong side",
			snapshot: BookSnapshot{
				Asks: []BookLevel{snapshotLevel(1, 10_000, 1, true)},
			},
		},
		{
			name: "volume mismatch",
			snapshot: BookSnapshot{
				Asks: []BookLevel{{
					Price:       10_000,
					TotalVolume: 2,
					Orders: []OrderSnapshot{{
						ID:     1,
						UserID: 1,
						Price:  10_000,
						Size:   1,
						Status: OrderStatusOpen,
					}},
				}},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			book := NewOrderbook()
			if err := book.Restore(test.snapshot); !errors.Is(err, ErrInvalidSnapshot) {
				t.Fatalf("expected invalid snapshot, got %v", err)
			}
		})
	}
}

func snapshotLevel(id OrderID, price, size float64, bid bool) BookLevel {
	return BookLevel{
		Price:       price,
		TotalVolume: size,
		Orders: []OrderSnapshot{{
			ID:     id,
			UserID: int64(id),
			Price:  price,
			Size:   size,
			Bid:    bid,
			Status: OrderStatusOpen,
		}},
	}
}

func BenchmarkOrderbookSnapshotAndRestore(b *testing.B) {
	book := NewOrderbook()
	var id OrderID
	for level := 0; level < 100; level++ {
		for order := 0; order < 20; order++ {
			id++
			bid := level%2 == 0
			price := float64(20_000 + level*10)
			if bid {
				price = float64(10_000 - level*10)
			}
			placed := NewOrderWithID(id, int64(order), 1, bid, int64(id))
			if _, err := book.PlaceLimitOrder(price, placed); err != nil {
				b.Fatal(err)
			}
		}
	}
	snapshot := book.Snapshot()

	b.Run(fmt.Sprintf("snapshot-orders-%d", book.ActiveOrderCount()), func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = book.Snapshot()
		}
	})
	b.Run(fmt.Sprintf("restore-orders-%d", book.ActiveOrderCount()), func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			restored := NewOrderbook()
			if err := restored.Restore(snapshot); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestOrderbookVisitSideMatchesSnapshotHashAndZeroAlloc(t *testing.T) {
	book := NewOrderbookWithOptions(OrderbookOptions{SingleWriter: true})
	for _, order := range []*Order{
		NewOrderWithID(1, 10, 2, false, 100),
		NewOrderWithID(2, 11, 3, false, 101),
		NewOrderWithID(3, 12, 1, false, 102),
		NewOrderWithID(4, 20, 4, true, 103),
		NewOrderWithID(5, 21, 2, true, 104),
	} {
		price := 10_000.0
		switch order.ID {
		case 3:
			price = 10_001
		case 4:
			price = 9_999
		case 5:
			price = 9_998
		}
		placeLimit(t, book, price, order)
	}

	hashFromSnapshot := func() uint64 {
		snap := book.Snapshot()
		h := fnv.New64a()
		var buf [8]byte
		writeLevels := func(levels []BookLevel) {
			binary.LittleEndian.PutUint64(buf[:], uint64(len(levels)))
			_, _ = h.Write(buf[:])
			for _, lvl := range levels {
				binary.LittleEndian.PutUint64(buf[:], math.Float64bits(lvl.Price))
				_, _ = h.Write(buf[:])
				binary.LittleEndian.PutUint64(buf[:], math.Float64bits(lvl.TotalVolume))
				_, _ = h.Write(buf[:])
				binary.LittleEndian.PutUint64(buf[:], uint64(len(lvl.Orders)))
				_, _ = h.Write(buf[:])
				for _, o := range lvl.Orders {
					binary.LittleEndian.PutUint64(buf[:], o.ID.Uint64())
					_, _ = h.Write(buf[:])
					binary.LittleEndian.PutUint64(buf[:], uint64(o.UserID))
					_, _ = h.Write(buf[:])
					binary.LittleEndian.PutUint64(buf[:], math.Float64bits(o.Size))
					_, _ = h.Write(buf[:])
				}
			}
		}
		writeLevels(snap.Asks)
		writeLevels(snap.Bids)
		return h.Sum64()
	}

	hashFromVisit := func(h interface{ Write([]byte) (int, error) }, buf *[8]byte) {
		for _, bid := range []bool{false, true} {
			book.VisitSide(
				bid,
				func(levelCount int) {
					binary.LittleEndian.PutUint64(buf[:], uint64(levelCount))
					_, _ = h.Write(buf[:])
				},
				func(price, totalVolume float64, orderCount int) {
					binary.LittleEndian.PutUint64(buf[:], math.Float64bits(price))
					_, _ = h.Write(buf[:])
					binary.LittleEndian.PutUint64(buf[:], math.Float64bits(totalVolume))
					_, _ = h.Write(buf[:])
					binary.LittleEndian.PutUint64(buf[:], uint64(orderCount))
					_, _ = h.Write(buf[:])
				},
				func(o OrderSnapshot) {
					binary.LittleEndian.PutUint64(buf[:], o.ID.Uint64())
					_, _ = h.Write(buf[:])
					binary.LittleEndian.PutUint64(buf[:], uint64(o.UserID))
					_, _ = h.Write(buf[:])
					binary.LittleEndian.PutUint64(buf[:], math.Float64bits(o.Size))
					_, _ = h.Write(buf[:])
				},
			)
		}
	}

	want := hashFromSnapshot()
	h := fnv.New64a()
	var buf [8]byte
	hashFromVisit(h, &buf)
	if got := h.Sum64(); got != want {
		t.Fatalf("VisitSide hash=%d, want %d", got, want)
	}

	allocs := testing.AllocsPerRun(1_000, func() {
		h.Reset()
		hashFromVisit(h, &buf)
	})
	if allocs != 0 {
		t.Fatalf("VisitSide hashing allocations = %v, want 0", allocs)
	}
}
