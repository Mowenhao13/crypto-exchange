package marketdata

import (
	"sort"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestPriceBookOrdersBestLevelsWithoutSortingFullMap(t *testing.T) {
	bids := newPriceBook(true)
	for _, level := range []Level{
		{Price: 100, Quantity: 1},
		{Price: 102, Quantity: 2},
		{Price: 99, Quantity: 3},
		{Price: 101, Quantity: 4},
	} {
		bids.set(level.Price, level.Quantity)
	}
	assertLevels(t, bids.levels(3), []Level{
		{Price: 102, Quantity: 2},
		{Price: 101, Quantity: 4},
		{Price: 100, Quantity: 1},
	})
	if bids.bestPrice() != 102 {
		t.Fatalf("best bid = %v, want 102", bids.bestPrice())
	}
	bids.remove(102)
	if bids.bestPrice() != 101 {
		t.Fatalf("best bid after removal = %v, want 101", bids.bestPrice())
	}

	asks := newPriceBook(false)
	for _, level := range []Level{
		{Price: 102, Quantity: 1},
		{Price: 100, Quantity: 2},
		{Price: 103, Quantity: 3},
		{Price: 101, Quantity: 4},
	} {
		asks.set(level.Price, level.Quantity)
	}
	assertLevels(t, asks.levels(3), []Level{
		{Price: 100, Quantity: 2},
		{Price: 101, Quantity: 4},
		{Price: 102, Quantity: 1},
	})
}

func TestPriceBookUpdatesAndRemovesNodes(t *testing.T) {
	book := newPriceBook(true)
	book.set(100, 1)
	book.set(100, 5)
	if book.quantity(100) != 5 || book.bestPrice() != 100 {
		t.Fatalf("unexpected updated level: quantity=%v best=%v", book.quantity(100), book.bestPrice())
	}
	book.remove(100)
	if book.quantity(100) != 0 || book.bestPrice() != 0 || len(book.levels(10)) != 0 {
		t.Fatalf("removed level remains visible: %+v", book.levels(10))
	}
	if book.levels(10) == nil {
		t.Fatal("empty levels must marshal as an empty array, not nil")
	}
}

func TestPriceBookMatchesSortedMapReference(t *testing.T) {
	const levelCount = 5_000
	for _, bid := range []bool{true, false} {
		book := newPriceBook(bid)
		expected := make(map[engine.PriceTicks]engine.QtyLots, levelCount)
		for index := 0; index < levelCount; index++ {
			price := engine.PriceTicks((index*7919)%levelCount + 1)
			quantity := engine.QtyLots(index%17 + 1)
			book.set(price, quantity)
			expected[price] = quantity
		}
		for price := 1; price <= levelCount; price += 3 {
			book.remove(engine.PriceTicks(price))
			delete(expected, engine.PriceTicks(price))
		}

		want := make([]Level, 0, len(expected))
		for price, quantity := range expected {
			want = append(want, Level{Price: price, Quantity: quantity})
		}
		sort.Slice(want, func(i, j int) bool {
			if bid {
				return want[i].Price > want[j].Price
			}
			return want[i].Price < want[j].Price
		})
		if len(want) > 100 {
			want = want[:100]
		}
		assertLevels(t, book.levels(100), want)
	}
}
