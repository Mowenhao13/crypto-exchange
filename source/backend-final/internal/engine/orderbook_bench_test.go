package engine

import (
	"fmt"
	"testing"
)

func BenchmarkOrderbookPriceLevelIndex(b *testing.B) {
	for _, levels := range []int{100, 1_000, 10_000, 65_536} {
		levels := levels
		b.Run(fmt.Sprintf("levels-%d", levels), func(b *testing.B) {
			ob := NewOrderbook()
			orders := make([]OrderID, levels)
			var nextID OrderID

			for i := 0; i < levels; i++ {
				nextID++
				price := PriceTicks(10_000 + i)
				order := NewOrderWithID(nextID, 1, 1, false, int64(nextID))
				if _, err := ob.PlaceLimitOrder(price, order); err != nil {
					b.Fatal(err)
				}
				orders[i] = order.ID
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				index := i % levels
				price := PriceTicks(10_000 + index)
				if err := ob.CancelOrderByID(orders[index]); err != nil {
					b.Fatal(err)
				}

				nextID++
				order := NewOrderWithID(nextID, 1, 1, false, int64(nextID))
				if _, err := ob.PlaceLimitOrder(price, order); err != nil {
					b.Fatal(err)
				}
				orders[index] = order.ID
			}
		})
	}
}
