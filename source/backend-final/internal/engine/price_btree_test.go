package engine

import "testing"

func TestPriceBTreeInsertAndFind(t *testing.T) {
	pool := priceNodePool{capacity: 8}
	tree := priceTree{}
	for _, price := range []float64{10_000, 9_000, 11_000} {
		limit := NewLimit(price)
		tree.insert(&pool, limit)
		if got := tree.find(price); got != limit {
			t.Fatalf("find(%v)=%v, want %v", price, got, limit)
		}
	}

	var prices []float64
	tree.walkUntil(func(limit *Limit) bool {
		prices = append(prices, limit.Price)
		return true
	})
	if len(prices) != 3 || prices[0] != 9_000 || prices[1] != 10_000 || prices[2] != 11_000 {
		t.Fatalf("walk prices=%v", prices)
	}
	if tree.levelCount() != 3 {
		t.Fatalf("levelCount=%d, want 3", tree.levelCount())
	}
}

func TestPriceBTreeLargeOrderedLifecycle(t *testing.T) {
	for _, bid := range []bool{false, true} {
		name := "ask"
		if bid {
			name = "bid"
		}
		t.Run(name, func(t *testing.T) {
			pool := priceNodePool{capacity: 256}
			tree := priceTree{bid: bid}
			const keyCount = 4_096

			for price := 1; price <= keyCount; price++ {
				tree.insert(&pool, NewLimit(float64(price)))
				if price%257 == 0 {
					verifyStandalonePriceTree(t, &tree, price)
				}
			}
			// Overwriting an existing price key must keep level count unchanged.
			tree.insert(&pool, NewLimit(float64(128)))
			verifyStandalonePriceTree(t, &tree, keyCount)

			for price := 1; price <= keyCount; price++ {
				removed, ok := tree.remove(&pool, float64(price))
				if !ok || removed == nil {
					t.Fatalf("remove(%d) failed", price)
				}
				if price%257 == 0 || price == keyCount {
					verifyStandalonePriceTree(t, &tree, keyCount-price)
				}
			}
			if tree.root != nil || tree.bestNode != nil || tree.levelCount() != 0 {
				t.Fatalf("tree is not empty: root=%v best=%v", tree.root, tree.bestNode)
			}

			// Verify releaseAll resets level count to 0.
			for price := 1; price <= 64; price++ {
				tree.insert(&pool, NewLimit(float64(price)))
			}
			verifyStandalonePriceTree(t, &tree, 64)
			tree.releaseAll(&pool)
			if tree.root != nil || tree.bestNode != nil || tree.levelCount() != 0 {
				t.Fatalf("tree after releaseAll is not empty: root=%v best=%v count=%d", tree.root, tree.bestNode, tree.levelCount())
			}
		})
	}
}

func verifyStandalonePriceTree(t *testing.T, tree *priceTree, wantCount int) {
	t.Helper()

	count := 0
	var previous float64
	var best *Limit
	tree.walkUntil(func(limit *Limit) bool {
		if best == nil {
			best = limit
		}
		if count > 0 && !priceBefore(previous, limit.Price, tree.bid) {
			t.Fatalf("unordered prices: previous=%v current=%v", previous, limit.Price)
		}
		if tree.find(limit.Price) != limit {
			t.Fatalf("find(%v) returned wrong limit", limit.Price)
		}
		previous = limit.Price
		count++
		return true
	})
	if count != wantCount {
		t.Fatalf("walk count=%d, want %d", count, wantCount)
	}
	if tree.levelCount() != wantCount {
		t.Fatalf("level count=%d, want %d", tree.levelCount(), wantCount)
	}
	if tree.best() != best {
		t.Fatalf("best=%v, want %v", tree.best(), best)
	}
}
