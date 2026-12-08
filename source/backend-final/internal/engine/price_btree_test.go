package engine

import "testing"

func TestPriceBTreeInsertAndFind(t *testing.T) {
	pool := priceNodePool{capacity: 8}
	limits := newLimitArena()
	tree := priceTree{bestIdx: invalidIdx}
	for _, price := range []PriceTicks{10_000, 9_000, 11_000} {
		limitIdx := limits.acquire(price)
		tree.insert(&pool, &limits, limitIdx)
		if got := tree.find(price); got != limitIdx {
			t.Fatalf("find(%v)=%v, want %v", price, got, limitIdx)
		}
	}

	var prices []PriceTicks
	tree.walkUntil(&limits, func(_ uint32, limit *Limit) bool {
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
			limits := newLimitArena()
			tree := priceTree{bid: bid, bestIdx: invalidIdx}
			const keyCount = 4_096

			for price := 1; price <= keyCount; price++ {
				tree.insert(&pool, &limits, limits.acquire(PriceTicks(price)))
				if price%257 == 0 {
					verifyStandalonePriceTree(t, &tree, &limits, price)
				}
			}
			// Overwriting an existing price key must keep level count unchanged.
			tree.insert(&pool, &limits, limits.acquire(PriceTicks(128)))
			verifyStandalonePriceTree(t, &tree, &limits, keyCount)

			for price := 1; price <= keyCount; price++ {
				removed, ok := tree.remove(&pool, &limits, PriceTicks(price))
				if !ok || removed == invalidIdx {
					t.Fatalf("remove(%d) failed", price)
				}
				limits.release(removed)
				if price%257 == 0 || price == keyCount {
					verifyStandalonePriceTree(t, &tree, &limits, keyCount-price)
				}
			}
			if tree.root != nil || tree.bestIdx != invalidIdx || tree.levelCount() != 0 {
				t.Fatalf("tree is not empty: root=%v best=%v", tree.root, tree.bestIdx)
			}

			// Verify releaseAll resets level count to 0.
			for price := 1; price <= 64; price++ {
				tree.insert(&pool, &limits, limits.acquire(PriceTicks(price)))
			}
			verifyStandalonePriceTree(t, &tree, &limits, 64)
			tree.releaseAll(&pool)
			if tree.root != nil || tree.bestIdx != invalidIdx || tree.levelCount() != 0 {
				t.Fatalf("tree after releaseAll is not empty: root=%v best=%v count=%d", tree.root, tree.bestIdx, tree.levelCount())
			}
		})
	}
}

func verifyStandalonePriceTree(t *testing.T, tree *priceTree, limits *limitArena, wantCount int) {
	t.Helper()

	count := 0
	var previous PriceTicks
	var bestIdx uint32 = invalidIdx
	tree.walkUntil(limits, func(limitIdx uint32, limit *Limit) bool {
		if bestIdx == invalidIdx {
			bestIdx = limitIdx
		}
		if count > 0 && !priceBefore(previous, limit.Price, tree.bid) {
			t.Fatalf("unordered prices: previous=%v current=%v", previous, limit.Price)
		}
		if tree.find(limit.Price) != limitIdx {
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
	if tree.best() != bestIdx {
		t.Fatalf("best=%v, want %v", tree.best(), bestIdx)
	}
}
