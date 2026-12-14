package risk

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestShardedLedgerCrossShardConservation(t *testing.T) {
	ledger := NewShardedLedger(16)
	const userID int64 = 777
	const initialUSDT int64 = 10_000

	if err := ledger.Credit(userID, "USDT", initialUSDT); err != nil {
		t.Fatalf("Credit: %v", err)
	}

	// Simulate concurrent BTC-USDT (shard-0) and ETH-USDT (shard-1) pre-freezes sharing USDT.
	var successCount atomic.Int64
	var wg sync.WaitGroup
	const workers = 40
	const orderCost = 500

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sym := "BTC-USDT"
			if idx%2 == 1 {
				sym = "ETH-USDT"
			}
			key := fmt.Sprintf("%s-ord-%d", sym, idx)
			if err := ledger.Reserve(key, userID, "USDT", orderCost); err == nil {
				successCount.Add(1)
				// Verify idempotent retry does not double-freeze.
				if retryErr := ledger.Reserve(key, userID, "USDT", orderCost); retryErr != nil {
					t.Errorf("idempotent Reserve failed: %v", retryErr)
				}
			}
		}(i)
	}
	wg.Wait()

	// Exactly 10,000 / 500 = 20 orders may succeed; zero oversell!
	if got := successCount.Load(); got != 20 {
		t.Fatalf("expected exactly 20 successful reservations, got %d", got)
	}
	bal := ledger.BalanceOf(userID, "USDT")
	if bal.Available != 0 || bal.Frozen != initialUSDT {
		t.Fatalf("expected Available=0 Frozen=%d, got %+v", initialUSDT, bal)
	}
}
