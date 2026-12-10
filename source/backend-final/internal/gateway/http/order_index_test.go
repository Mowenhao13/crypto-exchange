package httpapi

import (
	"fmt"
	"sync"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestOrderIndexShardsConcurrentOrders(t *testing.T) {
	index := newOrderIndex()
	const workers = 64
	const ordersPerWorker = 128
	var wait sync.WaitGroup
	wait.Add(workers)
	for worker := 0; worker < workers; worker++ {
		worker := worker
		go func() {
			defer wait.Done()
			userID := int64(worker + 1)
			for i := 0; i < ordersPerWorker; i++ {
				orderID := engine.OrderID(worker*ordersPerWorker + i + 1)
				market := Market(fmt.Sprintf("M%d-USDT", worker%4))
				index.Add(orderID, userID, market)
				if got, owner, ok := index.Lookup(orderID); !ok || got != market || owner != userID {
					t.Errorf("lookup order=%d market=%s owner=%d ok=%v", orderID, got, owner, ok)
				}
			}
		}()
	}
	wait.Wait()

	for worker := 0; worker < workers; worker++ {
		userID := int64(worker + 1)
		if got := len(index.UserOrders(userID)); got != ordersPerWorker {
			t.Fatalf("user %d orders=%d want=%d", userID, got, ordersPerWorker)
		}
	}
	for worker := 0; worker < workers; worker++ {
		userID := int64(worker + 1)
		for i := 0; i < ordersPerWorker; i++ {
			orderID := engine.OrderID(worker*ordersPerWorker + i + 1)
			index.Remove(orderID, userID)
		}
		if got := len(index.UserOrders(userID)); got != 0 {
			t.Fatalf("user %d retained %d orders", userID, got)
		}
	}
}
