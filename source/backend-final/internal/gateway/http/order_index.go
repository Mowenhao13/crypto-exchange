package httpapi

import (
	"sync"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

const orderIndexShardCount = 64

type orderRef struct {
	market Market
	userID int64
}

type orderIDShard struct {
	mu      sync.RWMutex
	byOrder map[engine.OrderID]orderRef
	byUser  map[int64]map[engine.OrderID]Market
}

type orderIndex struct {
	shards [orderIndexShardCount]orderIDShard
}

func newOrderIndex() *orderIndex {
	return &orderIndex{}
}

func (i *orderIndex) shard(orderID engine.OrderID) *orderIDShard {
	return &i.shards[uint64(orderID)%orderIndexShardCount]
}

func (i *orderIndex) Add(orderID engine.OrderID, userID int64, market Market) {
	if i == nil {
		return
	}
	shard := i.shard(orderID)
	shard.mu.Lock()
	if shard.byOrder == nil {
		shard.byOrder = make(map[engine.OrderID]orderRef)
	}
	shard.byOrder[orderID] = orderRef{market: market, userID: userID}
	if shard.byUser == nil {
		shard.byUser = make(map[int64]map[engine.OrderID]Market)
	}
	orders := shard.byUser[userID]
	if orders == nil {
		orders = make(map[engine.OrderID]Market)
		shard.byUser[userID] = orders
	}
	orders[orderID] = market
	shard.mu.Unlock()
}

func (i *orderIndex) Remove(orderID engine.OrderID, userID int64) {
	if i == nil {
		return
	}
	shard := i.shard(orderID)
	shard.mu.Lock()
	if ref, ok := shard.byOrder[orderID]; ok {
		if userID == 0 {
			userID = ref.userID
		}
		delete(shard.byOrder, orderID)
	}
	if userID == 0 {
		shard.mu.Unlock()
		return
	}
	if orders := shard.byUser[userID]; orders != nil {
		delete(orders, orderID)
		if len(orders) == 0 {
			delete(shard.byUser, userID)
		}
	}
	shard.mu.Unlock()
}

func (i *orderIndex) Lookup(orderID engine.OrderID) (Market, int64, bool) {
	if i == nil {
		return "", 0, false
	}
	shard := i.shard(orderID)
	shard.mu.RLock()
	ref, ok := shard.byOrder[orderID]
	shard.mu.RUnlock()
	return ref.market, ref.userID, ok
}

func (i *orderIndex) UserOrders(userID int64) []UserOrder {
	if i == nil {
		return nil
	}
	result := make([]UserOrder, 0)
	for index := range i.shards {
		shard := &i.shards[index]
		shard.mu.RLock()
		orders := shard.byUser[userID]
		for orderID, market := range orders {
			result = append(result, UserOrder{Market: market, ID: orderID})
		}
		shard.mu.RUnlock()
	}
	return result
}
