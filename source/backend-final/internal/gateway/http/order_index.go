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
}

type orderUserShard struct {
	mu     sync.RWMutex
	byUser map[int64]map[engine.OrderID]Market
}

type orderIndex struct {
	byID   [orderIndexShardCount]orderIDShard
	byUser [orderIndexShardCount]orderUserShard
}

func newOrderIndex() *orderIndex {
	return &orderIndex{}
}

func (i *orderIndex) idShard(orderID engine.OrderID) *orderIDShard {
	return &i.byID[uint64(orderID)%orderIndexShardCount]
}

func (i *orderIndex) userShard(userID int64) *orderUserShard {
	value := uint64(userID)
	value ^= value >> 30
	value *= 0xbf58476d1ce4e5b9
	value ^= value >> 27
	value *= 0x94d049bb133111eb
	value ^= value >> 31
	return &i.byUser[value%orderIndexShardCount]
}

func (i *orderIndex) Add(orderID engine.OrderID, userID int64, market Market) {
	if i == nil {
		return
	}
	idShard := i.idShard(orderID)
	idShard.mu.Lock()
	if idShard.byOrder == nil {
		idShard.byOrder = make(map[engine.OrderID]orderRef)
	}
	idShard.byOrder[orderID] = orderRef{market: market, userID: userID}
	idShard.mu.Unlock()

	userShard := i.userShard(userID)
	userShard.mu.Lock()
	if userShard.byUser == nil {
		userShard.byUser = make(map[int64]map[engine.OrderID]Market)
	}
	orders := userShard.byUser[userID]
	if orders == nil {
		orders = make(map[engine.OrderID]Market)
		userShard.byUser[userID] = orders
	}
	orders[orderID] = market
	userShard.mu.Unlock()
}

func (i *orderIndex) Remove(orderID engine.OrderID, userID int64) {
	if i == nil {
		return
	}
	idShard := i.idShard(orderID)
	idShard.mu.Lock()
	if ref, ok := idShard.byOrder[orderID]; ok {
		if userID == 0 {
			userID = ref.userID
		}
		delete(idShard.byOrder, orderID)
	}
	idShard.mu.Unlock()
	if userID == 0 {
		return
	}

	userShard := i.userShard(userID)
	userShard.mu.Lock()
	if orders := userShard.byUser[userID]; orders != nil {
		delete(orders, orderID)
		if len(orders) == 0 {
			delete(userShard.byUser, userID)
		}
	}
	userShard.mu.Unlock()
}

func (i *orderIndex) Lookup(orderID engine.OrderID) (Market, int64, bool) {
	if i == nil {
		return "", 0, false
	}
	shard := i.idShard(orderID)
	shard.mu.RLock()
	ref, ok := shard.byOrder[orderID]
	shard.mu.RUnlock()
	return ref.market, ref.userID, ok
}

func (i *orderIndex) UserOrders(userID int64) []UserOrder {
	if i == nil {
		return nil
	}
	shard := i.userShard(userID)
	shard.mu.RLock()
	orders := shard.byUser[userID]
	result := make([]UserOrder, 0, len(orders))
	for orderID, market := range orders {
		result = append(result, UserOrder{Market: market, ID: orderID})
	}
	shard.mu.RUnlock()
	return result
}
