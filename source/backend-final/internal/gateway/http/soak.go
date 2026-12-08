package httpapi

import (
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
)

func (ex *Exchange) recordTrades(trades []engine.TradeEvent) {
	if len(trades) == 0 {
		return
	}
	var quantity int64
	for _, trade := range trades {
		next, err := fixedpoint.AddInt64(quantity, int64(trade.Size))
		if err != nil {
			return
		}
		quantity = next
	}
	ex.tradeCount.Add(uint64(len(trades)))
	for {
		current := ex.tradeQuantityLots.Load()
		next, err := fixedpoint.AddInt64(current, quantity)
		if err != nil {
			return
		}
		if ex.tradeQuantityLots.CompareAndSwap(current, next) {
			return
		}
	}
}
