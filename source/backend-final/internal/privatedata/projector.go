package privatedata

import (
	"strconv"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

type Projector struct {
	hub *Hub
}

func NewProjector(hub *Hub) *Projector {
	return &Projector{hub: hub}
}

// Apply projects one immutable matching event into private order and trade
// updates. The outbox consumer invokes this after clearing succeeds.
func (p *Projector) Apply(event engine.Event) {
	if p == nil || p.hub == nil {
		return
	}
	switch event.Kind {
	case engine.EventKindOrderState:
		order := event.Order.Order
		if order.UserID <= 0 {
			return
		}
		p.hub.PublishOrder(order.UserID, newOrderMessage(event))
	case engine.EventKindTrade:
		tradeID := strconv.FormatUint(event.Trade.TradeID, 10)
		bidRole := "maker"
		askRole := "taker"
		if event.Trade.AggressorBid {
			bidRole = "taker"
			askRole = "maker"
		}
		if userID := event.Trade.BidOrder.UserID; userID > 0 {
			p.hub.PublishTrade(userID, TradeUpdate{
				TradeID:        tradeID,
				OrderID:        event.Trade.BidOrder.ID,
				Market:         event.Market,
				Side:           "buy",
				LiquidityRole:  bidRole,
				Price:          event.Trade.Price,
				Size:           event.Trade.Size,
				EngineSequence: event.Sequence,
				Timestamp:      event.Trade.Timestamp,
			})
		}
		if userID := event.Trade.AskOrder.UserID; userID > 0 {
			p.hub.PublishTrade(userID, TradeUpdate{
				TradeID:        tradeID,
				OrderID:        event.Trade.AskOrder.ID,
				Market:         event.Market,
				Side:           "sell",
				LiquidityRole:  askRole,
				Price:          event.Trade.Price,
				Size:           event.Trade.Size,
				EngineSequence: event.Sequence,
				Timestamp:      event.Trade.Timestamp,
			})
		}
	}
}
