package privatedata

import (
	"strconv"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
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
				Price:          fixedpoint.FormatInt64(int64(event.Trade.Price), event.PriceScale),
				Size:           fixedpoint.FormatInt64(int64(event.Trade.Size), event.QtyScale),
				PriceTicks:     strconv.FormatInt(int64(event.Trade.Price), 10),
				QtyLots:        strconv.FormatInt(int64(event.Trade.Size), 10),
				QuoteUnits:     strconv.FormatInt(int64(event.Trade.QuoteUnits), 10),
				PriceScale:     event.PriceScale,
				QtyScale:       event.QtyScale,
				QuoteScale:     event.QuoteScale,
				ScaleVersion:   event.ScaleVersion,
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
				Price:          fixedpoint.FormatInt64(int64(event.Trade.Price), event.PriceScale),
				Size:           fixedpoint.FormatInt64(int64(event.Trade.Size), event.QtyScale),
				PriceTicks:     strconv.FormatInt(int64(event.Trade.Price), 10),
				QtyLots:        strconv.FormatInt(int64(event.Trade.Size), 10),
				QuoteUnits:     strconv.FormatInt(int64(event.Trade.QuoteUnits), 10),
				PriceScale:     event.PriceScale,
				QtyScale:       event.QtyScale,
				QuoteScale:     event.QuoteScale,
				ScaleVersion:   event.ScaleVersion,
				EngineSequence: event.Sequence,
				Timestamp:      event.Trade.Timestamp,
			})
		}
	}
}
