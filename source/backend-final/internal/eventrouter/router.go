// Package eventrouter owns the single consumer side of a matching event queue
// and fans each event out to independent bounded downstream queues.
package eventrouter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventstream"
)

const idRetryDelay = 10 * time.Millisecond

var (
	ErrInvalidRouter  = errors.New("eventrouter: invalid router")
	ErrMarketMismatch = errors.New("eventrouter: market mismatch")
)

type Options struct {
	OnError func(error)
}

type Router struct {
	market      string
	upstream    *eventstream.Queue[engine.Event]
	marketData  *eventstream.Queue[engine.Event]
	outbox      *eventstream.Queue[engine.Event]
	privateData *eventstream.Queue[engine.Event]
	orderIDs    *engine.OrderIDSequencer
	onError     func(error)
}

func New(
	market string,
	upstream *eventstream.Queue[engine.Event],
	marketData *eventstream.Queue[engine.Event],
	outbox *eventstream.Queue[engine.Event],
	privateData *eventstream.Queue[engine.Event],
	orderIDs *engine.OrderIDSequencer,
	options Options,
) (*Router, error) {
	if market == "" ||
		upstream == nil ||
		marketData == nil ||
		outbox == nil ||
		privateData == nil ||
		orderIDs == nil {
		return nil, ErrInvalidRouter
	}
	if options.OnError == nil {
		options.OnError = func(error) {}
	}
	return &Router{
		market:      market,
		upstream:    upstream,
		marketData:  marketData,
		outbox:      outbox,
		privateData: privateData,
		orderIDs:    orderIDs,
		onError:     options.OnError,
	}, nil
}

// Run is the only consumer of the upstream SPSC queue. Each consumed event is
// assigned a trade ID when needed, then enqueued to all downstream SPSC queues.
// Fan-out is not atomic across queues; if one downstream queue is full, the
// router stops consuming upstream and applies blocking backpressure to matching.
func (r *Router) Run(ctx context.Context) {
	for {
		event, ok := r.upstream.Next(ctx)
		if !ok {
			return
		}
		if event.Market != r.market {
			r.onError(fmt.Errorf("%w: got=%q want=%q", ErrMarketMismatch, event.Market, r.market))
			continue
		}
		if event.Kind == engine.EventKindTrade && event.Trade.TradeID == 0 {
			if !r.assignTradeID(ctx, &event) {
				return
			}
		}
		if !r.marketData.PublishContext(ctx, event) {
			return
		}
		if !r.outbox.PublishContext(ctx, event) {
			return
		}
		if !r.privateData.PublishContext(ctx, event) {
			return
		}
	}
}

func (r *Router) assignTradeID(ctx context.Context, event *engine.Event) bool {
	for {
		tradeID, err := r.orderIDs.NextTradeID()
		if err == nil {
			event.Trade.TradeID = tradeID
			return true
		}
		r.onError(fmt.Errorf("assign trade ID: %w", err))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(idRetryDelay):
		}
	}
}
